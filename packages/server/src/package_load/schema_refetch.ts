// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { currentSessionScope } from "../service/sessions/scope";

/**
 * The main thread's side of a refreshing load's schema fetches (see
 * LoadPackageRequest.refreshTimestamp).
 *
 * A Malloy connection refetches a cached schema only when the request's
 * `refreshTimestamp` is later than the entry's own, and keeps the old entry
 * when the refetch fails. So a clock stepped backwards could skip a refresh,
 * and a table dropped since would keep compiling from its old columns on the
 * next load that reads the cache. A refetch therefore drops the entry first,
 * so it is fetched whatever the clocks say, and a failure leaves nothing
 * behind. Malloy's `BaseConnection` keeps that cache in a protected
 * `schemaCache` with no public way to drop an entry; a connection without one
 * (a wrapper) falls back on the timestamp, with those two limits.
 *
 * Refreshing loads that overlap share refetches: a key another load began
 * refetching after this load was requested takes that refetch's answer,
 * rather than being fetched again or read back from the connection's cache
 * (which an older, unrefreshed fetch may have overwritten meanwhile). A
 * refetch another load began is shared only while that load stands: once it
 * is cancelled, which cancels its statements, a load sharing it reads the
 * key again for itself rather than take the other load's cancellation.
 */
export class SchemaRefetches<A> {
   private readonly byConnection = new WeakMap<
      object,
      Map<string, Refetch<A>>
   >();

   /**
    * `maxAgeMs`: how long a refetch and its answer are kept, at least as long
    * as a load can wait and run. `now` is a monotonic clock in ms, the one
    * load request times are read on.
    */
   constructor(
      private readonly maxAgeMs: number,
      private readonly now: () => number = () => performance.now(),
   ) {}

   /**
    * Answer `keys` (`conn`'s schema-cache keys) for a refreshing load
    * requested at `requestedAt`: a key a refetch begun since then covers
    * takes that refetch's answer; the rest have their entries dropped and are
    * refetched together by `refetch`, whose map answers each key (a key it
    * leaves out answers `undefined`).
    */
   async fetch(
      conn: object,
      keys: string[],
      requestedAt: number,
      refetch: (keys: string[]) => Promise<Map<string, A>>,
   ): Promise<Map<string, A | undefined>> {
      const now = this.now();
      let recent = this.byConnection.get(conn);
      if (!recent) {
         recent = new Map();
         this.byConnection.set(conn, recent);
      }
      for (const [key, earlier] of recent) {
         if (now - earlier.startedAt > this.maxAgeMs) recent.delete(key);
      }
      // The load this refetch is for: its statements run under its signal.
      const signal = currentSessionScope()?.signal;
      // A load already cancelled reads nothing and shares nothing.
      signal?.throwIfAborted();
      const answers = new Map<string, Promise<A | undefined>>();
      const toRefetch: string[] = [];
      /** Whether `entry` was read for another load, since cancelled. */
      const cancelledElsewhere = (entry: Refetch<A>) =>
         entry.signal !== undefined &&
         entry.signal !== signal &&
         entry.signal.aborted;
      /**
       * `entry`'s answer for this load: if the load it was read for is
       * cancelled (which cancels its statement), the key is read again,
       * once for every load that shared it: the first to find it cancelled
       * reads it, and the others join that read.
       */
      const share = (
         key: string,
         entry: Refetch<A>,
      ): Promise<A | undefined> => {
         const settled = entry.answer.then(
            (answer) => ({ answer }),
            (error: unknown) => ({ error }),
         );
         // The owner's cancel is seen when it happens, not when its read
         // settles: a read that ignores its cancel (or a statement still
         // running) would otherwise hold this load to the owner's read.
         const owner = entry.signal;
         let stopListening: (() => void) | undefined;
         const ownerStopped =
            owner !== undefined && owner !== signal
               ? new Promise<"stopped">((resolve) => {
                    if (owner.aborted) {
                       resolve("stopped");
                       return;
                    }
                    const onAbort = () => resolve("stopped");
                    owner.addEventListener("abort", onAbort, { once: true });
                    // Removed once the read settles, so a long-lived load's
                    // signal does not collect a listener per shared read.
                    stopListening = () =>
                       owner.removeEventListener("abort", onAbort);
                 })
               : undefined;
         void settled.then(() => stopListening?.());
         return (
            ownerStopped ? Promise.race([settled, ownerStopped]) : settled
         ).then((outcome) => {
            if (outcome === "stopped" || cancelledElsewhere(entry)) {
               return readAgain(key);
            }
            if ("error" in outcome) throw outcome.error;
            return outcome.answer;
         });
      };
      /** `key` read again for this load, or a read again another load began. */
      const readAgain = (key: string): Promise<A | undefined> => {
         // This load was cancelled too: it answers its cancel, rather than
         // start a read under a signal already aborted, which would leave a
         // dead entry for the next load to find.
         if (signal?.aborted) return Promise.reject(signal.reason);
         const current = recent.get(key);
         if (
            current &&
            current.startedAt >= requestedAt &&
            !cancelledElsewhere(current) &&
            current.signal !== undefined &&
            !current.signal.aborted
         ) {
            return share(key, current);
         }
         dropCachedSchema(conn, key);
         const answer = refetch([key]).then((byKey) => byKey.get(key));
         answer.catch(() => undefined);
         recent.set(key, { startedAt: this.now(), answer, signal });
         return answer;
      };
      for (const key of new Set(keys)) {
         const earlier = recent.get(key);
         if (
            earlier &&
            earlier.startedAt >= requestedAt &&
            !cancelledElsewhere(earlier)
         ) {
            answers.set(key, share(key, earlier));
         } else {
            toRefetch.push(key);
            dropCachedSchema(conn, key);
         }
      }
      if (toRefetch.length > 0) {
         const refetching = refetch(toRefetch);
         for (const key of toRefetch) {
            const answer = refetching.then((byKey) => byKey.get(key));
            // A failed refetch is answered to its own load below; a load
            // sharing it gets the same failure.
            answer.catch(() => undefined);
            answers.set(key, answer);
            recent.set(key, { startedAt: now, answer, signal });
         }
      }
      const settled = await Promise.all(
         [...answers].map(
            async ([key, answer]) => [key, await answer] as const,
         ),
      );
      return new Map(settled);
   }
}
/** A refetch under way or done, and the signal of the load it was read for. */
interface Refetch<A> {
   startedAt: number;
   answer: Promise<A | undefined>;
   signal?: AbortSignal;
}

/** Drop `key` from a Malloy connection's schema cache, if it has one. */
function dropCachedSchema(conn: object, key: string): void {
   const cache = (conn as { schemaCache?: unknown }).schemaCache;
   if (cache !== null && typeof cache === "object") {
      delete (cache as Record<string, unknown>)[key];
   }
}
