// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The queue a connection edit's plan refreshes run through
 * (docs/design/server-domain.md §3.2, `connectionsChanged`): which loaded
 * copies wait to re-derive their build plan, how many re-derive at once, the
 * retry of a re-derivation the load pool failed, with backoff, and the close
 * that stops all of it. It takes no lock: each refresh derives with none
 * held and installs under its package's lock through the `refresh` port, and
 * it starts each from {@link locks.detach}, so a refresh never runs inside
 * the connection edit that queued it. Nothing here outlives the process: a
 * restart derives every plan afresh from the connections as they are.
 */

import { logger } from "../../logger";
import { errMessage } from "../../utils";
import { trackBackgroundWork } from "../core/background_work";
import { backoffAfter } from "../package/configured_publish_retry";
import { locks } from "../locks";

/** How one refresh ended, as the `refresh` port reports it. */
export type PlanRefreshOutcome =
   /** Derived and installed. */
   | { kind: "derived" }
   /**
    * Derived, but a connection edit landed meanwhile, so it was not
    * installed: the plan stays stale for the refresh that edit queued.
    * `requeue` names what to refresh it for when that edit queued none (the
    * plan in force did not build on what it changed).
    */
   | { kind: "superseded"; requeue?: Iterable<string> }
   /** The copy is no longer served: nothing to install or retry. */
   | { kind: "gone" }
   /** The plan compute failed; it fails the same way until something changes. */
   | { kind: "failed" }
   /** The load pool failed (a worker timeout or crash): retried with backoff. */
   | { kind: "failedTransiently" };

/** What the queue asks of its environment. */
export interface PlanRefreshPorts<P> {
   /**
    * Re-derive `pkg`'s plan and install it if still current. `retryFailed`
    * re-derives a plan a failed re-derivation left unavailable. `derived` is
    * called once the derivation is done and only its install is left, which
    * may wait for the package's lock: the refresh stops counting against
    * the concurrency then, so one package's long load does not hold up the
    * others' refreshes.
    */
   refresh(
      pkg: P,
      retryFailed: boolean,
      derived: () => void,
   ): Promise<PlanRefreshOutcome>;
   /** Whether `pkg` is no longer a copy its environment serves. */
   isDead(pkg: P): boolean;
   /** Whether a failed re-derivation left `pkg`'s plan unavailable. */
   isUnavailable(pkg: P): boolean;
   /** How many refreshes may run at once. */
   concurrency(): number;
   /** After a refresh that derived and installed the plan. */
   onDerived(pkg: P): void;
   /** The package and version, for the log lines. */
   describe(pkg: P): Record<string, unknown>;
}

export class PlanRefreshQueue<P extends object> {
   /**
    * Copies waiting to re-derive, each with every connection the edits that
    * queued it changed, for the refresh's log lines.
    */
   private readonly queued = new Map<P, Set<string>>();
   /** Refreshes running now, bounded by the `concurrency` port. */
   private running = 0;
   /** Queued copies whose plan a failed re-derivation left unavailable. */
   private readonly retrying = new Set<P>();
   /**
    * Per copy, failed re-derivations in a row and the timer of the next
    * retry (backoffAfter: 2s doubling to 60s). Cleared when one succeeds.
    */
   private readonly backoff = new Map<
      P,
      { failures: number; timer?: ReturnType<typeof setTimeout> }
   >();
   /** Set by {@link close}: nothing is queued, run or retried after it. */
   private closed = false;

   constructor(private readonly ports: PlanRefreshPorts<P>) {}

   /** Whether {@link close} was called. */
   isClosed(): boolean {
      return this.closed;
   }

   /**
    * Queue `pkg`'s refresh for `changed`. Queued once however many edits
    * land before it starts (it reads the connections as they are when it
    * runs); a pending retry is superseded.
    */
   enqueue(pkg: P, changed: Iterable<string>): void {
      if (this.closed) return;
      const backoff = this.backoff.get(pkg);
      if (backoff?.timer) clearTimeout(backoff.timer);
      if (backoff) backoff.timer = undefined;
      const queued = this.queued.get(pkg);
      if (queued) {
         // Queued by an earlier edit: it runs once, for both.
         for (const name of changed) queued.add(name);
         return;
      }
      this.queued.set(pkg, new Set(changed));
      this.pump();
   }

   /**
    * Stop every pending and future refresh and retry. A refresh already
    * running finishes, but nothing is queued or retried after it.
    */
   close(): void {
      this.closed = true;
      for (const backoff of this.backoff.values()) {
         if (backoff.timer) clearTimeout(backoff.timer);
      }
      this.backoff.clear();
      this.queued.clear();
      this.retrying.clear();
   }

   private clearBackoff(pkg: P): void {
      const backoff = this.backoff.get(pkg);
      if (backoff?.timer) clearTimeout(backoff.timer);
      this.backoff.delete(pkg);
   }

   /**
    * After a failed re-derivation, retry it with backoff: a transient failure
    * (a load-worker timeout or crash) must not leave the package refusing runs
    * until someone reloads it. A retry does not mark the plan stale, so
    * readers get the 409 at once rather than wait; it stops once the copy is
    * no longer served.
    */
   private scheduleRetry(pkg: P): void {
      if (this.closed) return;
      const backoff = this.backoff.get(pkg) ?? { failures: 0 };
      backoff.failures++;
      if (backoff.timer) clearTimeout(backoff.timer);
      backoff.timer = setTimeout(() => {
         backoff.timer = undefined;
         if (this.closed) return;
         if (this.ports.isDead(pkg)) {
            this.backoff.delete(pkg);
            return;
         }
         if (!this.ports.isUnavailable(pkg)) return;
         if (this.queued.has(pkg)) return;
         this.retrying.add(pkg);
         this.queued.set(pkg, new Set());
         this.pump();
      }, backoffAfter(backoff.failures));
      backoff.timer.unref?.();
      this.backoff.set(pkg, backoff);
   }

   private pump(): void {
      if (this.closed) return;
      while (this.running < this.ports.concurrency() && this.queued.size > 0) {
         const [[next, changed]] = this.queued;
         this.queued.delete(next);
         const retryFailed = this.retrying.delete(next);
         this.running++;
         let released = false;
         const release = () => {
            if (released) return;
            released = true;
            this.running--;
            this.pump();
         };
         // What the edits that queued this refresh changed, not only the
         // latest edit's: an earlier edit's queued refresh is for its own.
         const connections = [...changed].sort();
         // From a fresh context, holding nothing: the edit that queued it
         // may hold the connection lock, and the install takes the
         // package's. Counted for the memory governor: a re-derivation
         // compiles in the load pool outside any package load.
         locks.detach(() =>
            trackBackgroundWork(() =>
               this.ports.refresh(next, retryFailed, release),
            )
               .then((outcome) => this.settled(next, outcome, connections))
               .catch((err: unknown) => {
                  // Not expected (a refresh reports its failure), but an
                  // unexpected throw retries the same way.
                  this.scheduleRetry(next);
                  logger.warn(
                     "Build plan re-derivation after a connection change failed",
                     {
                        ...this.ports.describe(next),
                        changedConnections: connections,
                        error: errMessage(err),
                     },
                  );
               })
               .finally(release),
         );
      }
   }

   private settled(
      pkg: P,
      outcome: PlanRefreshOutcome,
      connections: string[],
   ): void {
      switch (outcome.kind) {
         case "derived":
            this.clearBackoff(pkg);
            this.ports.onDerived(pkg);
            return;
         case "gone":
            this.clearBackoff(pkg);
            return;
         case "superseded":
            if (outcome.requeue) this.enqueue(pkg, outcome.requeue);
            return;
         case "failed":
            // The plan compute itself failed (a model that no longer
            // compiles, a connection that does not resolve): it fails the
            // same way until the model or a connection changes, and either
            // re-derives it, so no retry loop recompiles it.
            this.clearBackoff(pkg);
            logger.warn(
               "Build plan could not be re-derived after a connection change; run creation answers 409 until the next connection edit or a reload",
               { ...this.ports.describe(pkg), changedConnections: connections },
            );
            return;
         case "failedTransiently":
            this.scheduleRetry(pkg);
            logger.warn(
               "Build plan could not be re-derived after a connection change (the load pool failed); run creation answers 409 and the re-derivation is retried with backoff",
               {
                  ...this.ports.describe(pkg),
                  changedConnections: connections,
                  failures: this.backoff.get(pkg)?.failures,
               },
            );
            return;
      }
   }
}
