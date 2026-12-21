// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A pool of sessions on one storage destination's DuckDB instance, so that
 * statements over the destination run at the same time rather than one after
 * another on one session.
 *
 * DuckDB runs one statement at a time per connection, and db-duckdb's
 * `DuckDBConnection` is one native connection, so every read over a
 * destination used to queue behind the one before it. The pool holds several
 * connection objects built with the same options in the same isolation scope,
 * so each joins the one instance its first member opened: one attach, one
 * lockdown, one `memory_limit` and thread pool, and a session per member.
 *
 * - **Joins.** The first member (the primary) is built, attached and locked by
 *   the lookup that needs it, as a lone connection is. The others join in the
 *   background, one at a time, once the instance is locked ({@link fill}); a
 *   lookup never waits for one, and picks among settled members only. A join
 *   that settles after the pool was retired (released, evicted for any
 *   reason, or its instance died) discards its own member and never serves. A join that fails
 *   (its catalog missing, say) fails only itself; a later lookup retries.
 * - **Reservations.** {@link pick} takes the member with the lowest load,
 *   `reserved + inFlight`, and reserves it before returning, so a burst of
 *   lookups in one tick spreads over the members before any statement starts.
 *   A reservation is released on that member's next native call (its
 *   `enter`, which the picked run makes before it waits on the statement
 *   gate), or after a lease when no statement follows (a compile, a schema
 *   lookup). A pick affects speed, never correctness: a statement on a busy
 *   member queues behind its gate.
 *
 * A statement whose `abortSignal` aborts (a timeout, a client that left) is
 * interrupted by the statement gate (duckdb_statement_gate.ts), which frees
 * its member; one run with no signal holds its member until it finishes
 * (malloydata/malloy#3298).
 *
 * The pool knows nothing of DuckDB: connection.ts supplies the hooks.
 */

import { AsyncResource } from "node:async_hooks";

/**
 * The async context joins run in: this module's, from its load at startup,
 * which holds no request's stores.
 */
const POOL_CONTEXT = new AsyncResource("DestinationSessionPoolJoin");

/** How long a reservation outlives a pick with no statement after it. */
export const RESERVATION_LEASE_MS = 2_000;
/** How long after a failed join the next lookup may try again. */
export const JOIN_RETRY_MS = 1_000;

export interface SessionPoolHooks<M> {
   /** Build one more member and join it to the primary's instance. */
   join(): Promise<M>;
   /** Close a member that will never serve again; resolves once closed. */
   discard(member: M): Promise<void>;
   /** A join failed; the pool keeps serving on the members it has. */
   joinFailed(error: unknown): void;
   /** Native calls running or queued on `member`. */
   inFlight(member: M): number;
   /** Call `listener` on each of `member`'s native calls; returns the unsubscribe. */
   onEnter(member: M, listener: () => void): () => void;
   /** A timer, injectable for tests; returns its cancel. */
   setTimer?(run: () => void, ms: number): () => void;
   now?(): number;
   leaseMs?: number;
}

interface Reservation {
   release(): void;
}

function realTimer(run: () => void, ms: number): () => void {
   const timer = setTimeout(run, ms);
   timer.unref?.();
   return () => clearTimeout(timer);
}

export class DestinationSessionPool<M extends object> {
   readonly primary: M;
   readonly size: number;
   private readonly hooks: SessionPoolHooks<M>;
   private readonly settled: M[];
   private readonly reservations = new Map<M, Reservation[]>();
   private readonly unsubscribes: (() => void)[] = [];
   private currentEpoch = 0;
   private retired = false;
   private joinRun: Promise<void> | undefined;
   private retryAt = 0;

   constructor(primary: M, size: number, hooks: SessionPoolHooks<M>) {
      this.primary = primary;
      this.size = Math.max(1, Math.floor(size));
      this.hooks = hooks;
      this.settled = [];
      this.admit(primary);
   }

   /** Bumped when the pool is retired; a join started under another is late. */
   get epoch(): number {
      return this.currentEpoch;
   }

   /** The members a lookup may return, primary first. */
   get members(): readonly M[] {
      return this.settled;
   }

   /** Whether a join is in flight. */
   get joining(): boolean {
      return this.joinRun !== undefined;
   }

   /** Reservations held on `member`, for tests and logs. */
   reserved(member: M): number {
      return this.reservations.get(member)?.length ?? 0;
   }

   private load(member: M): number {
      return this.reserved(member) + this.hooks.inFlight(member);
   }

   private admit(member: M): void {
      this.settled.push(member);
      this.unsubscribes.push(
         this.hooks.onEnter(member, () => {
            // The oldest reservation on the member is the run now starting.
            this.reservations.get(member)?.[0]?.release();
         }),
      );
   }

   /**
    * Join the missing members in the background, one at a time. A no-op while
    * a join runs, once retired, when full, or within {@link JOIN_RETRY_MS} of
    * a failed join.
    */
   fill(): void {
      if (this.retired || this.joinRun || this.settled.length >= this.size) {
         return;
      }
      const now = this.hooks.now?.() ?? Date.now();
      if (now < this.retryAt) return;
      const epoch = this.currentEpoch;
      // Outside the lookup's async context: a lookup runs inside the request's
      // metering (statement_timing.ts), and a member's join statements are
      // the pool's own, never the request's queue, session or native load.
      const run = POOL_CONTEXT.runInAsyncScope(async () => {
         while (
            epoch === this.currentEpoch &&
            this.settled.length < this.size
         ) {
            let member: M;
            try {
               member = await this.hooks.join();
            } catch (error) {
               // Released or evicted meanwhile: its close is why it failed,
               // and there is nothing to retry.
               if (epoch !== this.currentEpoch) return;
               this.retryAt =
                  (this.hooks.now?.() ?? Date.now()) + JOIN_RETRY_MS;
               this.hooks.joinFailed(error);
               return;
            }
            if (epoch !== this.currentEpoch) {
               // Released or evicted while it joined: it never serves, and
               // closes now rather than hold the instance past the close.
               await this.hooks.discard(member).catch(() => {});
               return;
            }
            this.admit(member);
         }
      });
      this.joinRun = run;
      void run.finally(() => {
         if (this.joinRun === run) this.joinRun = undefined;
      });
   }

   /**
    * The settled member with the lowest load (lowest index on a tie),
    * reserved until its next native call or the lease ends.
    */
   pick(): M {
      if (this.retired) return this.primary;
      let best = this.settled[0];
      let bestLoad = this.load(best);
      for (let i = 1; i < this.settled.length; i++) {
         const load = this.load(this.settled[i]);
         if (load < bestLoad) {
            best = this.settled[i];
            bestLoad = load;
         }
      }
      this.reserve(best);
      return best;
   }

   private reserve(member: M): void {
      let held = this.reservations.get(member);
      if (!held) {
         held = [];
         this.reservations.set(member, held);
      }
      const list = held;
      let cancelTimer = () => {};
      const reservation: Reservation = {
         release: () => {
            const index = list.indexOf(reservation);
            if (index < 0) return;
            list.splice(index, 1);
            cancelTimer();
         },
      };
      list.push(reservation);
      cancelTimer = (this.hooks.setTimer ?? realTimer)(
         () => reservation.release(),
         this.hooks.leaseMs ?? RESERVATION_LEASE_MS,
      );
   }

   /**
    * Retire the pool: bump its epoch, drop every reservation, stop listening.
    * Returns the members to close, and a promise that settles once a join in
    * flight has finished (a late one discards its own member).
    */
   retire(): { members: M[]; joinSettled: Promise<void> } {
      if (!this.retired) {
         this.retired = true;
         this.currentEpoch++;
         for (const held of this.reservations.values()) {
            for (const reservation of [...held]) reservation.release();
         }
         this.reservations.clear();
         for (const unsubscribe of this.unsubscribes.splice(0)) unsubscribe();
      }
      return {
         members: [...this.settled],
         joinSettled: this.joinRun?.catch(() => {}) ?? Promise.resolve(),
      };
   }
}
