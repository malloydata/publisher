// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { AsyncLocalStorage } from "node:async_hooks";
import {
   DestinationSessionPool,
   JOIN_RETRY_MS,
   type SessionPoolHooks,
} from "./destination_session_pool";
import { gateRequested, withStatementTiming } from "./statement_timing";

/**
 * The pool's bookkeeping with stub members: no DuckDB, no timing. Each member
 * is a plain object; a "native call" is `enter`, which bumps its in-flight
 * count and fires its listeners, as duckdb_hard_close.ts does.
 */
interface Member {
   id: number;
}

function harness(size: number, joins: "manual" | "immediate" = "immediate") {
   let nextId = 0;
   const inFlight = new Map<Member, number>();
   const listeners = new Map<Member, Set<() => void>>();
   const timers: { run: () => void; ms: number; cancelled: boolean }[] = [];
   const discarded: Member[] = [];
   const failures: unknown[] = [];
   let clock = 0;
   const parked: {
      resolve: (member: Member) => void;
      reject: (error: unknown) => void;
      member: Member;
   }[] = [];
   let joinCalls = 0;
   const make = (): Member => ({ id: nextId++ });

   const hooks: SessionPoolHooks<Member> = {
      join: () => {
         joinCalls++;
         const member = make();
         if (joins === "immediate") return Promise.resolve(member);
         return new Promise<Member>((resolve, reject) =>
            parked.push({ resolve, reject, member }),
         );
      },
      discard: async (member) => {
         discarded.push(member);
      },
      joinFailed: (error) => failures.push(error),
      inFlight: (member) => inFlight.get(member) ?? 0,
      onEnter: (member, listener) => {
         let set = listeners.get(member);
         if (!set) {
            set = new Set();
            listeners.set(member, set);
         }
         set.add(listener);
         return () => set!.delete(listener);
      },
      setTimer: (run, ms) => {
         const timer = { run, ms, cancelled: false };
         timers.push(timer);
         return () => {
            timer.cancelled = true;
         };
      },
      now: () => clock,
   };
   const primary = make();
   const pool = new DestinationSessionPool(primary, size, hooks);
   return {
      pool,
      primary,
      parked,
      discarded,
      failures,
      joinCalls: () => joinCalls,
      advance: (ms: number) => {
         clock += ms;
      },
      /** A native call starting on `member` (before its gate wait). */
      enter: (member: Member) => {
         inFlight.set(member, (inFlight.get(member) ?? 0) + 1);
         for (const listener of [...(listeners.get(member) ?? [])]) listener();
      },
      exit: (member: Member) => {
         inFlight.set(member, (inFlight.get(member) ?? 1) - 1);
      },
      /** Fire every lease timer still pending. */
      expireLeases: () => {
         for (const timer of timers.splice(0)) {
            if (!timer.cancelled) timer.run();
         }
      },
      pendingLeases: () => timers.filter((t) => !t.cancelled).length,
   };
}

/** Let the pool's background join loop run to completion. */
async function settle(): Promise<void> {
   for (let i = 0; i < 20; i++) await Promise.resolve();
}

describe("a destination session pool", () => {
   describe("picks", () => {
      it("spreads a burst of lookups in one tick over distinct members", async () => {
         const h = harness(4);
         h.pool.fill();
         await settle();
         expect(h.pool.members).toHaveLength(4);
         // Four lookups in one tick, before any statement runs.
         const picked = [
            h.pool.pick(),
            h.pool.pick(),
            h.pool.pick(),
            h.pool.pick(),
         ];
         expect(new Set(picked).size).toBe(4);
         // The fifth goes to the lowest load: all tie at 1, so the first.
         expect(h.pool.pick()).toBe(h.pool.members[0]);
      });

      it("takes the member with the lowest load, counting statements in flight", async () => {
         const h = harness(3);
         h.pool.fill();
         await settle();
         const [m0, m1, m2] = h.pool.members;
         h.enter(m0);
         h.enter(m0);
         h.enter(m1);
         expect(h.pool.pick()).toBe(m2);
         // m2 now holds a reservation (load 1), as does m1 (in flight 1).
         expect(h.pool.pick()).toBe(m1);
      });

      it("returns the primary at size 1", () => {
         const h = harness(1);
         h.pool.fill();
         expect(h.joinCalls()).toBe(0);
         expect(h.pool.pick()).toBe(h.primary);
         expect(h.pool.pick()).toBe(h.primary);
      });
   });

   describe("reservations", () => {
      it("is released on the member's next native call, not on another statement's gate grant", async () => {
         const h = harness(1);
         const m0 = h.primary;
         // An earlier statement entered (and queued at the gate) before the pick.
         h.enter(m0);
         h.pool.pick();
         expect(h.pool.reserved(m0)).toBe(1);
         // The earlier statement is granted the gate and finishes: no enter,
         // so the reservation for the picked run still holds.
         h.exit(m0);
         expect(h.pool.reserved(m0)).toBe(1);
         // The picked run starts its statement.
         h.enter(m0);
         expect(h.pool.reserved(m0)).toBe(0);
      });

      it("releases one reservation per native call, oldest first", () => {
         const h = harness(1);
         h.pool.pick();
         h.pool.pick();
         expect(h.pool.reserved(h.primary)).toBe(2);
         h.enter(h.primary);
         expect(h.pool.reserved(h.primary)).toBe(1);
         h.enter(h.primary);
         expect(h.pool.reserved(h.primary)).toBe(0);
      });

      it("expires an unused reservation after its lease", () => {
         const h = harness(1);
         h.pool.pick();
         expect(h.pool.reserved(h.primary)).toBe(1);
         h.expireLeases();
         expect(h.pool.reserved(h.primary)).toBe(0);
      });

      it("cancels the lease when the reservation is released by a call", () => {
         const h = harness(1);
         h.pool.pick();
         h.enter(h.primary);
         expect(h.pendingLeases()).toBe(0);
      });

      it("drops every reservation when the pool is retired", async () => {
         const h = harness(3);
         h.pool.fill();
         await settle();
         for (let i = 0; i < 5; i++) h.pool.pick();
         h.pool.retire();
         for (const member of h.pool.members) {
            expect(h.pool.reserved(member)).toBe(0);
         }
         expect(h.pendingLeases()).toBe(0);
         // And stops listening: a later call reserves nothing back.
         h.enter(h.pool.members[1]);
         expect(h.pool.reserved(h.pool.members[1])).toBe(0);
      });
   });

   describe("joins", () => {
      it("answers the triggering lookup with the primary, without waiting for a join", () => {
         const h = harness(3, "manual");
         h.pool.fill();
         expect(h.parked).toHaveLength(1);
         expect(h.pool.pick()).toBe(h.primary);
      });

      it("never returns a member whose join is pending", async () => {
         const h = harness(2, "manual");
         h.pool.fill();
         const pending = h.parked[0].member;
         for (let i = 0; i < 4; i++) expect(h.pool.pick()).not.toBe(pending);
         h.parked[0].resolve(pending);
         await settle();
         expect(h.pool.members).toContain(pending);
      });

      it("joins one member at a time", async () => {
         const h = harness(4, "manual");
         h.pool.fill();
         h.pool.fill();
         expect(h.parked).toHaveLength(1);
         h.parked[0].resolve(h.parked[0].member);
         await settle();
         expect(h.parked).toHaveLength(2);
      });

      it("closes a join that settles after the pool was released, never admitting it", async () => {
         const h = harness(2, "manual");
         h.pool.fill();
         const late = h.parked[0];
         const { members, joinSettled } = h.pool.retire();
         expect(members).toEqual([h.primary]);
         let settled = false;
         void joinSettled.then(() => {
            settled = true;
         });
         await settle();
         // The release waits for the parked join...
         expect(settled).toBe(false);
         late.resolve(late.member);
         await settle();
         // ...which discards its own member and never joins `members`.
         expect(settled).toBe(true);
         expect(h.discarded).toEqual([late.member]);
         expect(h.pool.members).not.toContain(late.member);
         expect(h.pool.epoch).toBe(1);
      });

      it("a join that fails (its catalog missing) fails only itself, and is retried later", async () => {
         const h = harness(3, "manual");
         h.pool.fill();
         h.parked[0].reject(new Error("catalog missing"));
         await settle();
         expect(h.failures).toHaveLength(1);
         // No eviction: the pool still serves on the primary.
         expect(h.pool.epoch).toBe(0);
         expect(h.pool.pick()).toBe(h.primary);
         // Not retried at once...
         h.pool.fill();
         expect(h.parked).toHaveLength(1);
         // ...but by a lookup after the retry interval.
         h.advance(JOIN_RETRY_MS);
         h.pool.fill();
         expect(h.parked).toHaveLength(2);
         h.parked[1].resolve(h.parked[1].member);
         await settle();
         expect(h.pool.members).toContain(h.parked[1].member);
      });

      it("never joins once retired", () => {
         const h = harness(3, "manual");
         h.pool.retire();
         h.pool.fill();
         expect(h.parked).toHaveLength(0);
      });

      it("does not report a join that failed after the pool was retired", async () => {
         const h = harness(2, "manual");
         h.pool.fill();
         h.pool.retire();
         h.parked[0].reject(new Error("closed under it"));
         await settle();
         expect(h.failures).toHaveLength(0);
      });
   });

   describe("the async context a join runs in", () => {
      /** A pool whose join records what it sees, and runs a statement's gate. */
      function recordingPool(see: () => void) {
         let id = 0;
         const pool = new DestinationSessionPool<Member>({ id: id++ }, 3, {
            join: async () => {
               const member = { id: id++ };
               see();
               // What a member's join statement does at the statement gate.
               const ticket = gateRequested(member);
               ticket.granted();
               ticket.released();
               return member;
            },
            discard: async () => {},
            joinFailed: () => {},
            inFlight: () => 0,
            onEnter: () => () => {},
         });
         return pool;
      }

      it("is never the lookup's that triggered it", async () => {
         const request = new AsyncLocalStorage<{ id: string }>();
         const seen: unknown[] = [];
         const pool = recordingPool(() => seen.push(request.getStore()));
         await request.run({ id: "the request" }, async () => {
            pool.fill();
            await settle();
         });
         await settle();
         expect(pool.members).toHaveLength(3);
         expect(seen).toEqual([undefined, undefined]);
      });

      it("charges a member's join statements to no request's statement_usage", async () => {
         const pool = recordingPool(() => {});
         const { timing, result } = withStatementTiming(async () => {
            // The lookup a metered statement makes fills the pool.
            pool.fill();
            await settle();
         });
         await result;
         await settle();
         expect(pool.members).toHaveLength(3);
         expect(timing.firstRequestAt).toBeUndefined();
         expect(timing.sessionInFlight).toBeUndefined();
         expect(timing.session).toBeUndefined();
         expect(timing.instance).toBeUndefined();
      });
   });
});
