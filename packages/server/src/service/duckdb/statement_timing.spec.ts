// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import * as path from "node:path";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, afterEach, describe, expect, it, spyOn } from "bun:test";
import { logger } from "../../logger";
import {
   hardCloseOwnedDuckDBConnections,
   installDuckDBHardClose,
   ownDuckDBConnection,
} from "./duckdb_hard_close";
import {
   installDuckDBStatementGate,
   withStatementGate,
} from "./duckdb_statement_gate";
import {
   computeNativePoolSize,
   nativeCall,
   nativePoolSize,
   resyncWallClockForTesting,
   timingFields,
   wallClockMs,
   withStatementTiming,
} from "./statement_timing";
import {
   emitStatementUsage,
   meterStatement,
} from "../connections/statement_usage";

installDuckDBStatementGate();
// After the gate, as connection.ts installs them, so the hard close wraps the
// gate. Without it the afterAll below hard-closes nothing.
installDuckDBHardClose();

/** The fields this split adds to a statement_usage record. */
const TIMING_KEYS = [
   "exec_ms",
   "gate_wait_ms",
   "instance",
   "native_in_flight",
   "native_pool",
   "session",
   "session_in_flight",
];

/** A promise and its resolver, to hold a gate open until a test lets go. */
function latch(): { done: Promise<void>; open: () => void } {
   let open!: () => void;
   const done = new Promise<void>((resolve) => (open = resolve));
   return { done, open };
}

/** Lets queued microtasks and timers run. */
const tick = () => new Promise((resolve) => setTimeout(resolve, 5));

/**
 * A fake session: any object takes the statement gate through
 * `withStatementGate`, as a build session does, without native DuckDB.
 */
const fakeSession = () => ({});

function captureUsage() {
   const spy = spyOn(logger, "info");
   const records = () =>
      (spy.mock.calls as unknown as [unknown, Record<string, unknown>][])
         .filter((c) => c[0] === "statement_usage")
         .map((c) => c[1]);
   return { spy, records };
}

/**
 * Every DuckDB this file opens is owned here and hard-closed after the file,
 * as production does on release. A refcount close leaves an instance's thread
 * pool to the GC, and a pool the GC frees later, during another spec in the
 * same process, moves that spec's thread count (the hard close spec's
 * mutation check counts threads).
 */
const owner = {};
afterAll(() => hardCloseOwnedDuckDBConnections(owner));

/** A DuckDB of its own: a temp directory of its own keeps its instance apart. */
function ownDuckDB(name: string, dir = tmpdir()): DuckDBConnection {
   const connection = new DuckDBConnection({
      name,
      databasePath: ":memory:",
      workingDirectory: ".",
      tempDirectory: path.join(dir, `timing-duckdb-${randomUUID()}`),
   });
   ownDuckDBConnection(owner, connection);
   return connection;
}

const BASE = {
   environment: "e",
   connection: "lake",
   surface: "serve",
} as const;

describe("the native pool size", () => {
   // As measured on Bun 1.4.4 in `docker run --cpus N oven/bun:1.4.4-slim`
   // (readers blocked at once on FIFOs; see the PR) and on macOS.
   const bun = (cpus: number, uvThreadpoolSize?: string, gomaxprocs?: string) =>
      computeNativePoolSize({ uvThreadpoolSize, gomaxprocs, bunCpus: cpus });
   const node = (uvThreadpoolSize?: string, gomaxprocs?: string) =>
      computeNativePoolSize({
         uvThreadpoolSize,
         gomaxprocs,
         bunCpus: undefined,
      });

   it("under Bun is its CPU count, with a floor of 2", () => {
      expect(bun(18)).toBe(18);
      expect(bun(3)).toBe(3);
      expect(bun(1)).toBe(2);
   });

   it("under Bun is UV_THREADPOOL_SIZE, then GOMAXPROCS, each when an integer of at least 2", () => {
      expect(bun(2, "16")).toBe(16);
      expect(bun(3, "2")).toBe(2);
      expect(bun(3, "+6")).toBe(6);
      expect(bun(3, "5", "8")).toBe(5);
      expect(bun(2, undefined, "3")).toBe(3);
      expect(bun(3, "1", "8")).toBe(8);
      for (const ignored of ["1", "0", "abc", "6.5", "", "-2"]) {
         expect(bun(3, ignored)).toBe(3);
         expect(bun(3, undefined, ignored)).toBe(3);
      }
   });

   it("under Node is UV_THREADPOOL_SIZE read as libuv's atoi reads it, clamped to 1..1024, else 4, and never GOMAXPROCS", () => {
      expect(node("16")).toBe(16);
      expect(node("1")).toBe(1);
      expect(node("0")).toBe(1);
      expect(node("5000")).toBe(1024);
      // Measured on Node 24: empty and `abc` give 1, `6.5` gives 6.
      expect(node(" 8")).toBe(8);
      expect(node("6.5")).toBe(6);
      expect(node("")).toBe(1);
      expect(node("abc")).toBe(1);
      expect(node(undefined)).toBe(4);
      expect(node(undefined, "8")).toBe(4);
   });

   it("is read once, as a positive integer", () => {
      expect(Number.isInteger(nativePoolSize())).toBe(true);
      expect(nativePoolSize()).toBeGreaterThan(0);
      expect(nativePoolSize()).toBe(nativePoolSize());
   });
});

describe("the wait for a session, apart from the run", () => {
   it("is absent when the statement took no gate", async () => {
      const { timing, result } = withStatementTiming(async () => 1);
      await result;
      expect(timingFields(timing, 3)).toBeUndefined();
   });

   it("is about zero with no contention, and the rest is the run", async () => {
      const session = fakeSession();
      let bodyStart = 0;
      let bodyEnd = 0;
      const { timing, result } = withStatementTiming(() =>
         withStatementGate(session, () => {
            bodyStart = performance.now();
            return new Promise((resolve) =>
               setTimeout(() => {
                  bodyEnd = performance.now();
                  resolve(undefined);
               }, 40),
            );
         }),
      );
      // Uncontended, the gate grants at once: the body has begun by the next
      // turn of the event loop, long before its own 40 ms timer fires.
      await new Promise((resolve) => setImmediate(resolve));
      expect(bodyStart).toBeGreaterThan(0);
      await result;
      const duration = performance.now() - timing.startedAt;
      const fields = timingFields(timing, duration)!;
      // Nothing queued ahead: the wait is the gate's bookkeeping alone.
      expect(fields.sessionInFlight).toBe(0);
      // The wait ended at the grant, before the body began.
      expect(timing.startedAt + fields.gateWaitMs).toBeLessThanOrEqual(
         bodyStart,
      );
      // So the whole run is exec, however long the process stalled before
      // the grant: compared by order, not by a wall-clock bound, which a
      // stall on a loaded runner can exceed (a 58 ms wait before a 42 ms run).
      expect(fields.execMs).toBeGreaterThanOrEqual(bodyEnd - bodyStart);
      expect(fields.gateWaitMs + fields.execMs).toBeCloseTo(duration, 6);
   });

   it("a second statement on one session waits through the first's run, in arrival order", async () => {
      const session = fakeSession();
      const order: string[] = [];
      const first = latch();
      let firstBodyEnd = 0;
      const a = withStatementTiming(() =>
         withStatementGate(session, async () => {
            order.push("first runs");
            await first.done;
            firstBodyEnd = performance.now();
         }),
      );
      await tick();
      const b = withStatementTiming(() =>
         withStatementGate(session, async () => {
            order.push("second runs");
         }),
      );
      const c = withStatementTiming(() =>
         withStatementGate(session, async () => {
            order.push("third runs");
         }),
      );
      await tick();
      expect(order).toEqual(["first runs"]);
      first.open();
      await Promise.all([a.result, b.result, c.result]);
      expect(order).toEqual(["first runs", "second runs", "third runs"]);

      const settle = performance.now();
      const second = timingFields(b.timing, settle - b.timing.startedAt)!;
      const third = timingFields(c.timing, settle - c.timing.startedAt)!;
      // The second's grant (its start plus its wait) came after the first's
      // run ended: its gate_wait_ms covers the first's exec.
      expect(b.timing.startedAt + second.gateWaitMs).toBeGreaterThanOrEqual(
         firstBodyEnd,
      );
      // Each saw the statements queued or running ahead of it.
      expect(second.sessionInFlight).toBe(1);
      expect(third.sessionInFlight).toBe(2);
      expect(third.gateWaitMs).toBeGreaterThanOrEqual(
         second.gateWaitMs - (c.timing.startedAt - b.timing.startedAt),
      );
   });

   it("sums every gate a multi-statement run waits at", async () => {
      const session = fakeSession();
      const holds = [latch(), latch()];
      const holderIn = [latch(), latch()];
      const lowerBounds: number[] = [];
      const holder = (i: number) =>
         withStatementGate(session, async () => {
            holderIn[i].open();
            await holds[i].done;
         });
      const releaseAfter = async (i: number, requestedBy: number) => {
         await tick();
         const releasedAt = performance.now();
         lowerBounds.push(releasedAt - requestedBy);
         holds[i].open();
      };

      void holder(0);
      await holderIn[0].done;
      const run = withStatementTiming(async () => {
         const one = withStatementGate(session, async () => undefined);
         void releaseAfter(0, performance.now());
         await one;
         void holder(1);
         await holderIn[1].done;
         const two = withStatementGate(session, async () => undefined);
         void releaseAfter(1, performance.now());
         await two;
      });
      await run.result;
      const fields = timingFields(
         run.timing,
         performance.now() - run.timing.startedAt,
      )!;
      // Each wait lasted at least from just after its request to the holder's
      // release, which is before its grant.
      expect(lowerBounds).toHaveLength(2);
      expect(fields.gateWaitMs).toBeGreaterThanOrEqual(
         lowerBounds[0] + lowerBounds[1],
      );
      expect(fields.sessionInFlight).toBe(1);
   });

   it("counts the native calls in flight at a grant", async () => {
      const held = latch();
      const native = nativeCall(() => held.done);
      const { timing, result } = withStatementTiming(() =>
         withStatementGate(fakeSession(), async () => undefined),
      );
      await result;
      held.open();
      await native;
      expect(timing.nativeInFlight).toBeGreaterThanOrEqual(1);
   });

   it("a waiter whose wait is abandoned leaves the session's count", async () => {
      // Through a stream's abortable acquire on a real connection.
      const conn = ownDuckDB("abandon");
      try {
         await conn.runSQL("SELECT 1");
         const hold = latch();
         const holding = withStatementGate(conn, () => hold.done);
         await tick();
         const controller = new AbortController();
         const stream = conn.runSQLStream("SELECT 1 AS one", {
            abortSignal: controller.signal,
         });
         const pulled = stream.next();
         await tick();
         controller.abort();
         expect((await pulled).done).toBe(true);
         hold.open();
         await holding;
         const { timing, result } = withStatementTiming(() =>
            conn.runSQL("SELECT 1"),
         );
         await result;
         expect(timing.sessionInFlight).toBe(0);
      } finally {
         await conn.close();
      }
   });
});

describe("statement_usage records the split", () => {
   let restore: (() => void) | undefined;
   afterEach(() => restore?.());
   const connections: DuckDBConnection[] = [];
   afterAll(async () => {
      for (const c of connections) await c.close();
   });

   it("adds the fields to a record, its wait and run adding up to its duration", () => {
      const { spy, records } = captureUsage();
      restore = () => spy.mockRestore();
      emitStatementUsage({
         ...BASE,
         durationMs: 12.6,
         timing: {
            gateWaitMs: 4.4,
            execMs: 8.2,
            nativeInFlight: 3,
            nativePool: 16,
            instance: 2,
            session: 5,
            sessionInFlight: 1,
         },
         status: "ok",
      });
      expect(records()[0]).toMatchObject({
         duration_ms: 13,
         gate_wait_ms: 4,
         exec_ms: 9,
         native_in_flight: 3,
         native_pool: 16,
         instance: 2,
         session: 5,
         session_in_flight: 1,
      });
   });

   it("meters a served statement on DuckDB: stable ids per connection, different across connections", async () => {
      const one = ownDuckDB("one");
      const two = ownDuckDB("two");
      connections.push(one, two);
      const { spy, records } = captureUsage();
      restore = () => spy.mockRestore();
      for (const c of [one, two, one, two]) {
         const { usage } = await meterStatement(BASE, () =>
            c.runSQL("SELECT 1 AS x"),
         );
         usage.emit();
      }
      const got = records();
      expect(got).toHaveLength(4);
      for (const record of got) {
         for (const key of TIMING_KEYS) {
            expect(typeof record[key]).toBe("number");
         }
         expect(
            (record.gate_wait_ms as number) + (record.exec_ms as number),
         ).toBe(record.duration_ms as number);
         expect(record.native_pool).toBe(nativePoolSize());
      }
      const [a1, b1, a2, b2] = got;
      expect([a2.instance, a2.session]).toEqual([a1.instance, a1.session]);
      expect([b2.instance, b2.session]).toEqual([b1.instance, b1.session]);
      expect(b1.instance).not.toBe(a1.instance);
      expect(b1.session).not.toBe(a1.session);
   });

   it("records the split on a failed statement too", async () => {
      const c = ownDuckDB("fails");
      connections.push(c);
      const { spy, records } = captureUsage();
      restore = () => spy.mockRestore();
      await expect(
         meterStatement(BASE, () => c.runSQL("SELECT * FROM no_such_table")),
      ).rejects.toThrow();
      expect(records()[0]).toMatchObject({
         status: "error",
         gate_wait_ms: expect.any(Number),
         exec_ms: expect.any(Number),
      });
   });
});

describe("the never-log rule for the split", () => {
   let restore: (() => void) | undefined;
   afterEach(() => restore?.());

   it("carries only non-negative integers: no path, connection string, catalog or secret", async () => {
      const secret = `s3cr3t-${randomUUID()}`;
      const dir = path.join(tmpdir(), `tenant-${secret}`);
      const c = ownDuckDB(`conn-${secret}`, dir);
      const { spy, records } = captureUsage();
      restore = () => spy.mockRestore();
      try {
         const { usage } = await meterStatement(
            { ...BASE, catalog: "the_catalog" },
            () => c.runSQL(`SELECT '${secret}' AS v`),
         );
         usage.emit();
      } finally {
         await c.close();
      }
      const record = records()[0];
      for (const key of TIMING_KEYS) {
         const value = record[key];
         expect(Number.isInteger(value)).toBe(true);
         expect(value as number).toBeGreaterThanOrEqual(0);
      }
      const split = JSON.stringify(
         Object.fromEntries(TIMING_KEYS.map((k) => [k, record[k]])),
      );
      for (const leaked of [secret, dir, "the_catalog", "tenant-", "/"]) {
         expect(split).not.toContain(leaked);
      }
   });
});

describe("the wall clock's sync to a tick of Date.now()", () => {
   /**
    * A fake pair of clocks: each read of either advances the monotonic time
    * by `stepMs`, and `Date.now()` reads the true wall time, `offsetMs` past
    * it, cut to the millisecond. `stallMs` is spent once, inside the first
    * `Date.now()` read that sees a tick, as a descheduled thread would.
    */
   function fakeClocks(params: {
      offsetMs: number;
      stepMs: number;
      stallMs?: number;
      frozenWall?: number;
   }) {
      let t = 1_000.0004;
      let lastPerf = t;
      let lastWall: number | undefined;
      let stall = params.stallMs ?? 0;
      const perf = spyOn(performance, "now").mockImplementation(() => {
         t += params.stepMs;
         lastPerf = t;
         return t;
      });
      const date = spyOn(Date, "now").mockImplementation(() => {
         if (params.frozenWall !== undefined) return params.frozenWall;
         t += params.stepMs;
         let wall = Math.floor(t + params.offsetMs);
         if (stall > 0 && lastWall !== undefined && wall !== lastWall) {
            t += stall;
            stall = 0;
            wall = Math.floor(t + params.offsetMs);
         }
         lastWall = wall;
         return wall;
      });
      return {
         lastPerf: () => lastPerf,
         restore: () => {
            perf.mockRestore();
            date.mockRestore();
            resyncWallClockForTesting();
         },
      };
   }

   it("passes over a tick seen through a stall, and syncs to the next to the microsecond", () => {
      const offsetMs = 1_796_000_000_000.25;
      const clocks = fakeClocks({ offsetMs, stepMs: 0.001, stallMs: 0.04 });
      try {
         resyncWallClockForTesting();
         const now = wallClockMs();
         // A sync taken at the stalled tick would be off by up to the 40 µs
         // stall; the next tick's window is 2 µs, so the error is under it.
         expect(Math.abs(now - (clocks.lastPerf() + offsetMs))).toBeLessThan(
            0.002,
         );
      } finally {
         clocks.restore();
      }
   });

   it("settles for the whole millisecond, and does not spin forever, when Date.now() never ticks", () => {
      const frozenWall = 1_796_000_000_000;
      const clocks = fakeClocks({ offsetMs: 0, stepMs: 0.001, frozenWall });
      try {
         resyncWallClockForTesting();
         const now = wallClockMs();
         expect(now).toBeGreaterThanOrEqual(frozenWall);
         expect(now).toBeLessThan(frozenWall + 1);
      } finally {
         clocks.restore();
      }
   });
});
