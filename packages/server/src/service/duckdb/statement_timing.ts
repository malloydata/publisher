// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Where a metered statement's time went: waiting for its DuckDB session, or
 * running on it.
 *
 * A statement on a DuckDB connection queues twice. First at the connection's
 * statement gate (duckdb_statement_gate.ts): one statement at a time per
 * session. Then, once granted, for a worker of the process's native pool,
 * which every blocking `@duckdb/node-api` call runs on (Bun's native pool, or
 * libuv's threadpool under Node). JavaScript sees the first queue, so it is
 * split out (`gate_wait_ms`); it cannot see when a native job starts, so the
 * second stays inside `exec_ms`, and `native_in_flight` beside `native_pool`
 * says when it may have bound.
 *
 * `meterStatement` (statement_usage.ts) opens a {@link StatementTiming} around
 * the statement's body; the gate writes into it from inside that async
 * context. A run that issues several statements sums them, and acquires made
 * in parallel inside one run add up their waits, capped at the duration.
 *
 * Every id here is a per-process counter: it names no path, connection
 * string, catalog or credential, and is comparable only between records of
 * one `worker`.
 */

import { AsyncLocalStorage } from "node:async_hooks";
import { externalEnv } from "../../settings";
import { duckDBInstanceId } from "./duckdb_lockdown";
import { destinationThreadsOf } from "./duckdb_session_setup";
import { assertTestSeam } from "../../test_seam";

/** What the gate observed while one metered statement ran. */
export interface StatementTiming {
   /** When metering started (`performance.now()`). */
   readonly startedAt: number;
   /** When the run first asked for a gate: what came before is the lookup. */
   firstRequestAt?: number;
   /** Request to grant, summed over every gate the run took. */
   queuedMs: number;
   /** The native calls in flight process-wide at a grant, the most seen. */
   nativeInFlight?: number;
   /** The native instance of the first session granted. */
   instance?: number;
   /**
    * The thread count of the instance of the first session asked for, when
    * it is a storage destination's with its own (`duckdb.destinationThreads`);
    * undefined otherwise. Read at request, so a run cancelled while it waits
    * for that session has it too.
    */
   threads?: number;
   /** The first session granted. */
   session?: number;
   /** Statements queued or running on a session when this run asked for it, the most seen. */
   sessionInFlight?: number;
   /**
    * Each hold of a session's gate the run took, in grant order: the session
    * and the wall-clock span it held the gate for ({@link wallClockMs}, so
    * it compares with DuckDB's log timestamps, to the microsecond). Only this run's statement runs on
    * that session inside the span, so a per-session log read can be cut to it
    * (storage_read.ts).
    */
   holds?: SessionHold[];
   /**
    * Run as each of this run's holds ends, while the gate is still held and
    * before the next statement queued on the session is granted it, so work
    * on the session here waits for nothing. The statement's result has
    * already gone back to its caller, which does not wait for it: the next
    * statement on the session does. `inHold` runs its argument as part of
    * the hold: a statement it runs on the session passes the gate. Runs
    * after a statement that failed as well as one that succeeded. Called
    * synchronously by the gate as the statement settles. Must not throw.
    */
   beforeRelease?: (
      hold: SessionHold,
      inHold: <T>(fn: () => Promise<T>) => Promise<T>,
   ) => Promise<void>;
}

/** `Date.now()` minus `performance.now()`, found at a tick of `Date.now()`. */
let clockOffset: number | undefined;

/** The widest window, in milliseconds, a tick is accepted through: 5 µs. */
const SYNC_WINDOW_MS = 0.005;

/**
 * The offset at the moment `Date.now()` ticks, so it is exact to the loop's
 * few microseconds rather than to a whole millisecond. A tick is known only
 * to lie between the monotonic reads either side of the `Date.now()` that
 * saw it, so a thread descheduled inside the loop widens that window and
 * leaves the offset off by the whole stall (tens of microseconds seen on a
 * CI runner). A tick found through a window wider than {@link SYNC_WINDOW_MS}
 * is passed over for the next one; the narrowest seen is used if none is
 * narrow enough. Spins for 5 ms at most, once a minute; a frozen `Date.now()`
 * spins the whole 5 ms and settles for the whole millisecond.
 */
function syncClock(): number {
   let seen = Date.now();
   let before = performance.now();
   const deadline = before + 5;
   let best = NaN;
   let bestWindow = Infinity;
   for (;;) {
      const wall = Date.now();
      const after = performance.now();
      if (wall !== seen) {
         const window = after - before;
         if (window < bestWindow) {
            bestWindow = window;
            best = wall - (before + after) / 2;
         }
         if (window <= SYNC_WINDOW_MS) return best;
         seen = wall;
      }
      // A frozen Date.now() (a test's fake clock) never ticks: settle for
      // the whole millisecond rather than spin forever.
      if (after > deadline) {
         return Number.isNaN(best) ? wall + 0.5 - after : best;
      }
      before = after;
   }
}

/** When the offset was last synced, in `performance.now()` time. */
let clockSyncedAt = 0;

/**
 * Times the wall clock was seen to step: `Date.now()` moved at least
 * {@link CLOCK_STEP_MS} from where the monotonic clock put it. An NTP step or
 * a VM resume does that; the slow drift between the two clocks, which a
 * resync absorbs, stays far below it. A hold that saw one has no span a log
 * read can trust.
 */
let clockSteps = 0;

/**
 * How far `Date.now()` must move from the estimate to count as a step. Drift
 * between two reads of the clock stays under it unless no statement read the
 * clock for 20 s at NTP's fastest slew (500 ppm); a step smaller than it can
 * cut that much off the end of a hold's span.
 */
const CLOCK_STEP_MS = 10;

/** The count of wall-clock steps seen so far ({@link wallClockMs}). */
export function clockStepCount(): number {
   return clockSteps;
}

/** Synced again this often, so a slow drift between the two clocks stays small. */
const CLOCK_RESYNC_MS = 60_000;

/**
 * The wall-clock time in milliseconds with a microsecond fraction: the clock
 * DuckDB stamps its log with, which `Date.now()` gives only to the whole
 * millisecond. Synced to a tick of `Date.now()` on first use, after a step
 * (the estimate leaving the millisecond `Date.now()` reports), and each
 * minute.
 */
export function wallClockMs(): number {
   const wall = Date.now();
   const p = performance.now();
   let now = clockOffset === undefined ? NaN : clockOffset + p;
   // The tolerance covers a tick between the two reads. A drift inside the
   // millisecond passes the check, so the offset is also synced each minute.
   if (Math.abs(now - wall) >= CLOCK_STEP_MS) clockSteps++;
   if (
      !(now >= wall - 0.05 && now < wall + 1.05) ||
      p - clockSyncedAt > CLOCK_RESYNC_MS
   ) {
      clockOffset = syncClock();
      clockSyncedAt = performance.now();
      now = clockOffset + clockSyncedAt;
   }
   return now;
}

/**
 * Syncs the clock to `Date.now()` now. The two clocks drift apart by a few
 * parts per million (about 4.5 ppm, 270 microseconds a minute, measured on
 * macOS, where the monotonic clock is not slewed with the wall clock), so a
 * test that compares {@link wallClockMs} with another clock to the
 * microsecond starts from a fresh sync rather than one up to a minute old.
 */
export function resyncWallClockForTesting(): void {
   assertTestSeam("resyncWallClockForTesting");
   clockOffset = syncClock();
   clockSyncedAt = performance.now();
}

/** One hold of a session's statement gate. */
export interface SessionHold {
   readonly connection: object;
   readonly grantedAt: number;
   /** {@link clockStepCount} at the grant. */
   readonly clockStepsAtGrant: number;
   /** Unset while the gate is held. */
   releasedAt?: number;
}

/** The split a usage record carries; absent when the run took no gate. */
export interface StatementTimingFields {
   gateWaitMs: number;
   execMs: number;
   nativeInFlight?: number;
   nativePool: number;
   instance?: number;
   threads?: number;
   session?: number;
   sessionInFlight?: number;
}

const current = new AsyncLocalStorage<StatementTiming>();

/**
 * Runs `body` with a fresh {@link StatementTiming} the gate writes into. A
 * `meterStatement` nested inside another opens its own store, which shadows
 * the outer one for its body: the inner record gets those waits, the outer
 * does not.
 */
export function withStatementTiming<T>(body: () => Promise<T>): {
   timing: StatementTiming;
   result: Promise<T>;
} {
   const timing: StatementTiming = {
      startedAt: performance.now(),
      queuedMs: 0,
   };
   // Async, so a body that throws before it awaits rejects instead.
   return { timing, result: current.run(timing, async () => body()) };
}

/**
 * The record's fields once the statement settled, `durationMs` after
 * `timing.startedAt`. `gate_wait_ms` is everything before the first gate
 * request (the connection lookup, a re-prepare, a cold open) plus each gate
 * wait, capped at the duration; `exec_ms` is the rest, so the two add up to
 * `duration_ms`. For a single statement `exec_ms` runs from grant to settle;
 * a run of several also counts the JavaScript between them and the building
 * of its result. Undefined when the run took no gate: a connection that is
 * not DuckDB, or a gate that is off.
 */
export function timingFields(
   timing: StatementTiming,
   durationMs: number,
): StatementTimingFields | undefined {
   if (timing.firstRequestAt === undefined) return undefined;
   const wait = Math.min(
      durationMs,
      Math.max(0, timing.firstRequestAt - timing.startedAt + timing.queuedMs),
   );
   return {
      gateWaitMs: wait,
      execMs: Math.max(0, durationMs - wait),
      nativeInFlight: timing.nativeInFlight,
      nativePool: nativePoolSize(),
      instance: timing.instance,
      threads: timing.threads,
      session: timing.session,
      sessionInFlight: timing.sessionInFlight,
   };
}

// --- The gate's side --------------------------------------------------------

/** Statements queued at or holding each session's gate. */
const sessionLoad = new WeakMap<object, number>();
/** A per-process serial per session, in the order sessions are first granted. */
const sessionIds = new WeakMap<object, number>();
let lastSessionId = 0;
/** Blocking native DuckDB calls in flight, process-wide. */
let nativeCalls = 0;

/** Statements queued at or holding `connection`'s gate; for a test to wait on. */
export function sessionQueueDepthForTests(connection: object): number {
   assertTestSeam("sessionQueueDepthForTests");
   return sessionLoad.get(connection) ?? 0;
}

function sessionId(connection: object): number {
   let id = sessionIds.get(connection);
   if (id === undefined) {
      id = ++lastSessionId;
      sessionIds.set(connection, id);
   }
   return id;
}

function maxOf(a: number | undefined, b: number): number {
   return a === undefined ? b : Math.max(a, b);
}

/** One gate acquire, from its request: the gate calls exactly one of `granted` or `abandoned`, then `released` after a grant. */
export interface GateTicket {
   granted(): void;
   /**
    * The run's {@link StatementTiming.beforeRelease} for this hold, or
    * undefined when there is none to run, so the gate releases at once as it
    * always has. Never rejects.
    */
   finishing(
      inHold: <T>(fn: () => Promise<T>) => Promise<T>,
   ): Promise<void> | undefined;
   abandoned(): void;
   released(): void;
}

/**
 * The gate asks for `connection`'s session. Records the queue it joins in the
 * running statement's timing, if one is metered, and counts itself on the
 * session until it is released or abandons the wait.
 */
export function gateRequested(connection: object): GateTicket {
   const requestedAt = performance.now();
   const timing = current.getStore();
   const ahead = sessionLoad.get(connection) ?? 0;
   sessionLoad.set(connection, ahead + 1);
   if (timing) {
      timing.firstRequestAt ??= requestedAt;
      timing.sessionInFlight = maxOf(timing.sessionInFlight, ahead);
      // Read at request, not grant, so a statement cancelled while it waits
      // for a destination's session still reports the destination's pool.
      if (timing.session === undefined && timing.threads === undefined) {
         timing.threads = destinationThreadsOf(connection);
      }
   }
   let done = false;
   let hold: SessionHold | undefined;
   const leave = () => {
      if (done) return;
      done = true;
      if (hold) hold.releasedAt = wallClockMs();
      sessionLoad.set(
         connection,
         Math.max(0, (sessionLoad.get(connection) ?? 1) - 1),
      );
   };
   return {
      granted() {
         // A wait already abandoned (its signal fired) hands its turn on
         // unrun: no grant to record.
         if (done || !timing) return;
         timing.queuedMs += performance.now() - requestedAt;
         timing.nativeInFlight = maxOf(timing.nativeInFlight, nativeCalls);
         if (timing.session === undefined) {
            timing.session = sessionId(connection);
            timing.instance = instanceOf(connection);
         }
         // Only a run that reads its holds back records them: the clock
         // they are timed by costs a sync now and then.
         if (timing.beforeRelease) {
            hold = {
               connection,
               grantedAt: wallClockMs(),
               clockStepsAtGrant: clockSteps,
            };
            (timing.holds ??= []).push(hold);
         }
      },
      finishing(inHold) {
         if (done || !hold || !timing?.beforeRelease) return undefined;
         try {
            // Its own failure is its own to record; the statement stands.
            return timing.beforeRelease(hold, inHold).catch(() => {});
         } catch {
            return undefined;
         }
      },
      abandoned: leave,
      released: leave,
   };
}

/** The timing of the metered run the calling context is part of, if any. */
export function currentStatementTiming(): StatementTiming | undefined {
   return current.getStore();
}

function instanceOf(connection: object): number | undefined {
   try {
      return duckDBInstanceId(connection);
   } catch {
      return undefined;
   }
}

/**
 * Counts `call` as a blocking native call in flight until it settles.
 * Approximate: a wrapped `runDuckDBQuery` counts its run and its row fetch
 * (`getRowObjectsJson`) as one call, and `instance.connect()` and raw `.run`
 * calls outside `runDuckDBQuery` (instance sharing, lockdown) are not counted.
 */
export async function nativeCall<T>(call: () => Promise<T>): Promise<T> {
   nativeCalls++;
   try {
      return await call();
   } finally {
      nativeCalls--;
   }
}

// --- The native pool --------------------------------------------------------

let nativePool: number | undefined;

/**
 * The size of the pool every blocking `@duckdb/node-api` call runs on, as the
 * runtime sizes it. Read once: Bun and libuv size the pool from the
 * environment at start.
 */
export function nativePoolSize(): number {
   return (nativePool ??= computeNativePoolSize({
      uvThreadpoolSize: externalEnv("UV_THREADPOOL_SIZE"),
      gomaxprocs: externalEnv("GOMAXPROCS"),
      bunCpus:
         process.versions.bun !== undefined
            ? (globalThis.navigator?.hardwareConcurrency ?? 1)
            : undefined,
   }));
}

/** An unsigned integer as the runtime reads one (`6` and `+6`, not `6.5`). */
function integerOf(value: string | undefined): number | undefined {
   return value !== undefined && /^\+?\d+$/.test(value)
      ? Number(value)
      : undefined;
}

/**
 * libuv's reading of a set `UV_THREADPOOL_SIZE`: `atoi` (the leading integer
 * after optional whitespace, so `" 8"` is 8 and `6.5` is 6; empty or `abc` is
 * 0) into an unsigned count, 0 raised to 1 and anything above 1024 lowered to
 * it. A negative value wraps to a huge unsigned one, so it is 1024. Measured
 * on Node 24: empty and `abc` give 1, `6.5` gives 6.
 */
function libuvThreads(value: string): number {
   const leading = /^\s*([+-]?\d+)/.exec(value);
   const n = leading ? Number(leading[1]) : 0;
   if (n < 0) return 1024;
   return Math.min(1024, Math.max(1, n));
}

/**
 * {@link nativePoolSize}'s rule. Under Bun (`bunCpus` its CPU count,
 * `navigator.hardwareConcurrency`, which follows a cgroup CPU quota rounded
 * down): `UV_THREADPOOL_SIZE` when it is an integer of at least 2, else
 * `GOMAXPROCS` on the same terms, else the CPU count with a floor of 2; a
 * value below 2 is ignored, not applied. Measured on Bun 1.4.4 (Linux, under
 * `docker --cpus`, and macOS). Under Node, libuv's: a set
 * `UV_THREADPOOL_SIZE` read as `atoi` reads it (see {@link libuvThreads}),
 * else 4; Node does not read `GOMAXPROCS`.
 */
export function computeNativePoolSize(env: {
   uvThreadpoolSize: string | undefined;
   gomaxprocs: string | undefined;
   bunCpus: number | undefined;
}): number {
   const uv = integerOf(env.uvThreadpoolSize);
   if (env.bunCpus === undefined) {
      return env.uvThreadpoolSize === undefined
         ? 4
         : libuvThreads(env.uvThreadpoolSize);
   }
   if (uv !== undefined && uv >= 2) return uv;
   const go = integerOf(env.gomaxprocs);
   if (go !== undefined && go >= 2) return go;
   return Math.max(2, Math.floor(env.bunCpus));
}
