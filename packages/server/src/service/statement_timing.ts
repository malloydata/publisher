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
 * context. A run that issues several statements sums them.
 *
 * Every id here is a per-process counter: it names no path, connection
 * string, catalog or credential, and is comparable only between records of
 * one `worker`.
 */

import { AsyncLocalStorage } from "node:async_hooks";
import { externalEnv } from "../settings";
import {
   availableCpus,
   nativePoolSize as registryNativePoolSize,
} from "../settings/registry/storage";
import { duckDBInstanceId } from "./duckdb_lockdown";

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
   /** The first session granted. */
   session?: number;
   /** Statements queued or running on a session when this run asked for it, the most seen. */
   sessionInFlight?: number;
}

/** The split a usage record carries; absent when the run took no gate. */
export interface StatementTimingFields {
   gateWaitMs: number;
   execMs: number;
   nativeInFlight?: number;
   nativePool: number;
   instance?: number;
   session?: number;
   sessionInFlight?: number;
}

const current = new AsyncLocalStorage<StatementTiming>();

/** Runs `body` with a fresh {@link StatementTiming} the gate writes into. */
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
 * `timing.startedAt`. `gate_wait_ms` is the time before the first gate request
 * (the connection lookup) plus every request-to-grant; `exec_ms` is the rest,
 * so the two add up to `duration_ms`. Undefined when the run took no gate: a
 * connection that is not DuckDB, or a gate that is off.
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
   }
   let done = false;
   const leave = () => {
      if (done) return;
      done = true;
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
      },
      abandoned: leave,
      released: leave,
   };
}

function instanceOf(connection: object): number | undefined {
   try {
      return duckDBInstanceId(connection);
   } catch {
      return undefined;
   }
}

/**
 * Counts `call` as a blocking native call in flight until it settles. A lower
 * bound: `instance.connect()`, the row fetch db-duckdb makes after `run`
 * returns, and raw `.run` calls outside `runDuckDBQuery` are not counted.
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
 * The size of the pool every blocking `@duckdb/node-api` call runs on:
 * `UV_THREADPOOL_SIZE` when it is a positive integer, else the CPUs available
 * under Bun (its native pool's default), else 4 under Node (libuv's). Read
 * once: Bun and libuv size the pool from the environment at start.
 */
export function nativePoolSize(): number {
   return (nativePool ??= computeNativePoolSize(
      externalEnv("UV_THREADPOOL_SIZE"),
      process.versions.bun !== undefined,
      availableCpus,
   ));
}

/** {@link nativePoolSize}'s rule, for a test. */
export function computeNativePoolSize(
   uvThreadpoolSize: string | undefined,
   isBun: boolean,
   cpus: () => number,
): number {
   // One rule with the setting default and the boot log (settings/registry/storage.ts).
   return registryNativePoolSize({ uvThreadpoolSize, bun: isBun, cpus });
}
