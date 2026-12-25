// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * One statement at a time per DuckDB connection.
 *
 * `@malloydata/db-duckdb` runs every statement on one native connection, and
 * DuckDB 2.0 refuses a statement on a connection whose streaming result is
 * still open (`Resource In Use Error: connection has an open result`). So two
 * parallel `runSQLStream` calls (the raw SQL endpoints stream), or a `runSQL`
 * that overlaps a stream, would fail. (DuckDB 1.x instead closed the open
 * result, and the stream ended quietly short of its rows.) This gate holds
 * each statement, and each stream from its first row to its end, behind the
 * one before it on the same connection. DuckDB already ran them one after
 * another; only the refusal goes.
 *
 * Wraps the same two entry points as duckdb_hard_close.ts, and is installed
 * first so the hard close counts a queued statement as in flight too (not one
 * waiting in withStatementGate; after close() that fails before native code).
 *
 * Known holds: a stream nobody finishes or returns holds the gate until its
 * instance dies (duckdb_hard_close.ts returns it then), and so does
 * a consumer that runs another statement on the same connection inside its
 * `for await` (its only consumer, stream_helpers.ts, drains with `for await`).
 * `idle()` deadlocks only if another caller starts setup outside the gate after
 * `isSetup` was reset; Publisher only calls `shutdown("close")`.
 *
 * Metering: each acquire reports its request, grant and release to
 * statement_timing.ts, so a metered statement's record separates waiting here
 * from running (`gate_wait_ms`, `exec_ms`); a native call run past the gate
 * counts toward `native_in_flight`. Neither changes when a statement runs.
 *
 * Early ends: a stream that ends before its result is read to the end (a row
 * cap, an abort, a stopped reader, a death) interrupts its handle and closes
 * its result (node-api 2.0's `closeSync`) before the gate is released, since
 * a result left open refuses the connection's next statement and keeps its
 * instance's file open. Every stream closes its result however it ends.
 *
 * Stalls: a fetch of a stream's next rows that returns nothing for
 * `duckdb.streamStallTimeoutMs` interrupts its statement and fails the stream
 * with {@link DuckDBStreamStalledError}, a 503 to retry, once the fetch has
 * ended, so the gate is released with no native call left on the connection.
 * DuckDB can spin forever in a streaming fetch (`BufferedData::
 * ReplenishBuffer` waiting on a result collector it never unblocks), holding
 * this gate: duckdb#27721, still open on 2.0, which made it rarer (about one
 * in 220 runs of its reproduction) without fixing it, and duckdb#28660. The
 * interrupt ends that spin only in `SimpleBufferedData`, which
 * reads the flag on every pass and ends the stream; a stream DuckDB serves
 * through `BatchedBufferedData` (an order-preserving plan whose sources
 * support a batch index, on an instance of more than one thread) never reads
 * it, so a stall there still holds the gate until an upstream fix. At one
 * thread, the default on a one-CPU host, every stream is simple.
 *
 * Cancels: a statement whose signal aborts while it holds the gate is
 * interrupted (`connection.interrupt()`), and so is a stream, from the gate
 * until its end, its first chunk included. The signal is `runSQL`'s or
 * `runSQLStream`'s `abortSignal`, or the one statement_cancel.ts's
 * `withStatementAbort` names for a driver call that takes none. DuckDB's
 * interrupt is per native connection and the gate lets one statement run on
 * it, so it can only reach that statement: another wrapper on the same
 * instance has its own native connection and is never touched, and an
 * interrupt that lands after the statement ended is dropped when the next one
 * starts. A statement aborted while it waits for the gate never runs. Whatever
 * an aborted statement then answers (DuckDB's `INTERRUPT Error`, or rows it
 * finished anyway) is replaced by the abort itself, {@link QueryCancelledError},
 * so a timeout answers 504 and never a late 200; an aborted stream ends
 * quietly, as db-duckdb's always has, and its caller answers the abort
 * (stream_helpers.ts). A fatal error stays itself for the hard close. The
 * connection's setup runs outside the signal: it is shared, and one caller's
 * abort must not cut it.
 *
 * Upstream fix: `@malloydata/db-duckdb` (malloydata/malloy) should serialize
 * statements per native connection, or hold the connection for a stream's life,
 * and `runSQLStream` should throw on abort instead of returning quietly.
 * Delete this module, and its install in connection.ts, once a release does.
 * malloydata/malloy#3316 closes the result however the stream ends (patched
 * into db-duckdb here until a release ships it); the stream body here also
 * interrupts an early end and watches for a stall.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { Lock } from "../locks";
import { AsyncLocalStorage } from "node:async_hooks";
import { DuckDBStreamStalledError, QueryCancelledError } from "../../errors";
import { logger } from "../../logger";
import { settings } from "../../settings";
import {
   dbDuckDBConnectionMembersMatch,
   instanceIdOf,
   instanceOfHandle,
   isOnAbandonedDuckDBInstance,
} from "./duckdb_hard_close";
import { DUCKDB_FATAL_ERROR } from "../../duckdb_fatal";
import { DUCKDB_STATEMENT_SEPARATOR } from "./single_select";
import {
   type CancelRecord,
   currentCancelRecord,
   outsideStatementAbort,
   statementAbortSignal,
   withStatementAbort,
   statementCancelled,
} from "../connections/statement_cancel";
import { gateRequested, nativeCall } from "./statement_timing";

/** A native streaming result, as far as the stream body reads it. */
interface NativeResult {
   closeSync(): void;
   fetchChunk(): Promise<unknown>;
   yieldRowObjectJson(): AsyncIterable<Record<string, unknown>[]>;
}

/** The node-api handle, as far as the stream body drives it. */
interface NativeHandle {
   interrupt(): void;
   stream(sql: string): Promise<NativeResult>;
}

interface StreamOptions {
   rowLimit?: number;
   abortSignal?: AbortSignal;
   queryMetadata?: unknown;
}

interface Internals {
   connection: NativeHandle | null;
   normalized: { setupSQL?: string };
   setup(): Promise<void>;
   runSQL(sql: string, options?: unknown): Promise<unknown>;
   readQueryOptions(): { rowLimit?: number };
   sqlWithQueryMetadata(sql: string, queryMetadata?: unknown): string;
   runDuckDBQuery(sql: string): Promise<unknown>;
   runSQLStream(sql: string, options?: unknown): AsyncIterableIterator<unknown>;
}

/**
 * Close `result`, interrupting its statement first when the stream ended
 * before its end (`early`); never throws. A failed fetch has already closed
 * it, so its close fails quietly. `closeSync` waits on the JS thread for the
 * statement's tasks still running after the interrupt (a remote read can take
 * seconds), so an interrupted statement is first awaited in a fetch, which
 * waits for them off it. That fetch would also abort a transaction left open
 * on the connection, so with `inTransaction` the close waits instead.
 */
async function closeResult(
   handle: NativeHandle,
   result: NativeResult,
   early: boolean,
   inTransaction: boolean,
): Promise<void> {
   // Nothing on an abandoned instance is freed, and a native call on it is unmeasured.
   if (isOnAbandonedDuckDBInstance(handle)) return;
   if (early) {
      try {
         handle.interrupt();
      } catch {
         // The close below ends the statement all the same.
      }
      if (!inTransaction) {
         try {
            await result.fetchChunk();
         } catch {
            // The interrupt, as expected.
         }
         // The instance may have died, and been abandoned, during that wait.
         if (isOnAbandonedDuckDBInstance(handle)) return;
      }
   }
   try {
      result.closeSync();
   } catch {
      // Closed already, by a failed fetch.
   }
}

/**
 * `chunks`' next chunk, unless its fetch returns nothing for
 * `duckdb.streamStallTimeoutMs`: then `handle` is interrupted, which ends the
 * fetch, and {@link DuckDBStreamStalledError} is thrown once it has ended.
 */
async function nextChunk<T>(
   handle: NativeHandle,
   chunks: AsyncIterator<T>,
): Promise<IteratorResult<T>> {
   const stallMs = settings.get("duckdb.streamStallTimeoutMs");
   const fetching = chunks.next();
   if (stallMs === 0) return fetching;
   let timer: ReturnType<typeof setTimeout> | undefined;
   const stalled = new Promise<"stalled">((resolve) => {
      timer = setTimeout(() => resolve("stalled"), stallMs);
   });
   try {
      const step = await Promise.race([fetching, stalled]);
      if (step !== "stalled") return step;
   } finally {
      clearTimeout(timer);
   }
   logger.warn(
      "A DuckDB stream returned no rows in time; its statement is interrupted",
      {
         code: "duckdb_stream_stalled",
         stallMs,
         instance: instanceIdOf(instanceOfHandle(handle)),
      },
   );
   handle.interrupt();
   try {
      // DuckDB 2.0 rejects the interrupted fetch ("INTERRUPT Error").
      await fetching;
   } catch (error) {
      // A fatal error stays itself, so the hard close sees it and its crash
      // policy, not a retry, answers.
      if (error instanceof Error && DUCKDB_FATAL_ERROR.test(error.message)) {
         throw error;
      }
      throw new DuckDBStreamStalledError(stallMs, { cause: error });
   }
   // A fetch that returned as the interrupt landed: the statement is
   // interrupted all the same.
   throw new DuckDBStreamStalledError(stallMs);
}

/** db-duckdb's `runSQLStream`, whose early end interrupts its statement, and which closes its result however it ends. */
async function* runSQLStreamDraining(
   this: Internals,
   sql: string,
   { rowLimit, abortSignal, queryMetadata }: StreamOptions = {},
): AsyncIterableIterator<unknown> {
   const defaultOptions = this.readQueryOptions();
   rowLimit ??= defaultOptions.rowLimit;
   await this.setup();
   if (!this.connection) {
      throw new Error("Connection not open");
   }
   const statements = sql.split(DUCKDB_STATEMENT_SEPARATOR);
   while (statements.length > 1) {
      await this.runDuckDBQuery(statements[0]);
      statements.shift();
   }
   // An abort during the split statements reached an idle connection, whose
   // interrupt the next statement drops: do not start the main one.
   if (abortSignal?.aborted) return;
   // Read here, after the split statements, as db-duckdb does.
   const handle = this.connection as NativeHandle;
   const result = await handle.stream(
      this.sqlWithQueryMetadata(statements[0], queryMetadata),
   );
   let ended = false;
   try {
      let index = 0;
      const chunks = result.yieldRowObjectJson()[Symbol.asyncIterator]();
      for (;;) {
         const step = await nextChunk(handle, chunks);
         if (step.done) break;
         for (const row of step.value) {
            if (
               (rowLimit !== undefined && index >= rowLimit) ||
               abortSignal?.aborted
            ) {
               return;
            }
            index++;
            yield row;
         }
      }
      ended = true;
   } catch (error) {
      // A failed native fetch (a fatal error, a stall's interrupt) has ended
      // the statement; no interrupt runs on an instance whose death the hard
      // close has not yet judged.
      ended = true;
      throw error;
   } finally {
      // Only a setupSQL can leave a transaction open: caller and author SQL is
      // one SELECT.
      const inTransaction = /\b(begin|start)\b/i.test(
         this.normalized.setupSQL ?? "",
      );
      await closeResult(handle, result, !ended, inTransaction);
   }
}

/** Each connection's gate (`statementGate`, rank 96): a leaf, reentrant by context through `holding`. */
const gates = new WeakMap<object, Lock>();
/**
 * The connection whose gate the running async context holds, released once the
 * stream is done: a stream's own split-off statements run inside it and must not
 * queue behind it, but work it started without waiting inherits the context.
 */
const holding = new AsyncLocalStorage<{
   connection: object;
   held: boolean;
   /** A stream's hold, whose pulls already count as native calls in flight. */
   stream?: boolean;
}>();
let installed = false;
/** Whether the gate patched db-duckdb; false when its internals changed shape. */
let active = false;

/**
 * Takes the gate, or gives up when `signal` aborts first (undefined), so a
 * timed-out waiter, a stream or a statement with a signal, fails at its timer
 * instead of when the holder finishes.
 * A lock cannot cancel one waiter, so an abandoned acquire stays queued
 * and hands its turn straight on when it arrives.
 */
async function acquireUnlessAborted(
   connection: object,
   signal: AbortSignal | undefined,
): Promise<(() => Promise<void>) | undefined> {
   if (signal?.aborted) return undefined;
   const ticket = gateRequested(connection);
   const acquired = gateOf(connection)
      .acquire()
      .then((release) => {
         ticket.granted();
         return async () => {
            const finishing = ticket.finishing(inHoldOf(connection));
            if (finishing) await finishing;
            ticket.released();
            release();
         };
      });
   if (!signal) return acquired;
   let onAbort!: () => void;
   const aborted = new Promise<undefined>((resolve) => {
      onAbort = () => resolve(undefined);
      signal.addEventListener("abort", onAbort, { once: true });
   });
   try {
      const release = await Promise.race([acquired, aborted]);
      if (!release) {
         ticket.abandoned();
         void acquired.then(
            (handOn) => handOn(),
            () => {},
         );
      }
      return release;
   } finally {
      signal.removeEventListener("abort", onAbort);
   }
}

/**
 * `fn` holding `connection`'s gate (the lock's `run`), with the
 * wait and the hold reported to statement_timing.ts.
 */
async function exclusive<T>(
   connection: object,
   fn: () => Promise<T>,
): Promise<T> {
   const ticket = gateRequested(connection);
   let release: () => void;
   try {
      release = await gateOf(connection).acquire();
   } catch (error) {
      ticket.abandoned();
      throw error;
   }
   ticket.granted();
   // The result, or the error, goes back now; the session is handed on only
   // once the run's own work on it after the statement (statement_timing.ts's
   // `beforeRelease`) is done, so that work delays the next statement on the
   // session, never this one's caller. It runs after a failed statement too,
   // which may have read storage before it failed. `finishing` never rejects.
   const handOn = () => {
      const finishing = ticket.finishing(inHoldOf(connection));
      if (!finishing) {
         ticket.released();
         release();
         return;
      }
      void finishing.then(() => {
         ticket.released();
         release();
      });
   };
   try {
      const result = await fn();
      handOn();
      return result;
   } catch (error) {
      handOn();
      throw error;
   }
}

/** Runs its argument as part of a hold of `connection`'s gate: a statement it runs there passes straight through. */
function inHoldOf(connection: object): <T>(fn: () => Promise<T>) => Promise<T> {
   return (fn) => holding.run({ connection, held: true }, fn);
}

function gateOf(connection: object): Lock {
   let gate = gates.get(connection);
   if (!gate) {
      gate = new Lock("statementGate");
      gates.set(connection, gate);
   }
   return gate;
}

/**
 * Run `fn` holding `connection`'s gate, so the statements it runs on that
 * connection (which pass straight through, as a stream's own do) are not
 * interleaved with another caller's. Runs `fn` as is when the context already
 * holds that gate, or when the gate is not installed.
 */
export async function withStatementGate<T>(
   connection: object,
   fn: () => Promise<T>,
): Promise<T> {
   const hold = holding.getStore();
   if (!active || (hold?.held && hold.connection === connection)) return fn();
   return exclusive(connection, async () => {
      const mine = { connection, held: true };
      try {
         return await holding.run(mine, fn);
      } finally {
         mine.held = false;
      }
   });
}

/**
 * Run `fn` holding the gates of every one of `connections`, but only when
 * none is held now: a statement any of them starts meanwhile queues behind
 * `fn`. Answers `{ ran: false }` without running `fn` when a gate is taken,
 * or when the gate is not installed (nothing could hold those statements
 * back). For work on the connections' native instance that no statement of
 * theirs may overlap (a memory squeeze, duckdb_memory_release.ts). Only the
 * gates of `connections` are held: a connection that joins the instance
 * meanwhile is not among them, and its statements are not held back.
 */
export async function withStatementGatesIfFree<T>(
   connections: readonly object[],
   fn: () => Promise<T>,
): Promise<{ ran: true; value: T } | { ran: false }> {
   if (!active) return { ran: false };
   const mutexes = connections.map(gateOf);
   if (mutexes.some((mutex) => mutex.isLocked())) return { ran: false };
   // Every gate taken in one synchronous step: a free lock is taken at the
   // acquire() call, so no statement can take one of them between
   // two of ours and leave this waiting on it while holding the others.
   const acquiring = mutexes.map((mutex) => mutex.acquire());
   const releases = await Promise.all(acquiring);
   try {
      return { ran: true, value: await fn() };
   } finally {
      for (const release of releases.reverse()) release();
   }
}

/**
 * Interrupt `connection`'s native statement because `signal` aborted. Called
 * only while the caller holds the connection's gate, so the statement is the
 * caller's. Never on an abandoned instance, whose handles are held for good.
 */
function interruptFor(
   connection: Internals,
   record: CancelRecord | undefined,
): void {
   const handle = connection.connection;
   if (!handle || isOnAbandonedDuckDBInstance(handle)) return;
   try {
      handle.interrupt();
      if (record) record.interruptedAtDriver = true;
   } catch {
      // A handle closed under us has no statement left to stop.
   }
}

/** A failure of a statement `signal` aborted, answered as the abort, unless it is fatal (the hard close's to judge). */
function abortedFailure(signal: AbortSignal, error: unknown): unknown {
   if (error instanceof QueryCancelledError) return error;
   if (error instanceof Error && DUCKDB_FATAL_ERROR.test(error.message)) {
      return error;
   }
   return statementCancelled(signal, error);
}

/**
 * `run`, one statement on `connection` while the caller holds its gate,
 * interrupted if `signal` aborts before it ends, and answered as the abort if
 * it did, whatever the statement itself answered.
 */
async function interruptible<T>(
   connection: Internals,
   signal: AbortSignal,
   run: () => Promise<T>,
): Promise<T> {
   if (signal.aborted) throw statementCancelled(signal);
   let running = true;
   const record = currentCancelRecord();
   const onAbort = () => {
      if (running) interruptFor(connection, record);
   };
   signal.addEventListener("abort", onAbort, { once: true });
   try {
      const result = await run();
      // Rows an aborted statement finished anyway are not answered: the
      // caller asked for it to stop, and a timeout is a 504, not a late 200.
      if (signal.aborted) throw statementCancelled(signal);
      return result;
   } catch (error) {
      if (signal.aborted) throw abortedFailure(signal, error);
      throw error;
   } finally {
      running = false;
      signal.removeEventListener("abort", onAbort);
   }
}

/** Idempotent; installed once per process (connection.ts). */
export function installDuckDBStatementGate(): void {
   if (installed) return;
   installed = true;
   if (!dbDuckDBConnectionMembersMatch()) {
      logger.warn(
         "DuckDB statement gate is off (parallel statements on one connection can truncate a stream): @malloydata/db-duckdb's internals changed shape",
      );
      return;
   }
   const proto = DuckDBConnection.prototype as unknown as Internals;
   // DuckDBCommon's, replaced there so DuckDBConnection gains no own member
   // (duckdb_hard_close.ts audits both prototypes' member lists).
   const common = Object.getPrototypeOf(proto) as Internals;
   const runDuckDBQuery = proto.runDuckDBQuery;
   const setup = proto.setup;
   const runSQL = common.runSQL;

   // Shared by every caller of the connection, so no caller's signal reaches
   // the statements it runs.
   proto.setup = function (this: Internals) {
      return outsideStatementAbort(() => setup.call(this));
   };

   // `runSQL` takes the signal its caller (Malloy's runner, the raw SQL route)
   // passes, and its statements run under it.
   common.runSQL = function (this: Internals, sql: string, options?: unknown) {
      const signal = (options as { abortSignal?: AbortSignal } | undefined)
         ?.abortSignal;
      if (!signal || !(this instanceof DuckDBConnection)) {
         return runSQL.call(this, sql, options);
      }
      return withStatementAbort(signal, () => runSQL.call(this, sql, options));
   };

   proto.runDuckDBQuery = function (this: Internals, sql: string) {
      const signal = statementAbortSignal();
      const hold = holding.getStore();
      if (hold?.held && hold.connection === this) {
         // A stream's split-off statement runs inside a pull already counted,
         // and the stream's own signal interrupts it.
         if (hold.stream) return runDuckDBQuery.call(this, sql);
         const run = () => nativeCall(() => runDuckDBQuery.call(this, sql));
         return signal ? interruptible(this, signal, run) : run();
      }
      if (!signal) {
         return exclusive(this, () =>
            nativeCall(() => runDuckDBQuery.call(this, sql)),
         );
      }
      return (async () => {
         const release = await acquireUnlessAborted(this, signal);
         // Aborted while it waited: it never ran.
         if (!release) throw statementCancelled(signal);
         try {
            return await interruptible(this, signal, () =>
               nativeCall(() => runDuckDBQuery.call(this, sql)),
            );
         } finally {
            // Not awaited: the caller does not wait for the work after the
            // statement, which holds the session until it is done. That work
            // (the storage read log) is shared, so it runs outside the signal.
            void outsideStatementAbort(release);
         }
      })();
   };

   proto.runSQLStream = async function* (
      this: Internals,
      sql: string,
      options?: unknown,
   ): AsyncIterableIterator<unknown> {
      // Before the gate: the first statements run the connection's setup, which
      // would queue behind a stream that is waiting for it.
      await this.setup();
      const signal =
         (options as { abortSignal?: AbortSignal } | undefined)?.abortSignal ??
         statementAbortSignal();
      const release = await acquireUnlessAborted(this, signal);
      // A signal that fired while waiting: end without running the statement.
      if (!release) return;
      const hold = { connection: this, held: true, stream: true };
      // From the gate to the stream's end, its first chunk included: the
      // statement runs inside `stream()` and the fetches, not between rows.
      const record = currentCancelRecord();
      const onAbort = () => {
         if (hold.held) interruptFor(this, record);
      };
      signal?.addEventListener("abort", onAbort, { once: true });
      try {
         // The abort can win the same tick as the gate.
         if (signal?.aborted) return;
         const inner = runSQLStreamDraining.call(
            this,
            sql,
            options as StreamOptions | undefined,
         );
         try {
            for (;;) {
               const step = await holding.run(hold, () =>
                  nativeCall(() => inner.next()),
               );
               if (step.done) return;
               yield step.value;
            }
         } catch (error) {
            // An aborted stream ends quietly, as db-duckdb's does, whether the
            // interrupt failed its fetch or not; its caller reads the signal
            // (stream_helpers.ts answers the abort). A fatal error stays.
            const failure = signal?.aborted
               ? abortedFailure(signal, error)
               : error;
            if (failure instanceof QueryCancelledError) return;
            throw failure;
         } finally {
            await holding.run(hold, () => inner.return?.(undefined));
         }
      } finally {
         signal?.removeEventListener("abort", onAbort);
         hold.held = false;
         // Not awaited: the stream's caller does not wait for the work after
         // it, which holds the session until it is done; shared, so outside
         // any statement signal.
         void outsideStatementAbort(release);
      }
   };
   active = true;
}
