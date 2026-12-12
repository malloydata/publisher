// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * One statement at a time per DuckDB connection.
 *
 * `@malloydata/db-duckdb` runs every statement on one native connection, and
 * DuckDB closes a connection's open streaming result when another statement
 * starts on it. A stream that loses its result ends with no error and the rows
 * it had not yet read, so two parallel `runSQLStream` calls (the raw SQL
 * endpoints stream) answer 200 with zero rows, and a stream that overlaps a
 * `runSQL` is cut short. This gate holds each statement, and each stream from
 * its first row to its end, behind the one before it on the same connection.
 * DuckDB already ran them one after another; only the silent truncation goes.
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
 * cap, an abort, a stopped reader, a death) interrupts its handle and fetches
 * the result to its end before the gate is released, because node-api cannot
 * destroy a result and one left open keeps its instance's file open. The
 * interrupt also aborts an explicit transaction open on that connection.
 *
 * Stalls: a fetch of a stream's next rows that returns nothing for
 * `duckdb.streamStallTimeoutMs` interrupts its statement and fails the stream
 * with {@link DuckDBStreamStalledError}, a 503 to retry, once the fetch has
 * ended, so the gate is released with no native call left on the connection.
 * DuckDB 1.5.5 can spin forever in a streaming fetch (`BufferedData::
 * ReplenishBuffer` waiting on a result collector it never unblocks), holding
 * this gate. The interrupt ends that spin only in `SimpleBufferedData`, which
 * reads the flag on every pass and ends the stream; a stream DuckDB serves
 * through `BatchedBufferedData` (an order-preserving plan whose sources
 * support a batch index, on an instance of more than one thread) never reads
 * it, so a stall there still holds the gate until an upstream fix. At one
 * thread, the default on a one-CPU host, every stream is simple.
 *
 * Upstream fix: `@malloydata/db-duckdb` (malloydata/malloy) should serialize
 * statements per native connection, or hold the connection for a stream's life,
 * `runSQLStream` should throw on abort instead of returning quietly, and it
 * should release its result when it ends early (node-api has no result
 * destroy). Delete this module, and its install in connection.ts, once a
 * release does; the stream body here goes once a release frees the result.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { Mutex } from "async-mutex";
import { AsyncLocalStorage } from "node:async_hooks";
import { DuckDBStreamStalledError } from "../errors";
import { logger } from "../logger";
import { settings } from "../settings";
import {
   dbDuckDBConnectionMembersMatch,
   instanceIdOf,
   instanceOfHandle,
   isOnAbandonedDuckDBInstance,
} from "./duckdb_hard_close";
import { DUCKDB_FATAL_ERROR } from "./duckdb_fatal";
import { DUCKDB_STATEMENT_SEPARATOR } from "./single_select";
import { gateRequested, nativeCall } from "./statement_timing";

/** A native streaming result, as far as the stream body reads it. */
interface NativeResult {
   fetchChunk(): Promise<{ rowCount: number } | null | undefined>;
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
   setup(): Promise<void>;
   readQueryOptions(): { rowLimit?: number };
   sqlWithQueryMetadata(sql: string, queryMetadata?: unknown): string;
   runDuckDBQuery(sql: string): Promise<unknown>;
   runSQLStream(sql: string, options?: unknown): AsyncIterableIterator<unknown>;
}

/** Fetches a cut stream's drain makes before it leaves the result to the GC; a drain was measured at 3 to 38. */
const MAX_DRAIN_FETCHES = 1024;

/** Interrupt `handle` and read `result` to its end, which is what frees the native result; never throws. */
async function drainResult(
   handle: NativeHandle,
   result: NativeResult,
): Promise<void> {
   // Nothing on an abandoned instance is freed, and a native call on it is unmeasured.
   if (isOnAbandonedDuckDBInstance(handle)) return;
   try {
      handle.interrupt();
      for (let fetched = 0; fetched < MAX_DRAIN_FETCHES; fetched++) {
         // A sibling's death can abandon the instance mid-drain.
         if (isOnAbandonedDuckDBInstance(handle)) return;
         const chunk = await result.fetchChunk();
         if (!chunk || chunk.rowCount === 0) return;
      }
   } catch {
      // A failed interrupt skips the drain; a failed native fetch needs none, since DuckDB closes the result.
      return;
   }
   logger.warn("A cut DuckDB stream's result was not read to its end", {
      code: "duckdb_stream_drain_incomplete",
      instance: instanceIdOf(instanceOfHandle(handle)),
   });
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
      await fetching;
   } catch (error) {
      // A fatal error stays itself, so the hard close sees it and its crash
      // policy, not a retry, answers.
      if (error instanceof Error && DUCKDB_FATAL_ERROR.test(error.message)) {
         throw error;
      }
      throw new DuckDBStreamStalledError(stallMs, { cause: error });
   }
   // DuckDB ends an interrupted stream with an empty chunk, not an error; the
   // drain reads what is left of its result.
   throw new DuckDBStreamStalledError(stallMs);
}

/** db-duckdb's `runSQLStream`, whose early end drains its result. */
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
      // A failed native fetch (a fatal error among them) already closed its result; a JS-side throw leaves it to GC, and no drain runs on an instance whose death the hard close has not yet judged. A stall whose fetch returned is drained.
      ended = !(
         error instanceof DuckDBStreamStalledError && error.cause === undefined
      );
      throw error;
   } finally {
      if (!ended) await drainResult(handle, result);
   }
}

const gates = new WeakMap<object, Mutex>();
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
 * timed-out stream waiter fails at its timer instead of when the holder
 * finishes. A non-stream statement can't be cancelled while queued: db-duckdb's
 * `runSQL` ignores `abortSignal`, so it waits with no signal.
 * `async-mutex` cannot cancel one waiter, so an abandoned acquire stays queued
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
 * `fn` holding `connection`'s gate (`async-mutex`'s `runExclusive`), with the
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

function gateOf(connection: object): Mutex {
   let gate = gates.get(connection);
   if (!gate) {
      gate = new Mutex();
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
 * theirs may overlap (a memory squeeze, duckdb_memory_release.ts).
 */
export async function withStatementGatesIfFree<T>(
   connections: readonly object[],
   fn: () => Promise<T>,
): Promise<{ ran: true; value: T } | { ran: false }> {
   if (!active) return { ran: false };
   const mutexes = connections.map(gateOf);
   if (mutexes.some((mutex) => mutex.isLocked())) return { ran: false };
   const releases: (() => void)[] = [];
   try {
      for (const mutex of mutexes) releases.push(await mutex.acquire());
      return { ran: true, value: await fn() };
   } finally {
      for (const release of releases.reverse()) release();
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
   const runDuckDBQuery = proto.runDuckDBQuery;

   proto.runDuckDBQuery = function (this: Internals, sql: string) {
      const hold = holding.getStore();
      if (hold?.held && hold.connection === this) {
         // A stream's split-off statement runs inside a pull already counted.
         return hold.stream
            ? runDuckDBQuery.call(this, sql)
            : nativeCall(() => runDuckDBQuery.call(this, sql));
      }
      return exclusive(this, () =>
         nativeCall(() => runDuckDBQuery.call(this, sql)),
      );
   };

   proto.runSQLStream = async function* (
      this: Internals,
      sql: string,
      options?: unknown,
   ): AsyncIterableIterator<unknown> {
      // Before the gate: the first statements run the connection's setup, which
      // would queue behind a stream that is waiting for it.
      await this.setup();
      const signal = (options as { abortSignal?: AbortSignal } | undefined)
         ?.abortSignal;
      const release = await acquireUnlessAborted(this, signal);
      // A signal that fired while waiting: end without running the statement.
      if (!release) return;
      const hold = { connection: this, held: true, stream: true };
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
         } finally {
            await holding.run(hold, () => inner.return?.(undefined));
         }
      } finally {
         hold.held = false;
         // Not awaited: the stream's caller does not wait for the work after
         // it, which holds the session until it is done.
         void release();
      }
   };
   active = true;
}
