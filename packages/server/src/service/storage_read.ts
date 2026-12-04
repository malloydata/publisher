// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What one query cost a storage destination's DuckDB instance: the HTTP
 * requests and bytes it fetched, the Parquet row groups and files it read,
 * the bytes spilled while it ran, and how long it waited for a session. The
 * access record carries it as `storageRead` (docs/access-record.md).
 *
 * The numbers come from DuckDB's own log, not from counters around the query.
 * A destination's sessions share one instance, so an instance-wide counter
 * read before and after a query would also count every other query running
 * on it. The log tags each HTTP request and each row-group read with the
 * connection that made it, and the statement gate (statement_timing.ts)
 * records when the query held its session. Rows of that connection inside
 * that span are this query's alone, since the gate runs one statement at a
 * time per session.
 *
 * How it works:
 *
 * 1. When a destination's instance opens, {@link enableStorageReadLogging}
 *    turns on the log for three types before the instance is locked (a locked
 *    instance refuses it): `HTTP` (one row per request, with its response
 *    headers), `PhysicalOperator` (one row per Parquet row group read, with
 *    its file) and `FileSystem` (one row per file operation, temp-file writes
 *    included, at `trace`).
 * 2. As each statement of the query ends, its result goes back at once,
 *    and while the gate still holds its session
 *    ({@link StatementTiming.beforeRelease}) one statement on that session
 *    selects its rows inside the hold. The caller does not wait for it; the
 *    next statement on the session does. A read after the gate is released
 *    would instead queue behind that next statement.
 * 3. When the query is the destination's only read in flight, the log is
 *    emptied there too (`truncate_duckdb_logs`), so it holds only the rows of
 *    reads still to be measured.
 *
 * The HTTP rows carry each request's headers, credentials included; they are
 * read for counts only and never leave the instance.
 *
 * A field that is sometimes unmeasurable is null and named in `notMeasured`,
 * never reported as 0. Two numbers are left out entirely because DuckDB 1.5
 * never gives them, so the field would always be null:
 *
 * - file-cache hits: DuckDB neither logs nor counts a read its external file
 *   cache serves. Only misses reach the network, and those are counted.
 * - peak memory: only the profiler measures it per query, and a session's
 *   profiler setting cannot be changed once the instance is locked, which it
 *   is before any read session joins. It cannot be set globally, nor at open.
 *
 * Temp-file writes carry no connection, so `instanceSpillBytes` counts every
 * spill on the instance during the query's hold, and is named for it.
 */

import { logger } from "../logger";
import { settings } from "../settings";
import { duckDBInstanceOf, runAsInternalStatement } from "./duckdb_lockdown";
import {
   currentStatementTiming,
   type SessionHold,
   type StatementTiming,
   wallClockMs,
} from "./statement_timing";

/** The `storageRead` block of an access record. */
export interface StorageRead {
   /** HTTP requests the query's session made: every method, retries included. */
   httpRequests: number;
   /** Bytes of the 200 and 206 GET responses; null when a response gave no length. */
   bytesFetched: number | null;
   /**
    * The bytes the file cache did not hold, so fetched: `bytesFetched` while
    * the cache is on, null while it is off (nothing is a miss).
    */
   cacheBytesMissed: number | null;
   /** Parquet row groups the query read (DuckDB's `ReadRowGroup` events). */
   rowGroupsRead: number;
   /** Distinct Parquet files those row groups are in. */
   filesRead: number;
   /**
    * Bytes written to DuckDB's temp files by every query on the destination's
    * instance while this one held its session: not this query's alone.
    */
   instanceSpillBytes: number;
   /** Time the query waited for a session of the destination, in ms. */
   queueWaitMs: number;
   /**
    * Whether the query fetched any data over the network (a GET that
    * returned bytes): false when the cache, or a pruned scan, served it all.
    * Null when `bytesFetched` is.
    */
   coldRead: boolean | null;
   /** The fields above that are null because they could not be measured. */
   notMeasured: StorageReadField[];
}

/** The fields of a {@link StorageRead} that can be null. */
export type StorageReadField = "bytesFetched" | "cacheBytesMissed" | "coldRead";

/**
 * Why a query that ran on a destination has no `storageRead`:
 * `log_read_failed` (the statement that reads the log failed), `not_logged`
 * (the instance's log is off: turning it on failed, or the instance was
 * locked before it could be), or `no_session_hold` (the statement gate
 * recorded no session, so there is no span to read).
 */
export type StorageReadUnavailable =
   | "log_read_failed"
   | "not_logged"
   | "no_session_hold";

/** What a measured run carries: the block, or why there is none. */
export type StorageReadOutcome =
   | { storageRead: StorageRead }
   | { storageReadUnavailable: StorageReadUnavailable };

/** The log types turned on, and the level `FileSystem` needs. */
export const STORAGE_READ_LOG_TYPES = [
   "HTTP",
   "PhysicalOperator",
   "FileSystem",
];

/** Instances whose log {@link enableStorageReadLogging} turned on. */
const loggedInstances = new WeakSet<object>();

interface RunsSql {
   runSQL(sql: string): Promise<unknown>;
}

/**
 * db-duckdb's statement runner below `runSQL`. A hook statement uses it, not
 * `runSQL`: `runSQL` first awaits the connection's setup, and a statement of
 * that setup may be the very one whose hold is ending, so waiting on it would
 * never return.
 */
interface RunsDuckDBQuery {
   runDuckDBQuery(sql: string): Promise<unknown>;
}

/**
 * Run Publisher's own `sql` on `session` below `runSQL`, marked internal: the
 * locked instance refuses the logging functions to any other statement.
 */
function runOwn(session: RunsDuckDBQuery, sql: string): Promise<unknown> {
   return runAsInternalStatement(sql, () => session.runDuckDBQuery(sql));
}

/** Whether storage reads are measured (`duckdb.storageReadStats`). */
export function storageReadStatsEnabled(): boolean {
   return settings.get("duckdb.storageReadStats");
}

/**
 * Turn on the log a storage read is measured from, on `connection`'s instance.
 * Must run before the instance's configuration is locked. Returns whether it
 * did; a failure is logged and leaves the instance unmeasured, never unusable.
 */
export async function enableStorageReadLogging(
   connection: RunsSql,
   destination: string,
): Promise<boolean> {
   try {
      const types = STORAGE_READ_LOG_TYPES.map((t) => `'${t}'`).join(", ");
      await connection.runSQL(
         `CALL enable_logging([${types}], level => 'trace')`,
      );
      const instance = duckDBInstanceOf(connection);
      if (instance) loggedInstances.add(instance);
      return true;
   } catch (error) {
      logger.warn(
         "Could not turn on a storage destination's read log; its queries carry no storageRead",
         {
            connection: destination,
            error: error instanceof Error ? error.message : String(error),
         },
      );
      return false;
   }
}

/** Whether `connection` is a session of an instance whose read log is on. */
export function isStorageReadLogged(connection: object): boolean {
   const instance = duckDBInstanceOf(connection);
   return instance !== undefined && loggedInstances.has(instance);
}

// --- Measuring a run --------------------------------------------------------

/**
 * Reads in flight per destination, and the truncation running on it. Keyed by
 * environment and destination name: the destination's sessions, of every
 * generation, share one instance. Two instances under one key (a drain that
 * could not share) only delay a truncation.
 */
const destinations = new Map<
   string,
   { inFlight: number; truncation?: Promise<void> }
>();

/** Whether `key`'s log is being emptied right now; for tests. */
export function isStorageReadLogEmptyingForTesting(key: string): boolean {
   return destinations.get(key)?.truncation !== undefined;
}

/** What the holds of one run read, summed as each ends. */
interface Measured {
   httpRequests: number;
   gets: number;
   getsWithLength: number;
   bytesFetched: number;
   rowGroupsRead: number;
   files: Set<string>;
   instanceSpillBytes: number;
   fileCache: boolean;
   /** Holds of a logged session read, and holds whose read failed. */
   read: Set<SessionHold>;
   failed: boolean;
}

/** A read in flight on a destination. */
export interface StorageReadTicket {
   /**
    * Measure each hold of the calling run as it ends. Call inside the run's
    * body, where its statement timing is current.
    */
   watch(): void;
   /**
    * Settles once every log read of the run's holds so far is done. Each
    * runs after its statement resolved, so after the run itself may have.
    * Never rejects.
    */
   settled(): Promise<void>;
   /** The run's block, or why there is none, once {@link settled}. */
   outcome(timing: StatementTiming): StorageReadOutcome;
   /** End the read, once {@link settled}. */
   end(): void;
}

/**
 * Count a read in flight on `key`. A truncation in progress is waited out
 * first: it would delete the rows the read is about to write. A truncation
 * runs inside the hold of the read that started it, so the wait is that one
 * statement.
 *
 * Each hold of the run is read inside the gate, as it ends: a read after the
 * gate is released would queue behind whatever statement the session runs
 * next. When the run is the destination's only read in flight, the log is
 * emptied there too.
 */
export async function beginStorageRead(
   key: string,
): Promise<StorageReadTicket> {
   let entry = destinations.get(key);
   while (entry?.truncation) {
      await entry.truncation;
      entry = destinations.get(key);
   }
   if (!entry) {
      entry = { inFlight: 0 };
      destinations.set(key, entry);
   }
   const state = entry;
   // Counted in the same turn the wait ended in, so no truncation starts
   // between the two.
   state.inFlight++;
   const measured: Measured = {
      httpRequests: 0,
      gets: 0,
      getsWithLength: 0,
      bytesFetched: 0,
      rowGroupsRead: 0,
      files: new Set(),
      instanceSpillBytes: 0,
      fileCache: true,
      read: new Set(),
      failed: false,
   };
   const reads: Promise<void>[] = [];
   const readHold = async (
      hold: SessionHold,
      inHold: <T>(fn: () => Promise<T>) => Promise<T>,
   ): Promise<void> => {
      if (!isStorageReadLogged(hold.connection)) return;
      const session = hold.connection as RunsDuckDBQuery;
      try {
         const row = firstRow(
            await inHold(() =>
               runOwn(session, storageReadSql(hold.grantedAt, wallClockMs())),
            ),
         );
         if (!row) throw new Error("the log read returned no row");
         measured.httpRequests += count(row.http_requests);
         measured.gets += count(row.gets);
         measured.getsWithLength += count(row.gets_with_length);
         measured.bytesFetched += count(row.bytes_fetched);
         measured.rowGroupsRead += count(row.row_groups);
         for (const file of filesOf(row.files)) measured.files.add(file);
         measured.instanceSpillBytes += count(row.spill_bytes);
         measured.fileCache = isTrue(row.file_cache);
         measured.read.add(hold);
      } catch (error) {
         measured.failed = true;
         logger.debug("Could not read a storage destination's read log", {
            error: error instanceof Error ? error.message : String(error),
         });
         return;
      }
      // This run alone is in flight: every row in the log is read, so empty
      // it now, while the hold keeps the session from anything else.
      if (state.inFlight !== 1 || state.truncation) return;
      state.truncation = inHold(() =>
         runOwn(session, "CALL truncate_duckdb_logs()"),
      ).then(
         () => {},
         (error: unknown) => {
            logger.warn(
               "Could not empty a storage destination's read log; it is emptied at its next lone read",
               {
                  error: error instanceof Error ? error.message : String(error),
               },
            );
         },
      );
      await state.truncation;
      state.truncation = undefined;
   };
   // Registered synchronously, as the gate calls it, so `settled` sees a
   // read that has begun even when the run resolved in the same turn.
   const beforeRelease = (
      hold: SessionHold,
      inHold: <T>(fn: () => Promise<T>) => Promise<T>,
   ): Promise<void> => {
      const read = readHold(hold, inHold).catch(() => {});
      reads.push(read);
      return read;
   };
   let ended = false;
   return {
      async settled() {
         // A read may start while earlier ones run: a later statement of the
         // run is granted the session only after the one before is read.
         let seen = 0;
         while (seen < reads.length) {
            const upTo = reads.length;
            await Promise.all(reads.slice(seen, upTo));
            seen = upTo;
         }
      },
      watch() {
         const timing = currentStatementTiming();
         if (timing) timing.beforeRelease = beforeRelease;
      },
      outcome: (timing) => outcomeOf(timing, measured),
      end() {
         if (ended) return;
         ended = true;
         state.inFlight = Math.max(0, state.inFlight - 1);
         if (
            state.inFlight === 0 &&
            !state.truncation &&
            destinations.get(key) === state
         ) {
            destinations.delete(key);
         }
      },
   };
}

// --- Reading the log -------------------------------------------------------

const HTTP_GET_OK = "'type': GET,";
const HTTP_OK_STATUS = "'status': (OK_200|PartialContent_206)";

/** A SQL string literal. */
function lit(value: string): string {
   return `'${value.replace(/'/g, "''")}'`;
}

/**
 * `timestamp` in the half-open span [from, to), in epoch microseconds, the
 * precision DuckDB stamps its log with. Half-open and finer than a
 * millisecond, so back-to-back statements on one session, whose spans meet,
 * never both count a row.
 */
function withinSpan(from: number, to: number): string {
   const us = (ms: number) => Math.round(ms * 1000);
   return `(epoch_us("timestamp") >= ${us(from)} AND epoch_us("timestamp") < ${us(to)})`;
}

/**
 * The statement reading one session's rows in [from, to), and the
 * instance's temp-file writes in it. Run on that session, inside the hold,
 * so `current_connection_id()` names it.
 */
export function storageReadSql(from: number, to: number): string {
   const mine = `connection_id = current_connection_id() AND ${withinSpan(from, to)}`;
   const http = `type = 'HTTP' AND ${mine}`;
   const get = `${http} AND contains(message, ${lit(HTTP_GET_OK)}) AND regexp_matches(message, ${lit(HTTP_OK_STATUS)})`;
   const length = `try_cast(regexp_extract(message, ${lit("(?i)'response':.*content-length=(\\d+)")}, 1) AS BIGINT)`;
   const rowGroup = `type = 'PhysicalOperator' AND ${mine} AND contains(message, ${lit("'event': ReadRowGroup")})`;
   const file = `regexp_extract(message, ${lit("'info': \\{file=(.*), row_group_id=")}, 1)`;
   const spill =
      `type = 'FileSystem' AND ${withinSpan(from, to)} ` +
      `AND json_extract_string(message, '$.op') = 'WRITE' ` +
      `AND contains(json_extract_string(message, '$.path'), 'duckdb_temp_')`;
   return (
      "SELECT " +
      `(SELECT count(*) FROM duckdb_logs WHERE ${http}) AS http_requests, ` +
      `(SELECT count(*) FROM duckdb_logs WHERE ${get}) AS gets, ` +
      `(SELECT count(${length}) FROM duckdb_logs WHERE ${get}) AS gets_with_length, ` +
      `(SELECT coalesce(sum(${length}), 0) FROM duckdb_logs WHERE ${get}) AS bytes_fetched, ` +
      `(SELECT count(*) FROM duckdb_logs WHERE ${rowGroup}) AS row_groups, ` +
      `(SELECT to_json(coalesce(list(DISTINCT ${file}), [])) FROM duckdb_logs WHERE ${rowGroup}) AS files, ` +
      `(SELECT coalesce(sum(try_cast(json_extract_string(message, '$.bytes') AS BIGINT)), 0) FROM duckdb_logs WHERE ${spill}) AS spill_bytes, ` +
      "current_setting('enable_external_file_cache') AS file_cache"
   );
}

/** A count DuckDB returned as a number, bigint or numeric string. */
function count(value: unknown): number {
   const n = typeof value === "bigint" ? Number(value) : Number(value);
   return Number.isFinite(n) ? n : 0;
}

function isTrue(value: unknown): boolean {
   return value === true || value === "true" || value === 1 || value === "1";
}

/** The first row of a `runSQL` answer, whatever shape the driver gives it. */
function firstRow(result: unknown): Record<string, unknown> | undefined {
   const rows = (result as { rows?: unknown[] } | undefined)?.rows;
   const row = Array.isArray(rows) ? rows[0] : undefined;
   return row && typeof row === "object"
      ? (row as Record<string, unknown>)
      : undefined;
}

/** The distinct files a log read listed, as JSON. */
function filesOf(value: unknown): string[] {
   try {
      const parsed: unknown =
         typeof value === "string" ? JSON.parse(value) : value;
      return Array.isArray(parsed) ? parsed.map(String) : [];
   } catch {
      return [];
   }
}

/** The block for a run from what its holds read, or why there is none. */
function outcomeOf(
   timing: StatementTiming,
   measured: Measured,
): StorageReadOutcome {
   const held = timing.holds ?? [];
   if (held.length === 0) return { storageReadUnavailable: "no_session_hold" };
   const logged = held.filter((h) => isStorageReadLogged(h.connection));
   if (logged.length === 0) return { storageReadUnavailable: "not_logged" };
   if (measured.failed || logged.some((h) => !measured.read.has(h))) {
      return { storageReadUnavailable: "log_read_failed" };
   }
   const bytesFetched =
      measured.getsWithLength === measured.gets ? measured.bytesFetched : null;
   const notMeasured: StorageReadField[] = [];
   if (bytesFetched === null) notMeasured.push("bytesFetched", "coldRead");
   const cacheBytesMissed = measured.fileCache ? bytesFetched : null;
   if (cacheBytesMissed === null) notMeasured.push("cacheBytesMissed");
   return {
      storageRead: {
         httpRequests: measured.httpRequests,
         bytesFetched,
         cacheBytesMissed,
         rowGroupsRead: measured.rowGroupsRead,
         filesRead: measured.files.size,
         instanceSpillBytes: measured.instanceSpillBytes,
         queueWaitMs: Math.max(0, Math.round(timing.queuedMs)),
         coldRead: bytesFetched === null ? null : bytesFetched > 0,
         notMeasured,
      },
   };
}
