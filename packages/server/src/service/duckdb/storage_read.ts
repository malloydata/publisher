// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What one query read from a storage destination's DuckDB instance: the HTTP
 * requests and bytes it fetched, and the Parquet row groups and files it
 * read. An extract's statements run on its destination's sessions
 * (ExtractBoundConnection), and the access record of a query that read an
 * extract carries this as `storageRead` (docs/access-record.md).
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
 *    turns on the log for two types before the instance is locked (a locked
 *    instance refuses it): `HTTP` (one row per request, with its headers)
 *    and `PhysicalOperator` (one row per Parquet row group read, with its
 *    file, and rows for other operators' events, such as a hash join's,
 *    which are not counted). Not `FileSystem`: it logs every file read, the only number it
 *    adds is temp-file writes for the whole instance rather than the query,
 *    and with it on a cold scan ran about 40 ms slower over six runs.
 * 2. As each statement of the query ends, its result goes back at once,
 *    and while the gate still holds its session
 *    ({@link StatementTiming.beforeRelease}) one statement on that session
 *    selects its rows inside the hold. The caller does not wait for it; the
 *    next statement on the session does. A read after the gate is released
 *    would instead queue behind that next statement.
 * 3. When no other read in flight is on that instance, or could yet be, the
 *    log is emptied there too (`truncate_duckdb_logs`), so it holds only the
 *    rows of reads still to be measured. A destination whose reads always
 *    overlap would never get there, so once the log passes
 *    {@link STORAGE_READ_LOG_MAX_ROWS} it is emptied anyway, and a read it
 *    overlapped says `log_emptied` rather than counting short. Steps 2 and
 *    3 run after a statement that failed as well, so a destination whose
 *    reads keep failing still empties its log.
 *
 * Nothing waits for a truncation in progress before it runs: a read granted
 * a session while its instance's log was being emptied says `log_emptied`.
 * A read whose hold saw the wall clock step says `clock_stepped`: its span
 * no longer matches the log's timestamps.
 * The HTTP rows carry each request's headers, credentials included; they are
 * read for counts only and never leave the instance.
 *
 * `bytesFetched` is null, never 0, when a response gave no length. Two
 * numbers are left out entirely because DuckDB 1.5 never gives them:
 *
 * - file-cache hits: DuckDB neither logs nor counts a read its external file
 *   cache serves. Only misses reach the network, and those are counted.
 * - peak memory: only the profiler measures it per query, and a session's
 *   profiler setting cannot be changed once the instance is locked, which it
 *   is before any read session joins. It cannot be set globally, nor at open.
 *
 * Spill is left out as well: the `FileSystem` log that records temp-file
 * writes costs too much to keep on, and its writes carry no connection.
 */

import { logger } from "../../logger";
import { settings } from "../../settings";
import { duckDBInstanceOf, runAsInternalStatement } from "./duckdb_lockdown";
import {
   clockStepCount,
   currentStatementTiming,
   type SessionHold,
   type StatementTiming,
   wallClockMs,
} from "./statement_timing";
import { sqlString } from "../core/quoting";
import { assertTestSeam } from "../../test_seam";

/** The `storageRead` block of an access record. */
export interface StorageRead {
   /** HTTP requests the query's session made: every method, retries included. */
   httpRequests: number;
   /**
    * Bytes of the 200 and 206 GET responses. Null, never 0, when a response
    * gave no length; 0 means nothing was fetched (the file cache, or a pruned
    * scan, served it all).
    */
   bytesFetched: number | null;
   /** Parquet row groups the query read (DuckDB's `ReadRowGroup` events). */
   rowGroupsRead: number;
   /** Distinct Parquet files those row groups are in. */
   filesRead: number;
}

/**
 * Why a query that ran on a destination has no `storageRead`:
 * `log_read_failed` (the statement that reads the log failed), `not_logged`
 * (the instance's log is off: turning it on failed, or the instance was
 * locked before it could be), or `no_session_hold` (the statement gate
 * recorded no session, so there is no span to read), or `log_emptied` (the
 * log was emptied while the query held a session, past the row cap or after
 * another read failed to read it, so some of its rows may be gone), or
 * `clock_stepped` (the wall clock stepped while the query held a session, so
 * the span its rows are read by is wrong), or `timed_out` (the read had not
 * settled when the access record could wait no longer).
 */
export type StorageReadUnavailable =
   | "log_read_failed"
   | "not_logged"
   | "no_session_hold"
   | "log_emptied"
   | "clock_stepped"
   | "timed_out";

/** What a measured run carries: the block, or why there is none. */
export type StorageReadOutcome =
   | { storageRead: StorageRead }
   | { storageReadUnavailable: StorageReadUnavailable };

/** The log types turned on. */
export const STORAGE_READ_LOG_TYPES = ["HTTP", "PhysicalOperator"];

/**
 * Rows the log may hold before a read empties it even under other reads in
 * flight on its instance. It is checked only after a statement finishes, so
 * it bounds what piles up across statements, not what one statement writes.
 * A row is about 1 KB (an HTTP row carries its headers), so the log stays
 * near 20 MB plus whatever the statements running at that moment write. A
 * cold scan of a 366-row-group table writes about 1,100 rows for its
 * requests and row groups, plus its other operators' events; a scan that
 * considers 50,000 row groups writes 50,000 before anything checks.
 */
export const STORAGE_READ_LOG_MAX_ROWS = 20_000;

let logMaxRows = STORAGE_READ_LOG_MAX_ROWS;

/** Lower the row cap; for tests. Pass nothing to restore it. */
export function setStorageReadLogMaxRowsForTesting(rows?: number): void {
   assertTestSeam("setStorageReadLogMaxRowsForTesting");
   logMaxRows = rows ?? STORAGE_READ_LOG_MAX_ROWS;
}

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

/** A read in flight: the timing of its run, once {@link StorageReadTicket.watch} saw it. */
interface InFlight {
   timing?: StatementTiming;
}

/**
 * Every read in flight, on any destination. Keyed by nothing a caller names:
 * a read's instance is the one its statements were granted sessions of, and
 * one instance can be reached under several names (an environment's, a value
 * search's that carries none), so a count per name could empty a log under
 * a read another name counted.
 */
const inFlight = new Set<InFlight>();

/** Truncations running, by the instance they empty. */
const truncations = new Map<object, Promise<void>>();

/**
 * Each instance's latest truncation, by wall clock; `end` is unset while it
 * runs. An instance's truncations never overlap, so a hold is cut by one
 * only if it is cut by the latest.
 */
const lastEmptied = new WeakMap<object, { start: number; end?: number }>();

/**
 * Whether `read` has been granted a session of `instance`. A read with no
 * session there yet does not hold back emptying its log: if it is granted
 * one while the log is being emptied, {@link cutByTruncation} says so.
 */
function holdsSessionOf(read: InFlight, instance: object): boolean {
   return (read.timing?.holds ?? []).some(
      (hold) => duckDBInstanceOf(hold.connection) === instance,
   );
}

/**
 * Whether the instance's latest truncation may have taken rows of a hold
 * granted at `grantedAt`, judged at `now`. One still running cut it,
 * whatever the clock says. One that has finished cut it if it ran at any
 * point between the grant and now.
 */
export function cutByTruncation(
   last: { start: number; end?: number },
   grantedAt: number,
   now: number,
): boolean {
   if (last.end === undefined) return true;
   return last.start < now && last.end > grantedAt;
}

/** Who waits for the next log emptying to begin; for tests. */
const emptyingWaiters: Array<() => void> = [];

/**
 * Resolves as the next log emptying begins, while it is still running; for
 * tests. Resolved in the same turn the emptying is registered, so a test
 * that awaits it runs before the truncation can finish, however fast the
 * truncation is.
 */
export function nextStorageReadLogEmptyingForTesting(): Promise<void> {
   assertTestSeam("nextStorageReadLogEmptyingForTesting");
   return new Promise((resolve) => emptyingWaiters.push(resolve));
}

/** What the holds of one run read, summed as each ends. */
interface Measured {
   httpRequests: number;
   gets: number;
   getsWithLength: number;
   bytesFetched: number;
   rowGroupsRead: number;
   files: Set<string>;
   /** Holds of a logged session read, and holds whose read failed. */
   read: Set<SessionHold>;
   failed: boolean;
   /** A truncation ran while one of the holds was held. */
   emptied: boolean;
   /** The wall clock stepped while one of the holds was held. */
   clockStepped: boolean;
   /**
    * Holds that ended before their instance's log was on: the run's own
    * lookup may open the instance and turn its log on, in a hold of its own.
    * They wrote no rows to read.
    */
   unlogged: Set<SessionHold>;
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
 * Count a read in flight. Nothing waits for a truncation in progress: a read
 * granted a session while its instance's log was being emptied reports
 * `log_emptied` rather than a short count.
 *
 * Each hold of the run is read as it ends, after its result went back and
 * before the gate hands its session on. When no other read in flight holds
 * a session of that instance, the log is emptied there too.
 */
export function beginStorageRead(): StorageReadTicket {
   // Holds back emptying a log only once it holds a session of that log's
   // instance. Until then it may be on any destination, or none.
   const me: InFlight = {};
   inFlight.add(me);
   const measured: Measured = {
      httpRequests: 0,
      gets: 0,
      getsWithLength: 0,
      bytesFetched: 0,
      rowGroupsRead: 0,
      files: new Set(),
      read: new Set(),
      failed: false,
      emptied: false,
      clockStepped: false,
      unlogged: new Set(),
   };
   const reads: Promise<void>[] = [];
   const readHold = async (
      hold: SessionHold,
      inHold: <T>(fn: () => Promise<T>) => Promise<T>,
   ): Promise<void> => {
      if (!isStorageReadLogged(hold.connection)) {
         measured.unlogged.add(hold);
         return;
      }
      const session = hold.connection as RunsDuckDBQuery;
      const instance = duckDBInstanceOf(session);
      let logRows = 0;
      try {
         const to = wallClockMs();
         // A step, backward or forward, moves the span off the rows the hold
         // wrote: count nothing rather than a wrong number.
         if (
            to <= hold.grantedAt ||
            clockStepCount() !== hold.clockStepsAtGrant
         ) {
            measured.clockStepped = true;
         }
         const row = firstRow(
            await inHold(() =>
               runOwn(session, storageReadSql(hold.grantedAt, to)),
            ),
         );
         if (!row) throw new Error("the log read returned no row");
         measured.httpRequests += countOf(row.http_requests);
         measured.gets += countOf(row.gets);
         measured.getsWithLength += countOf(row.gets_with_length);
         measured.bytesFetched += countOf(row.bytes_fetched);
         measured.rowGroupsRead += countOf(row.row_groups);
         for (const file of filesOf(row.files)) measured.files.add(file);
         measured.read.add(hold);
         logRows = countOf(row.log_rows);
         const last = instance ? lastEmptied.get(instance) : undefined;
         if (last && cutByTruncation(last, hold.grantedAt, wallClockMs())) {
            measured.emptied = true;
         }
      } catch (error) {
         measured.failed = true;
         logger.debug("Could not read a storage destination's read log", {
            error: error instanceof Error ? error.message : String(error),
         });
         // The log's size is unknown, so treat it as past the cap: a read
         // that keeps failing must not leave the log to grow without end.
         logRows = Infinity;
      }
      // No other read is on this instance, or could yet be: every row in its
      // log is read, so empty it now, while the hold keeps the session from
      // anything else. Past the row cap, empty it anyway: the reads it cuts
      // say so (`log_emptied`) rather than growing the log without end.
      if (!instance || truncations.has(instance)) return;
      if (logRows < logMaxRows) {
         for (const other of inFlight) {
            if (other !== me && holdsSessionOf(other, instance)) return;
         }
      }
      const emptying: { start: number; end?: number } = {
         start: wallClockMs(),
      };
      lastEmptied.set(instance, emptying);
      const truncation = inHold(() =>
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
      truncations.set(instance, truncation);
      for (const resolve of emptyingWaiters.splice(0)) resolve();
      await truncation;
      emptying.end = wallClockMs();
      truncations.delete(instance);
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
         if (!timing) return;
         timing.beforeRelease = beforeRelease;
         me.timing = timing;
      },
      outcome: (timing) => outcomeOf(timing, measured),
      end() {
         if (ended) return;
         ended = true;
         inFlight.delete(me);
      },
   };
}

// --- Reading the log -------------------------------------------------------

const HTTP_GET_OK = "'type': GET,";
const HTTP_OK_STATUS = "'status': (OK_200|PartialContent_206)";

/** A DuckDB string literal. */
function lit(value: string): string {
   return sqlString(value, "duckdb");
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
 * The statement reading one session's rows in [from, to). Run on that
 * session, inside the hold,
 * so `current_connection_id()` names it.
 */
export function storageReadSql(from: number, to: number): string {
   const http = "type = 'HTTP'";
   const get = `${http} AND contains(message, ${lit(HTTP_GET_OK)}) AND regexp_matches(message, ${lit(HTTP_OK_STATUS)})`;
   const length = `try_cast(regexp_extract(message, ${lit("(?i)'response':.*content-length=(\\d+)")}, 1) AS BIGINT)`;
   const rowGroup = `type = 'PhysicalOperator' AND contains(message, ${lit("'event': ReadRowGroup")})`;
   const file = `regexp_extract(message, ${lit("'info': \\{file=(.*), row_group_id=")}, 1)`;
   // One pass over this session's rows in the span, and a count of the
   // whole log for the row cap.
   return (
      "SELECT " +
      `count(*) FILTER (WHERE ${http}) AS http_requests, ` +
      `count(*) FILTER (WHERE ${get}) AS gets, ` +
      `count(${length}) FILTER (WHERE ${get}) AS gets_with_length, ` +
      `coalesce(sum(${length}) FILTER (WHERE ${get}), 0) AS bytes_fetched, ` +
      `count(*) FILTER (WHERE ${rowGroup}) AS row_groups, ` +
      `to_json(coalesce(list(DISTINCT ${file}) FILTER (WHERE ${rowGroup}), [])) AS files, ` +
      "(SELECT count(*) FROM duckdb_logs) AS log_rows " +
      `FROM duckdb_logs WHERE connection_id = current_connection_id() AND ${withinSpan(from, to)}`
   );
}

/** A count DuckDB returned as a number, bigint or numeric string; 0 when it is none. */
export function countOf(value: unknown): number {
   const n = typeof value === "bigint" ? Number(value) : Number(value);
   return Number.isFinite(n) ? n : 0;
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
   const logged = held.filter(
      (h) => !measured.unlogged.has(h) && isStorageReadLogged(h.connection),
   );
   if (logged.length === 0) return { storageReadUnavailable: "not_logged" };
   if (measured.failed || logged.some((h) => !measured.read.has(h))) {
      return { storageReadUnavailable: "log_read_failed" };
   }
   if (measured.clockStepped)
      return { storageReadUnavailable: "clock_stepped" };
   if (measured.emptied) return { storageReadUnavailable: "log_emptied" };
   return {
      storageRead: {
         httpRequests: measured.httpRequests,
         bytesFetched:
            measured.getsWithLength === measured.gets
               ? measured.bytesFetched
               : null,
         rowGroupsRead: measured.rowGroupsRead,
         filesRead: measured.files.size,
      },
   };
}
