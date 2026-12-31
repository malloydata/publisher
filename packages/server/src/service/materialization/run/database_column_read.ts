// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The bind's read of each bound database table's columns, as its warehouse
 * holds them now ({@link observedDatabaseColumns}), so a column altered
 * outside a build is read with the type the table holds
 * (`serve/bind.ts`, `applyObservedColumns`).
 *
 * The catalog queries are the build's native-type capture's, batched: one
 * per schema or dataset, one for every Postgres table, DuckDB's in-process
 * `DESCRIBE` per table (`warehouse_sql.ts`, `nativeTypeCatalogBatches`). They
 * run with bounded concurrency, each under a timeout, never per query. A
 * table whose read fails, times out, finds nothing, finds its name in more
 * than one schema, whose name does not parse, or whose connection is
 * unknown, is `unread`: the bind leaves it out and its sources answer live
 * (fail safe). Never throws.
 *
 * A table in a DuckLake catalog (a `ducklake` connection's, or one a DuckDB
 * connection attached) whose catalog names a 128-bit integer column is read
 * as holding a DOUBLE, which its Parquet files do
 * (`ducklakeStoresAsDouble`), so the bind never reads it as exact.
 */

import { runBounded } from "../domain/bounded_pool";
import { runAsInternalStatement } from "../../duckdb/duckdb_lockdown";
import type { Connection } from "@malloydata/malloy";
import { isTransientDatabaseError } from "../../../transient_database_errors";
import { BadRequestError, sessionBrokerRefusal } from "../../../errors";
import { causeChain } from "../../../driver_errors";
import { isAccessDenied } from "../../../relation_errors";
import { packageLoadDeadlineEpochMs } from "../../sessions/package_load_deadline";
import { errMessage } from "../../../utils";
import { TablePath } from "../../core/quoting";
import { connectionTypeOf } from "../../connections/connection_type";
import {
   ducklakeStoresAsDouble,
   spelledNativeType,
} from "../stored_column_types";
import type { FreshnessManifest, ObservedColumns } from "../domain/types";
import { dialectReadsCollations, spelledType } from "../domain/column_contract";
import { diffColumns } from "../domain/column_diff";
import { NATIVE_SCHEMA_ROW_LIMIT } from "./database_native_types";
import { redactConnectionSecrets } from "./connection_redaction";
import {
   inMetadataLane,
   WAIT_DEADLINE_GRACE_MS,
   withSessionWaitDeadline,
   withStatementDeadline,
} from "../../sessions/scope";
import { type TableCollations } from "../domain/collation";
import {
   type CatalogBatch,
   type CatalogTable,
   collationCatalogBatches,
   nativeTypeCatalogBatches,
} from "./warehouse_sql";

/**
 * How long one catalog query may take before its tables are read as unread
 * and answer live: the manifest fetch's bound (`environment.ts`), since both
 * run before a package serves.
 */
const BIND_READ_TIMEOUT_MS = 15_000;

/** Catalog queries in flight at once, across a bind's connections. */
const BIND_READ_CONCURRENCY = 4;

type ReadConnection = Pick<Connection, "runSQL" | "dialectName">;

/**
 * Each entry's columns as its warehouse holds them now, by sourceEntityId,
 * or why they could not be read. Every entry gets an answer.
 */
export async function observedDatabaseColumns(args: {
   entries: FreshnessManifest;
   /** The connection each entry's table lives on, by sourceEntityId. */
   connectionNameOf: (sourceEntityId: string) => string | undefined;
   connection: (connectionName: string) => Promise<ReadConnection>;
   /** See {@link readTableColumns}'s. */
   connectionConfig?: (connectionName: string) => object | undefined;
   /** Overrides {@link BIND_READ_TIMEOUT_MS} (a test's). */
   timeoutMs?: number;
}): Promise<Map<string, ObservedColumns>> {
   const tables = Object.entries(args.entries).map(([id, entry]) => ({
      key: id,
      connectionName: args.connectionNameOf(id),
      tableName: entry.tableName,
   }));
   const timeout =
      args.timeoutMs !== undefined ? { timeoutMs: args.timeoutMs } : {};
   // One after the other: one connection runs one statement at a time.
   const columns = await readTableColumns({
      tables,
      connection: args.connection,
      ...(args.connectionConfig
         ? { connectionConfig: args.connectionConfig }
         : {}),
      ...timeout,
   });
   const refused = new Set<string>();
   const transient = new Set<string>();
   const collations = await readTableCollations({
      tables,
      connection: args.connection,
      ...timeout,
      brokerRefused: refused,
      transient,
   });
   return withCollations(tables, columns, collations, refused, transient);
}

/**
 * Each read table with its collations, as a build's contract records them.
 * On an engine whose collations are read, a table whose collations did not
 * read is unread (`catalog_query_failed`): it stays on the unread path,
 * answered live and read again, and is never judged incompatible.
 */
export function withCollations(
   tables: readonly { key: string }[],
   columns: Map<string, ObservedColumns>,
   collations: Map<string, TableCollations>,
   /** The keys whose collation read the session broker turned away. */
   brokerRefused: ReadonlySet<string> = new Set(),
   /** The keys whose collation read timed out, was never sent, or failed transiently. */
   transient: ReadonlySet<string> = new Set(),
): Map<string, ObservedColumns> {
   const out = new Map<string, ObservedColumns>();
   for (const t of tables) {
      const read = columns.get(t.key);
      if (!read || "unread" in read) {
         if (read) out.set(t.key, read);
         continue;
      }
      const own = collations.get(t.key);
      if (own) {
         out.set(t.key, { ...read, collations: own });
      } else if (dialectReadsCollations(read.dialect) === true) {
         out.set(t.key, {
            unread: "catalog_query_failed",
            detail: "its column collations did not read",
            ...(brokerRefused.has(t.key)
               ? { transient: true as const, brokerRefused: true as const }
               : transient.has(t.key)
                 ? { transient: true as const }
                 : {}),
         });
      } else {
         out.set(t.key, read);
      }
   }
   return out;
}

/**
 * One table's columns, or why they did not read, and its collations, as the
 * bind reads them over `connection`, the engine that holds it: the read a
 * build's column contract captures from (`column_contract_capture.ts`) and
 * the connection resource's column metadata answers from
 * (`table_metadata_read.ts`), so the two cannot disagree. `collations` is
 * absent when they did not read, or the engine's are not read. Never throws.
 */
export async function readOneTable(
   connection: ReadConnection,
   tableName: string,
   /** See {@link readTableColumns}'s `asDescribed`. */
   asDescribed = false,
): Promise<{
   columns: ObservedColumns;
   collations: TableCollations | undefined;
}> {
   const one = [{ key: "t", connectionName: "c", tableName }];
   const open = async () => connection;
   // One after the other: one connection runs one statement at a time.
   const columns = await readTableColumns({
      tables: one,
      connection: open,
      ...(asDescribed ? { asDescribed } : {}),
   });
   const collations = await readTableCollations({
      tables: one,
      connection: open,
   });
   return {
      columns: columns.get("t") ?? { unread: "not_read" },
      collations: collations.get("t"),
   };
}

/**
 * Each table's columns as its warehouse's catalog holds them now, by the
 * caller's key, or why they could not be read: the read
 * {@link observedDatabaseColumns} makes, for any tables (the bind's bound
 * tables, a load's upstream tables). Every key gets an answer; never throws.
 */
export async function readTableColumns(args: {
   tables: readonly {
      key: string;
      /** Undefined: the table's connection is not known. */
      connectionName: string | undefined;
      /** Its path, unquoted and dot-separated. */
      tableName: string;
   }[];
   connection: (connectionName: string) => Promise<ReadConnection>;
   /**
    * The configuration of connection `connectionName`, when known: a
    * connection that does not open is redacted against it.
    */
   connectionConfig?: (connectionName: string) => object | undefined;
   /**
    * The names are a model's (`connection.table('...')`), which the
    * warehouse resolves as SQL: each unquoted part is folded as the dialect
    * folds it ({@link TablePath.foldedParts}; Postgres lower-cases, Snowflake
    * upper-cases). Otherwise the names are ones Publisher wrote, each part
    * created quoted, so read with its case kept.
    */
   foldUnquoted?: boolean;
   /**
    * Read only the columns that the login may query. Postgres lists the others
    * too, and a table of them alone is then not found.
    */
   onlyReadable?: boolean;
   /**
    * Read each type as the catalog names it, never rewriting a DuckLake
    * 128-bit integer as the DOUBLE its files hold: the read a `storage=`
    * table's contract recorded from its build's `DESCRIBE`.
    */
   asDescribed?: boolean;
   /**
    * Catalog reads in flight at once; a `storage=` destination's one DuckDB
    * connection reads one at a time.
    */
   concurrency?: number;
   /** Overrides {@link BIND_READ_TIMEOUT_MS} (a test's). */
   timeoutMs?: number;
   /**
    * When the whole read must end (epoch ms): a statement gets at most the
    * time left, and one not started by then is not sent, its tables unread
    * (`timed_out`). Absent: each statement has only its own bound.
    */
   deadline?: number;
}): Promise<Map<string, ObservedColumns>> {
   const pathParts = args.foldUnquoted
      ? TablePath.foldedParts
      : TablePath.parts;
   const out = new Map<string, ObservedColumns>();
   const byConnection = new Map<string, string[]>();
   const tableNameOf = new Map(args.tables.map((t) => [t.key, t.tableName]));
   for (const { key: id, connectionName: name } of args.tables) {
      if (!name) {
         out.set(id, {
            unread: "connection_failed",
            detail: "the table's connection is not known",
         });
         continue;
      }
      byConnection.set(name, [...(byConnection.get(name) ?? []), id]);
   }
   const tasks: (() => Promise<void>)[] = [];
   // Set once the session broker turned a batch of this read away: a batch
   // the read's deadline then left unsent waited on those retries, not on
   // its tables.
   const turnedAway = { seen: false };
   for (const [name, ids] of byConnection) {
      let connection: ReadConnection;
      try {
         connection = await args.connection(name);
      } catch (err) {
         // No connection opened: redacted against its configuration.
         const detail = redactConnectionSecrets(
            errMessage(err),
            args.connectionConfig?.(name),
         );
         const transient = isTransientDatabaseError(err)
            ? { transient: true as const }
            : {};
         for (const id of ids) {
            out.set(id, {
               unread: "connection_failed",
               detail,
               ...transient,
               // This server had no session free: it says nothing of the database.
               ...(sessionBrokerRefusal(err) && {
                  transient: true as const,
                  brokerRefused: true as const,
               }),
            });
         }
         continue;
      }
      const dialect = connection.dialectName;
      const tables: CatalogTable[] = [];
      for (const id of ids) {
         const parts = pathParts(tableNameOf.get(id)!, dialect);
         if (parts) tables.push({ key: id, parts });
         else out.set(id, { unread: "unparseable" });
      }
      const batches = nativeTypeCatalogBatches(
         tables,
         dialect,
         args.onlyReadable,
      );
      const batched = new Set(batches.flatMap((b) => b.keys));
      for (const t of tables) {
         if (!batched.has(t.key)) {
            out.set(t.key, {
               unread: "unparseable",
               detail: "the table's name gives no catalog to read",
            });
         }
      }
      // DuckLake writes a 128-bit integer to Parquet as a DOUBLE: decided
      // per table, from the catalog it is in.
      const ducklake = args.asDescribed
         ? new Set<string>()
         : await ducklakeTablesOf(connection, batches);
      for (const batch of batches) {
         tasks.push(() => {
            const timeoutMs = timeLeft(
               args.timeoutMs ?? BIND_READ_TIMEOUT_MS,
               args.deadline,
            );
            if (timeoutMs === undefined) {
               // Never sent: nothing about these tables was learnt, so a
               // refresh keeps what it has, as for a read that ran out of
               // time waiting for a session.
               // A batch left unsent behind the broker's refusals of the
               // others is incomplete as they are, never a verdict.
               for (const key of batch.keys) {
                  out.set(key, {
                     unread: "timed_out",
                     detail: OUT_OF_TIME,
                     transient: true,
                     ...(turnedAway.seen
                        ? { brokerRefused: true as const }
                        : {}),
                  });
               }
               return Promise.resolve();
            }
            return readBatchUntilAdmitted(
               connection,
               dialect,
               ducklake,
               batch,
               args.timeoutMs ?? BIND_READ_TIMEOUT_MS,
               timeoutMs,
               args.deadline,
               out,
               turnedAway,
            );
         });
      }
   }
   await runBounded(tasks, args.concurrency ?? BIND_READ_CONCURRENCY);
   return out;
}

/**
 * Each table's column collations as its engine's catalog holds them now, by
 * the caller's key (`collationCatalogBatches`): the read a build's column
 * contract records and a bind checks it with. A table whose read failed,
 * timed out, found nothing, or whose engine's collations are not read is
 * absent: its string columns' collations are unknown. Never throws.
 */
export async function readTableCollations(args: {
   tables: readonly {
      key: string;
      connectionName: string | undefined;
      /** Its path, unquoted and dot-separated, as Publisher wrote it. */
      tableName: string;
   }[];
   connection: (connectionName: string) => Promise<ReadConnection>;
   /** See {@link readTableColumns}'s. */
   concurrency?: number;
   /** Overrides {@link BIND_READ_TIMEOUT_MS} (a test's). */
   timeoutMs?: number;
   /** See {@link readTableColumns}'s; a read not sent leaves its collations unknown. */
   deadline?: number;
   /**
    * Filled with the keys whose collation read this server's session broker
    * turned away until its retries ran out ({@link isBrokerRefusedRead}).
    */
   brokerRefused?: Set<string>;
   /**
    * Filled with the keys whose collation read timed out, was never sent
    * for want of time, or failed on a transient database error: reading
    * again may succeed, so the bind's retries keep reading them.
    */
   transient?: Set<string>;
}): Promise<Map<string, TableCollations>> {
   const out = new Map<string, TableCollations>();
   const byConnection = new Map<string, typeof args.tables>();
   for (const t of args.tables) {
      if (!t.connectionName) continue;
      byConnection.set(t.connectionName, [
         ...(byConnection.get(t.connectionName) ?? []),
         t,
      ]);
   }
   const tasks: (() => Promise<void>)[] = [];
   for (const [name, tables] of byConnection) {
      let connection: ReadConnection;
      try {
         connection = await args.connection(name);
      } catch {
         continue;
      }
      const dialect = connection.dialectName;
      const parts: CatalogTable[] = [];
      for (const t of tables) {
         const p = TablePath.parts(t.tableName, dialect);
         if (p) parts.push({ key: t.key, parts: p });
      }
      for (const batch of collationCatalogBatches(parts, dialect)) {
         tasks.push(async () => {
            const timeoutMs = timeLeft(
               args.timeoutMs ?? BIND_READ_TIMEOUT_MS,
               args.deadline,
            );
            if (timeoutMs === undefined) {
               for (const t of batch.keys) args.transient?.add(t);
               return;
            }
            const boundMs = args.timeoutMs ?? BIND_READ_TIMEOUT_MS;
            const until = brokerRetryUntil(boundMs, args.deadline);
            for (let bound = timeoutMs; ; ) {
               try {
                  const result = await withTimeout(
                     () =>
                        runAsInternalStatement(batch.sql, () =>
                           connection.runSQL(batch.sql, {
                              rowLimit: NATIVE_SCHEMA_ROW_LIMIT,
                           }),
                        ),
                     bound,
                  );
                  for (const [key, read] of batch.collationsOf(
                     result.rows as Record<string, unknown>[],
                  )) {
                     out.set(key, read);
                  }
                  // Admitted: no key of it is the broker's any more, a
                  // table the result does not hold included.
                  for (const t of batch.keys) args.brokerRefused?.delete(t);
                  return;
               } catch (err) {
                  // Unread: the collations stay unknown. One the session
                  // broker turned away is sent again within the request,
                  // and said so if it never ran.
                  if (!isBrokerRefusedRead(err)) {
                     // A failure of its own after a refusal: no longer one
                     // the broker alone turned away.
                     for (const t of batch.keys) args.brokerRefused?.delete(t);
                     if (
                        err instanceof CatalogReadTimeout ||
                        isStatementTimeout(err) ||
                        isTransientDatabaseError(err)
                     ) {
                        for (const t of batch.keys) args.transient?.add(t);
                     }
                     return;
                  }
                  for (const t of batch.keys) args.brokerRefused?.add(t);
                  const left = until - Date.now() - BROKER_RETRY_DELAY_MS;
                  if (left <= 0) return;
                  await new Promise((resolve) =>
                     setTimeout(resolve, BROKER_RETRY_DELAY_MS),
                  );
                  bound = Math.min(boundMs, left);
               }
            }
         });
      }
   }
   await runBounded(tasks, args.concurrency ?? BIND_READ_CONCURRENCY);
   return out;
}

/**
 * Each stored upstream's database table, of `tables` (by the caller's key),
 * that no longer holds the columns its build recorded, with why: read now
 * on `connection`, the one a build reads it through. A table is unmoved
 * when it holds every column with the native type its build captured
 * (`nativeSchema`). A chained
 * build reads the table in place of its source only then: a column retyped,
 * gone, or held as a DOUBLE in DuckLake since the build would feed the
 * downstream other values than live computes, under an address that says
 * otherwise. A table whose build captured no native types, or whose read
 * failed, cannot be told unmoved, so it counts as moved (fail safe: the
 * downstream is refused).
 *
 * Native types compare exactly, case and spacing aside: the read is the
 * capture's own catalog query, so an unaltered table reads as captured. A
 * stricter rule than the bind's (which reads a widened column as it is),
 * since a build can always recompute instead.
 */
export async function movedSinceBuild(
   tables: ReadonlyMap<string, MovedTable>,
   connection: ReadConnection,
): Promise<Map<string, UpstreamMove>> {
   const moved = new Map<string, UpstreamMove>();
   const toRead = new Map<string, MovedTable>();
   for (const [key, entry] of tables) {
      const unrecorded = unrecordedTypes(entry);
      if (unrecorded !== undefined) moved.set(key, unrecorded);
      else toRead.set(key, entry);
   }
   if (toRead.size === 0) return moved;
   const read = await readTableColumns({
      tables: [...toRead].map(([key, entry]) => ({
         key,
         connectionName: "build",
         tableName: entry.physicalTableName,
      })),
      connection: async () => connection,
   });
   for (const [key, entry] of toRead) {
      const move = movedColumns(entry, read.get(key) ?? { unread: "not_read" });
      if (move !== undefined) moved.set(key, move);
   }
   return moved;
}

/**
 * Why a stored upstream's table cannot be read in place of its source, by
 * class, and in words, for the build's refusal and the log: a column
 * `moved`; the table `unreadable`, as one that is gone is; its columns
 * `unanswered` by a read that a later one may answer; or `types_unrecorded`
 * by its build.
 */
export interface UpstreamMove {
   kind: "moved" | "unreadable" | "unanswered" | "types_unrecorded";
   reason: string;
}

/** A build that recorded no native type for some column: nothing to compare. */
function unrecordedTypes(built: {
   nativeSchema?: readonly { name?: string; type?: string }[];
}): UpstreamMove | undefined {
   if (
      !built.nativeSchema?.length ||
      built.nativeSchema.some(
         (c) => c.name === undefined || c.type === undefined,
      )
   ) {
      return {
         kind: "types_unrecorded",
         reason: "its build recorded no column types to check it against",
      };
   }
   return undefined;
}

/** {@link movedSinceBuild} for one table with recorded types, as `read` found it. */
function movedColumns(
   built: MovedTable,
   read: ObservedColumns,
): UpstreamMove | undefined {
   if ("unread" in read) {
      if (read.transient || read.unread === "timed_out") {
         return {
            kind: "unanswered",
            reason: `its columns could not be read (${read.unread})`,
         };
      }
      return {
         kind: "unreadable",
         reason: `its table '${built.physicalTableName}' is gone or cannot be read (${read.unread})`,
      };
   }
   const recorded = (built.nativeSchema ?? []).map((c) => ({
      name: c.name ?? "",
      type: c.type ?? "",
   }));
   const [first] = diffColumns(recorded, read.columns, (column, now) =>
      now.storedAsDouble ||
      spelledType(now.nativeType ?? now.type ?? "", read.dialect) !==
         spelledType(column.type, read.dialect)
         ? "retyped"
         : undefined,
   );
   if (first === undefined) return undefined;
   const { name, type } = first.captured;
   if (first.kind === "gone") {
      return { kind: "moved", reason: `its column '${name}' is gone` };
   }
   const nowType = first.observed.nativeType ?? first.observed.type ?? "";
   return {
      kind: "moved",
      reason:
         `its column '${name}' was built as ${type} and is now ` +
         `${nowType || "of no readable type"}`,
   };
}

/** A table {@link movedSinceBuild} checks, as its manifest entry names it. */
interface MovedTable {
   physicalTableName: string;
   nativeSchema?: readonly { name?: string; type?: string }[];
}

/**
 * Whether `tableName` on `connection` lives in a DuckLake catalog, decided as
 * a catalog read of its columns decides it ({@link ducklakeTablesOf}): a
 * database build into one stores a 128-bit integer as DECIMAL(38,0), which
 * DuckLake keeps exactly, where it would store it as a DOUBLE.
 */
export async function isDuckLakeTable(
   connection: ReadConnection,
   tableName: string,
): Promise<boolean> {
   const parts = TablePath.parts(tableName, connection.dialectName);
   if (!parts) return false;
   const batches = nativeTypeCatalogBatches(
      [{ key: tableName, parts }],
      connection.dialectName,
   );
   return (await ducklakeTablesOf(connection, batches)).has(tableName);
}

/**
 * The keys of `tables` that live in a DuckLake catalog. Every table of a
 * `ducklake` connection does; on a DuckDB connection, a table does when its
 * catalog (its path's first part, else the session's current database) is
 * one DuckDB attached as DuckLake, as a `setupSQL` that attaches and USEs a
 * lake makes it. Read from `duckdb_databases()` once per connection; a read
 * that fails counts every table of a DuckDB connection as DuckLake (fail
 * safe: a 128-bit column then answers live).
 */
async function ducklakeTablesOf(
   connection: ReadConnection,
   batches: readonly CatalogBatch[],
): Promise<Set<string>> {
   const all = new Set(batches.flatMap((b) => b.keys));
   if (connectionTypeOf(connection) === "ducklake") return all;
   const probe = batches.find((b) => b.attachedCatalogs)?.attachedCatalogs;
   if (!probe) return new Set();
   let rows: Record<string, unknown>[];
   try {
      // Publisher's own read of the session's catalogs, admitted past a
      // locked instance's gate, which refuses it to caller and author SQL.
      rows = (
         await runAsInternalStatement(probe.sql, () =>
            connection.runSQL(probe.sql, {
               rowLimit: NATIVE_SCHEMA_ROW_LIMIT,
            }),
         )
      ).rows as Record<string, unknown>[];
   } catch {
      return all;
   }
   const lakes = new Set(
      rows
         .filter((r) => String(r.type).toLowerCase() === "ducklake")
         .map((r) => String(r.database_name).toLowerCase()),
   );
   if (lakes.size === 0) return new Set();
   const current = String(rows[0]?.current ?? "").toLowerCase();
   return new Set(
      batches.flatMap((b) =>
         b.attachedCatalogs &&
         lakes.has((b.attachedCatalogs.catalog ?? current).toLowerCase())
            ? b.keys
            : [],
      ),
   );
}

/** The pause between reads of a batch the session broker turned away. */
const BROKER_RETRY_DELAY_MS = 1_000;

/**
 * Until when a catalog read the session broker turned away may be sent
 * again (epoch ms): the read's own `deadline` when it has one, else the
 * package load's it runs in, less one read's bound so the load can still
 * finish with what it read, else one read's bound from now. A broker
 * refusal says nothing of the table, so it waits for a session within the
 * request rather than end the check (docs/database-sessions.md §5).
 */
export function brokerRetryUntil(
   timeoutMs: number,
   deadline: number | undefined,
   now: number = Date.now(),
   /**
    * The load's deadline (epoch ms), when the caller holds it: a read made
    * for a load's worker runs outside the load's own async context.
    */
   loadDeadline: number | undefined = packageLoadDeadlineEpochMs(),
): number {
   if (deadline !== undefined) return deadline;
   return Math.max(now + timeoutMs, (loadDeadline ?? 0) - timeoutMs);
}

/**
 * {@link readBatch}, sent again after a pause while this server's session
 * broker turns it away and time is left before {@link brokerRetryUntil}.
 * Every other answer, and the last refusal, is recorded as read.
 */
async function readBatchUntilAdmitted(
   connection: ReadConnection,
   dialect: string,
   lakeKeys: ReadonlySet<string>,
   batch: CatalogBatch,
   boundMs: number,
   firstTimeoutMs: number,
   deadline: number | undefined,
   out: Map<string, ObservedColumns>,
   /** Set when the broker turns this batch away. */
   turnedAway: { seen: boolean },
): Promise<void> {
   const until = brokerRetryUntil(boundMs, deadline);
   let timeoutMs = firstTimeoutMs;
   for (;;) {
      await readBatch(connection, dialect, lakeKeys, batch, timeoutMs, out);
      const refused = batch.keys.some((key) => {
         const read = out.get(key);
         return read !== undefined && "unread" in read && read.brokerRefused;
      });
      if (!refused) return;
      turnedAway.seen = true;
      const left = until - Date.now() - BROKER_RETRY_DELAY_MS;
      if (left <= 0) return;
      await new Promise((resolve) =>
         setTimeout(resolve, BROKER_RETRY_DELAY_MS),
      );
      timeoutMs = Math.min(boundMs, left);
   }
}

/**
 * Whether `err`, a catalog read's failure, is this server's session broker
 * turning it away: its refusal anywhere in the cause chain
 * (`sessionBrokerRefusal`), or a read that ran out of time still waiting for
 * a session. Either says nothing of the table.
 */
export function isBrokerRefusedRead(err: unknown): boolean {
   return (
      sessionBrokerRefusal(err) !== undefined ||
      (err instanceof CatalogReadTimeout && err.waitingForSession)
   );
}

/**
 * A read Publisher itself refused as a bad request (a `BadRequestError`
 * anywhere in its cause chain: an extract-bound connection's statement gate
 * refusing a `DESCRIBE`, say), and not a transient failure or the session
 * broker's: it gets the same answer every time, so it is never retried.
 */
export function isRefusedRead(err: unknown): boolean {
   return (
      [...causeChain(err)].some((e) => e instanceof BadRequestError) &&
      !isBrokerRefusedRead(err) &&
      !isTransientDatabaseError(err)
   );
}

/** Run one batch and record each of its keys' answer. */
async function readBatch(
   connection: ReadConnection,
   dialect: string,
   /** The keys of tables in a DuckLake catalog: a 128-bit integer holds a DOUBLE. */
   ducklake: ReadonlySet<string>,
   batch: CatalogBatch,
   timeoutMs: number,
   out: Map<string, ObservedColumns>,
): Promise<void> {
   let rows: Record<string, unknown>[];
   try {
      // Publisher's own catalog read, as the collation read is: a locked
      // DuckDB instance's statement gate admits it.
      const result = await withTimeout(
         () =>
            runAsInternalStatement(batch.sql, () =>
               connection.runSQL(batch.sql, {
                  rowLimit: NATIVE_SCHEMA_ROW_LIMIT,
               }),
            ),
         timeoutMs,
      );
      rows = result.rows as Record<string, unknown>[];
   } catch (err) {
      const detail = redactConnectionSecrets(errMessage(err), connection);
      // The database cancelling the read for its own statement timeout
      // (57014, the metadata lane's) is a timeout too: retrying it would
      // spend the same budget again.
      const unread =
         err instanceof CatalogReadTimeout || isStatementTimeout(err)
            ? "timed_out"
            : "catalog_query_failed";
      // A read that ran out of time while it still waited for a session of
      // this server's own waited on the broker, not on the database: its
      // budget is shorter than the broker's wait, so it ends as a timeout.
      const brokerRefused = isBrokerRefusedRead(err);
      const transient =
         brokerRefused || isTransientDatabaseError(err)
            ? { transient: true as const }
            : {};
      for (const key of batch.keys) {
         out.set(key, {
            unread,
            detail,
            ...transient,
            ...(brokerRefused ? { brokerRefused: true as const } : {}),
            ...(isRefusedRead(err) ? { refused: true as const } : {}),
            ...([...causeChain(err)].some(isAccessDenied)
               ? { denied: true as const }
               : {}),
         });
      }
      return;
   }
   const columns = batch.columnsOf(rows);
   for (const key of batch.keys) {
      const read = columns.get(key);
      if (read === undefined) {
         out.set(key, { unread: "not_found" });
      } else if (read === "ambiguous") {
         out.set(key, {
            unread: "ambiguous",
         });
      } else {
         const named = read.filter((c) => c.name !== "" && c.type !== "");
         out.set(
            key,
            named.length === 0
               ? { unread: "not_found", detail: "its columns read empty" }
               : {
                    dialect,
                    columns: named.map((c) => {
                       if (
                          ducklake.has(key) &&
                          ducklakeStoresAsDouble(c.type)
                       ) {
                          return {
                             name: c.name,
                             type: "DOUBLE",
                             nativeType: "DOUBLE",
                             storedAsDouble: true as const,
                          };
                       }
                       const spelled = spelledNativeType(c.type, dialect);
                       return {
                          name: c.name,
                          ...(spelled ? { type: spelled } : {}),
                          nativeType: c.type,
                       };
                    }),
                 },
         );
      }
   }
}

/** Why a table a read never sent a statement for is unread. */
const OUT_OF_TIME = "the bind's read of its tables ran out of time";

/**
 * The bound a statement gets: `ms`, cut to what is left before `deadline`;
 * undefined when nothing is left.
 */
function timeLeft(
   ms: number,
   deadline: number | undefined,
): number | undefined {
   if (deadline === undefined) return ms;
   const left = deadline - Date.now();
   return left > 0 ? Math.min(ms, left) : undefined;
}

/** An array type as a catalog names it: `DATE[]`, `integer[3]`, `ARRAY<INT64>`. */
/** A catalog read that outlived its bound. */
class CatalogReadTimeout extends Error {
   constructor(
      ms: number,
      /** It was still waiting for a session of this server's own, not on the database. */
      readonly waitingForSession = false,
   ) {
      super(`the catalog read timed out after ${ms}ms`);
   }
}

/**
 * `read`, in the `metadata` lane, or a {@link CatalogReadTimeout} after
 * `ms`: at the deadline a statement the broker lent a session is cancelled on
 * the database, and one still waiting for a session stops waiting.
 */
function withTimeout<T>(read: () => Promise<T>, ms: number): Promise<T> {
   return withStatementDeadline(
      ms,
      () =>
         withSessionWaitDeadline(
            ms,
            () => inMetadataLane("bind", read),
            WAIT_DEADLINE_GRACE_MS,
         ),
      (waitingForSession) => new CatalogReadTimeout(ms, waitingForSession),
   );
}

/** Whether `err` is the database cancelling a statement for its statement timeout (SQLSTATE 57014). */
function isStatementTimeout(err: unknown): boolean {
   return (
      (err as { code?: unknown } | undefined)?.code === "57014" &&
      /statement timeout/i.test(errMessage(err))
   );
}
