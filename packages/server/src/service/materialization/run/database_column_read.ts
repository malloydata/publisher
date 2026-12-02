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

import { runAsInternalStatement } from "../../duckdb_lockdown";
import type { Connection } from "@malloydata/malloy";
import { isTransientDatabaseError } from "../../../transient_database_errors";
import { errMessage } from "../../../utils";
import { foldedTablePathParts, tablePathParts } from "../../quoting";
import { connectionTypeOf } from "../../connection_type";
import {
   ducklakeStoresAsDouble,
   spelledNativeType,
} from "../stored_column_types";
import type {
   FreshnessManifest,
   ManifestEntry,
   ObservedColumns,
} from "../domain/types";
import {
   compatible,
   dialectReadsCollations,
   parseContract,
   spelledType,
} from "../domain/column_contract";
import { NATIVE_SCHEMA_ROW_LIMIT } from "./database_native_types";
import { redactConnectionSecrets } from "./connection_redaction";
import {
   ducklakeTableCollations,
   type TableCollations,
} from "../domain/collation";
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
export const BIND_READ_TIMEOUT_MS = 15_000;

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
      ...timeout,
   });
   const collations = await readTableCollations({
      tables,
      connection: args.connection,
      ...timeout,
   });
   return withCollations(tables, columns, collations);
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
    * The names are a model's (`connection.table('...')`), which the
    * warehouse resolves as SQL: each unquoted part is folded as the dialect
    * folds it ({@link foldedTablePathParts}; Postgres lower-cases, Snowflake
    * upper-cases). Otherwise the names are ones Publisher wrote, each part
    * created quoted, so read with its case kept.
    */
   foldUnquoted?: boolean;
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
   const pathParts = args.foldUnquoted ? foldedTablePathParts : tablePathParts;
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
   for (const [name, ids] of byConnection) {
      let connection: ReadConnection;
      try {
         connection = await args.connection(name);
      } catch (err) {
         const detail = redactConnectionSecrets(errMessage(err));
         const transient = isTransientDatabaseError(err)
            ? { transient: true as const }
            : {};
         for (const id of ids) {
            out.set(id, { unread: "connection_failed", detail, ...transient });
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
      const batches = nativeTypeCatalogBatches(tables, dialect);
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
               for (const key of batch.keys) {
                  out.set(key, { unread: "timed_out", detail: OUT_OF_TIME });
               }
               return Promise.resolve();
            }
            return readBatch(
               connection,
               dialect,
               ducklake,
               batch,
               timeoutMs,
               out,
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
         const p = tablePathParts(t.tableName, dialect);
         if (p) parts.push({ key: t.key, parts: p });
      }
      for (const batch of collationCatalogBatches(parts, dialect)) {
         tasks.push(async () => {
            const timeoutMs = timeLeft(
               args.timeoutMs ?? BIND_READ_TIMEOUT_MS,
               args.deadline,
            );
            if (timeoutMs === undefined) return;
            try {
               const result = await withTimeout(
                  runAsInternalStatement(batch.sql, () =>
                     connection.runSQL(batch.sql, {
                        rowLimit: NATIVE_SCHEMA_ROW_LIMIT,
                     }),
                  ),
                  timeoutMs,
               );
               for (const [key, read] of batch.collationsOf(
                  result.rows as Record<string, unknown>[],
               )) {
                  out.set(key, read);
               }
            } catch {
               // Unread: the collations stay unknown.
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
 * `moved`, the table's columns `unreadable` now, or `types_unrecorded` by
 * its build.
 */
export interface UpstreamMove {
   kind: "moved" | "unreadable" | "types_unrecorded";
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
   built: { nativeSchema?: readonly { name?: string; type?: string }[] },
   read: ObservedColumns,
): UpstreamMove | undefined {
   if ("unread" in read) {
      return {
         kind: "unreadable",
         reason: `its columns could not be read (${read.unread})`,
      };
   }
   for (const column of built.nativeSchema ?? []) {
      const name = column.name ?? "";
      const type = column.type ?? "";
      const now = columnNamed(read.columns, name);
      if (!now)
         return { kind: "moved", reason: `its column '${name}' is gone` };
      const nowType = now.nativeType ?? now.type ?? "";
      if (
         now.storedAsDouble ||
         spelledType(nowType, read.dialect) !== spelledType(type, read.dialect)
      ) {
         return {
            kind: "moved",
            reason:
               `its column '${name}' was built as ${type} and is now ` +
               `${nowType || "of no readable type"}`,
         };
      }
   }
   return undefined;
}

/**
 * A stored upstream's `storage=` table, as `read` found it, held to the
 * column contract its build recorded ({@link compatible}, the bind's one
 * comparator): why a chained build must not read it, or undefined when it
 * still matches. A `storage=` build records no `nativeSchema`, so its
 * contract is what it is held to. An entry with no contract is not judged
 * here (the run rebuilds a table it would carry with none, and a chained build
 * over a referenced one warns and counts it: noteUncontractedStoredReference); a read that
 * failed counts as moved (fail safe, as {@link movedSinceBuild}).
 */
export function storedUpstreamMove(
   entry: Pick<ManifestEntry, "contract">,
   read: ObservedColumns | undefined,
): UpstreamMove | undefined {
   const contract = parseContract(entry.contract);
   if (!contract) return undefined;
   if (!read || "unread" in read) {
      return {
         kind: "unreadable",
         reason: `its columns could not be read (${read?.unread ?? "not_read"})`,
      };
   }
   const verdict = compatible(contract, read);
   if (verdict.ok) return undefined;
   const name = verdict.columns[0] ?? "";
   const built = contract.columns.find((c) => c.name === name);
   const now = columnNamed(read.columns, name);
   const reason =
      verdict.code === "column_gone"
         ? `its column '${name}' is gone`
         : verdict.code === "column_retyped"
           ? `its column '${name}' was built as ${built?.nativeType ?? "?"} ` +
             `and is now ${now?.nativeType ?? now?.type ?? "of no readable type"}`
           : `its column '${name}' no longer matches the contract its build ` +
             `recorded (${verdict.code})`;
   return { kind: "moved", reason };
}

/** A table {@link movedSinceBuild} checks, as its manifest entry names it. */
interface MovedTable {
   physicalTableName: string;
   nativeSchema?: readonly { name?: string; type?: string }[];
}

/** The column named `name`: exactly, else the one that matches it case-blind. */
function columnNamed<C extends { name: string }>(
   columns: readonly C[],
   name: string,
): C | undefined {
   const exact = columns.find((c) => c.name === name);
   if (exact) return exact;
   const folded = columns.filter(
      (c) => c.name.toLowerCase() === name.toLowerCase(),
   );
   return folded.length === 1 ? folded[0] : undefined;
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
      const result = await withTimeout(
         connection.runSQL(batch.sql, { rowLimit: NATIVE_SCHEMA_ROW_LIMIT }),
         timeoutMs,
      );
      rows = result.rows as Record<string, unknown>[];
   } catch (err) {
      const detail = redactConnectionSecrets(errMessage(err), connection);
      const unread =
         err instanceof CatalogReadTimeout
            ? "timed_out"
            : "catalog_query_failed";
      // A read that ran out of time while this server's own pool for the
      // connection was full waited on a session, not on the database: its
      // budget is shorter than the pool's wait, so it ends as a timeout.
      const poolFull =
         err instanceof CatalogReadTimeout &&
         (connection as { poolSaturated?: () => boolean }).poolSaturated?.() ===
            true;
      const transient =
         poolFull || isTransientDatabaseError(err)
            ? { transient: true as const }
            : {};
      for (const key of batch.keys) {
         out.set(key, { unread, detail, ...transient });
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

/**
 * The collations of `storage=` tables in a DuckLake catalog, by key, for
 * each of `columns` that read: what {@link readTableCollations} reads from
 * their definitions, without reading them. DuckLake refuses a collation in
 * a table it stores ({@link ducklakeTableCollations}), so every column
 * compares under the reading session's `default_collation`, the one
 * statement this sends. `duckdb_tables()` is not read: over a DuckLake
 * catalog it fetches the statistics of every table in the catalog, two
 * catalog queries a table, and again at every snapshot a commit elsewhere
 * moved: once per bound table, that was thousands of catalog queries a
 * bind. A read that fails, times out or is out of time leaves every
 * table's collations unknown, as a failed definition read does.
 */
export async function readDuckLakeCollations(args: {
   connection: ReadConnection;
   columns: ReadonlyMap<string, ObservedColumns>;
   timeoutMs?: number;
   deadline?: number;
}): Promise<Map<string, TableCollations>> {
   const out = new Map<string, TableCollations>();
   const read = [...args.columns]
      .filter(([, o]) => !("unread" in o))
      .map(([key]) => key);
   const timeoutMs = timeLeft(
      args.timeoutMs ?? BIND_READ_TIMEOUT_MS,
      args.deadline,
   );
   if (read.length === 0 || timeoutMs === undefined) return out;
   try {
      const result = await withTimeout(
         runAsInternalStatement(DEFAULT_COLLATION_SQL, () =>
            args.connection.runSQL(DEFAULT_COLLATION_SQL),
         ),
         timeoutMs,
      );
      const row = (result.rows as Record<string, unknown>[])[0];
      const collations = ducklakeTableCollations(row?.dc);
      for (const key of read) out.set(key, collations);
   } catch {
      // Unread: the collations stay unknown.
   }
   return out;
}

const DEFAULT_COLLATION_SQL =
   "SELECT current_setting('default_collation') AS dc";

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
export class CatalogReadTimeout extends Error {
   constructor(ms: number) {
      super(`the catalog read timed out after ${ms}ms`);
   }
}

/** `promise`, or a rejection after `ms`. */
function withTimeout<T>(promise: Promise<T>, ms: number): Promise<T> {
   let timer: ReturnType<typeof setTimeout> | undefined;
   return Promise.race([
      promise,
      new Promise<never>((_, reject) => {
         timer = setTimeout(() => reject(new CatalogReadTimeout(ms)), ms);
      }),
   ]).finally(() => clearTimeout(timer));
}

/** Run `tasks`, at most `limit` at once. */
async function runBounded(
   tasks: (() => Promise<void>)[],
   limit: number,
): Promise<void> {
   let next = 0;
   const worker = async () => {
      while (next < tasks.length) {
         const task = tasks[next++];
         await task();
      }
   };
   await Promise.all(
      Array.from({ length: Math.min(limit, tasks.length) }, worker),
   );
}
