// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A table's metadata, read by a direct connection from its own catalog: its
 * columns' native types and collations with the default collation (what a
 * table read with `include=collations` adds) and its stats (row count, bytes,
 * last modified; the connection resource's `stats` route).
 *
 * A table path is read as the warehouse resolves it (an unquoted part folded
 * as the dialect folds it) and, on DuckDB, first held to the refusal a locked
 * instance gives caller SQL. A relation must then be one the catalog lists:
 * on DuckDB, a table or view of its own (never a file a replacement scan
 * would read, nor a system relation); on Postgres, not an index or a
 * sequence. Stats answer only for a table (and, on Postgres, a partitioned
 * table, its partitions summed, or a materialized view).
 *
 * The columns are the bind's own read ({@link readOneTable}), the one a
 * build's column contract is captured from, so they answer what a build
 * would record. Stats and the default collation are catalog statements of
 * their own (`warehouse_sql.ts`). DuckDB's stats count (`count(*)`, which on
 * DuckDB's own storage reads row-group counts and delete markers, not
 * column data), under the caller's abort signal; a caller may decline the
 * count (`countRows: false`) and is answered DuckDB's row-group estimate,
 * banded, instead. A DuckLake connection's never count, and read its
 * catalog's metadata tables (`ducklake_table_stats.ts`). On BigQuery, an
 * account refused a dataset's `INFORMATION_SCHEMA` (scoped to the dataset
 * with data access only) is answered from the table's own `tables.get`
 * (`bigquery_table_get.ts`), with the same identities.
 *
 * Every answer carries `method` and `asOf`; a band appears only on an
 * estimate (Postgres `reltuples`, a DuckLake count whose catalog leaves
 * deletes unaccounted, DuckDB's row-group estimate). What a connection cannot answer is said:
 * stats as `unsupported` with a reason, collations as
 * `collationUnsupported` (Snowflake has no collation reader). No field holds
 * a row value. A table that is not there throws {@link TableNotFoundError},
 * a refused path {@link BadRequestError}; only an error's code is logged.
 */

import { inMetadataLane } from "../../sessions/scope";
import type { Connection } from "@malloydata/malloy";
import type { components } from "../../../api";
import { errorCodeOf } from "../../../error_code";
import { BadRequestError, TableNotFoundError } from "../../../errors";
import { logger } from "../../../logger";
import {
   bigqueryRelationKind,
   bigqueryTableGet,
   type BigQueryTableResource,
} from "../../connections/bigquery_table_get";
import {
   connectionConfigOf,
   connectionTypeOf,
} from "../../connections/connection_type";
import {
   refusedOnLockedInstance,
   runAsInternalStatement,
} from "../../duckdb/duckdb_lockdown";
import { TablePath } from "../../core/quoting";
import {
   type BigQueryFieldPath,
   bigqueryColumnCollation,
   bigqueryHoldsOwnCollation,
   bigqueryTableGetColumns,
   collationOf,
   type TableCollations,
} from "../domain/collation";
import {
   type CollationRead,
   type RelationKind,
   relationKindWords,
   TOO_MANY_FIELD_PATHS,
} from "../../connections/types/types";
import { readsCollationsPerDataset } from "../domain/dialect";
import { isStringNativeType } from "../stored_column_types";
import { readOneTable } from "./database_column_read";
import { DUCKLAKE } from "../../connections/types/ducklake";
import { readDuckLakeTableStats } from "./ducklake_table_stats";
import { dialectReadsCollations } from "../domain/column_contract";
import { NATIVE_SCHEMA_ROW_LIMIT } from "./database_native_types";
import {
   catalogInstant,
   catalogNumber,
   defaultCollationRead,
   duckdbStorageEstimateRead,
   readsTableMetadata,
   readsThroughDuckDBGate,
   relationKindRead,
   sqlString,
   type StatsNumbers,
   tableStatsRead,
} from "./warehouse_sql";

export type TableStats = components["schemas"]["TableStats"];

/** One column as the warehouse's catalog holds it, with its collation. */
interface ColumnNativeMetadata {
   name: string;
   nativeType: string;
   /** Its collation identity; null for a column that is not a string. */
   collation?: string | null;
   storedAsDouble?: boolean;
}

/**
 * A table's columns with their native types and collations, and its
 * default collation, as a table read with `include=collations` adds them;
 * or, where they are not read, why (`collationUnsupported`).
 */
export interface ColumnCollations {
   method: "catalog";
   asOf: string;
   /** What the relation is, where the catalog was asked; absent otherwise. */
   relationKind?: RelationKind;
   /**
    * BigQuery: where the collations were read. `information_schema` is the
    * dataset's `INFORMATION_SCHEMA`, which a build reads too;
    * `table_metadata` is the table's own metadata (`tables.get`), read when
    * the catalog is refused, which a build does not read.
    */
   collationRead?: CollationRead;
   columns?: ColumnNativeMetadata[];
   defaultCollation?: string | null;
   collationUnsupported?: string;
}

type ReadConnection = Pick<Connection, "runSQL" | "dialectName">;
type Row = Record<string, unknown>;

/** What a read needs: the connection, its configured type, and the table. */
interface TableMetadataRequest {
   connection: ReadConnection;
   /** The connection's configured type (`ducklake`, `motherduck`, …). */
   connectionType?: string;
   /** The table's path, dot-separated, as a listing's `resource` names it. */
   tablePath: string;
   /** Aborts a stats read that counts (the caller's query timeout). */
   signal?: AbortSignal;
   /** False: answer `unsupported` rather than count a DuckDB table's rows. */
   countRows?: boolean;
   /** A DuckLake connection's configured `catalog.metadataSchema`. */
   ducklakeMetadataSchema?: string;
   /** The clock `asOf` reads; a spec's. */
   now?: () => Date;
}

/** The relations whose columns are answered. */
const COLUMN_KINDS: ReadonlySet<RelationKind> = new Set([
   "table",
   "partitioned_table",
   "materialized_view",
   "view",
   "foreign_table",
]);

/** `noun` after its indefinite article: `a view`, `an index`. */
function withArticle(noun: string): string {
   return `${/^[aeiou]/i.test(noun) ? "an" : "a"} ${noun}`;
}

/** Why the collations of a relation of `kind` are not read. */
function notReadFor(kind: RelationKind, dialect: string): string {
   return `Collations are not read for ${withArticle(relationKindWords(kind, dialect))}`;
}

/** When the answer is read, as `asOf` carries it. */
function asOfOf(request: TableMetadataRequest): string {
   return (request.now ?? (() => new Date()))().toISOString();
}

/** An answer that the connection cannot give, and why. */
function unsupported(
   request: TableMetadataRequest,
   reason: string,
): {
   status: "unsupported";
   reason: string;
   resource: string;
   method: "catalog";
   asOf: string;
} {
   return {
      status: "unsupported",
      reason,
      resource: request.tablePath,
      method: "catalog",
      asOf: asOfOf(request),
   };
}

/** Why a connection whose dialect is not read cannot answer `operation`. */
function dialectNotRead(
   request: TableMetadataRequest,
   operation: string,
): string {
   const type =
      request.connectionType ??
      connectionTypeOf(request.connection) ??
      request.connection.dialectName;
   return `${operation} are not read for ${type} connections`;
}

/**
 * Whether a connection's stats read only its DuckLake catalog's metadata
 * (a `ducklake` connection), never the table: no access record, and never a
 * count.
 */
function statsReadDuckLakeCatalog(connectionType?: string): boolean {
   return connectionType === DUCKLAKE.type;
}

/** Whether a connection's stats read counts rows rather than reading a catalog. */
export function statsCountRows(
   dialect: string,
   connectionType?: string,
): boolean {
   return (
      !statsReadDuckLakeCatalog(connectionType) &&
      tableStatsRead(dialect, ["t"])?.method === "counted"
   );
}

/**
 * The table's parts as the warehouse's catalog stores them, its path
 * re-quoted from them (what every read here parses), and, on DuckDB, the
 * path held to the refusal a locked instance gives caller SQL.
 */
function resolvedTable(request: TableMetadataRequest): {
   parts: string[];
   path: string;
} {
   const dialect = request.connection.dialectName;
   const parts = TablePath.foldedParts(request.tablePath, dialect);
   if (!parts || parts.length === 0) {
      throw new TableNotFoundError(`Table ${request.tablePath} not found`);
   }
   const path = TablePath.render(parts, dialect);
   if (readsThroughDuckDBGate(dialect)) {
      const refused = refusedOnLockedInstance(`SELECT * FROM ${path}`);
      if (refused) {
         throw new BadRequestError(
            `Table ${request.tablePath} names ${refused}, which a connection's metadata reads may not.`,
         );
      }
   }
   return { parts, path };
}

/**
 * What the relation is, where the dialect judges it before reading
 * (`relationKindRead`), or undefined; a relation the catalog does not list
 * throws not-found.
 */
async function relationKindOf(
   request: TableMetadataRequest,
   parts: readonly string[],
): Promise<RelationKind | undefined> {
   const read = relationKindRead(request.connection.dialectName, parts);
   if (!read) return undefined;
   const kind = read.read(await catalogRows(request.connection, read.sql));
   if (kind === "not_found") {
      throw new TableNotFoundError(`Table ${request.tablePath} not found`);
   }
   if (kind === "ambiguous") {
      throw new TableNotFoundError(
         `Table ${request.tablePath} names more than one table; qualify it`,
      );
   }
   return kind;
}

/**
 * The table's columns with their native types and, where the engine's
 * collations are read, each one's collation identity (null for a column that
 * is not a string) and the default collation. A dialect whose metadata is
 * not read, or a relation whose columns are not (an index, a sequence),
 * answers `collationUnsupported`; a table the catalog does not list throws
 * not-found, a refused path a bad request.
 */
export async function readColumnCollations(
   request: TableMetadataRequest,
): Promise<ColumnCollations> {
   if (!readsTableMetadata(request.connection.dialectName)) {
      return collationsOf(request, undefined);
   }
   const { parts } = resolvedTable(request);
   // BigQuery: the table's own metadata, read once for the whole answer. Its
   // `type` says what the relation is; its schema answers when the dataset's
   // INFORMATION_SCHEMA is refused.
   const tableGet = readsCollationsPerDataset(request.connection.dialectName)
      ? await bigqueryTableGetOf(request, parts)
      : undefined;
   // A `tables.get` that failed, or that names no `type`, leaves the kind
   // unread: the answer then carries no `relationKind`, so a caller that must
   // know the columns carry their own collation (a proxy's simulated build)
   // has no proof. The stats route reads a missing `type` as a table instead
   // (bigqueryTableGetStats).
   const kind =
      (await relationKindOf(request, parts)) ??
      bigqueryRelationKind(tableGet?.type);
   const read = await collationsOf(request, kind, tableGet);
   return kind !== undefined ? { ...read, relationKind: kind } : read;
}

/**
 * BigQuery's `tables.get` of the table `parts` names, or undefined when the
 * call fails.
 */
async function bigqueryTableGetOf(
   request: TableMetadataRequest,
   parts: readonly string[],
): Promise<BigQueryTableResource | undefined> {
   try {
      return await bigqueryTableGet(request.connection, parts);
   } catch (err) {
      logger.warn("tables.get did not read", { code: errorCodeOf(err) });
      return undefined;
   }
}

/**
 * {@link readColumnCollations} once the relation's kind is known. On
 * BigQuery only a table's columns carry their own collation: a view's (or a
 * materialized view's, an external table's) are not documented to carry the
 * collation of what it reads, so its columns are reported with their types
 * and no collation, typed from `tableGet` when the catalog is refused. A
 * table's fields below its columns are reported too, by dotted path, each
 * with its own collation: a `STRUCT` column carries none of its own.
 * `tableGet` is the table's `tables.get`, already read, or undefined; it is
 * never read again here.
 */
async function collationsOf(
   request: TableMetadataRequest,
   kind: RelationKind | undefined,
   tableGet?: BigQueryTableResource,
): Promise<ColumnCollations> {
   const { connection } = request;
   const dialect = connection.dialectName;
   const asOf = asOfOf(request);
   const without = (collationUnsupported: string): ColumnCollations => ({
      method: "catalog",
      asOf,
      collationUnsupported,
   });
   if (!readsTableMetadata(dialect)) {
      return without(dialectNotRead(request, "Collations"));
   }
   const { parts, path } = resolvedTable(request);
   if (kind !== undefined && !COLUMN_KINDS.has(kind)) {
      return without(notReadFor(kind, dialect));
   }
   const bigquery = readsCollationsPerDataset(dialect);
   const { columns: read, collations } = await readOneTable(connection, path);
   if (bigquery && kind !== undefined && kind !== "table") {
      // Its columns' types, and no collation: see above. An account refused
      // the catalog is answered from the table's own metadata.
      const columns =
         "unread" in read
            ? tableGet
               ? bigqueryTableGetColumns(tableGet).columns
               : []
            : read.columns;
      if (columns.length === 0) return without(notReadFor(kind, dialect));
      return {
         method: "catalog",
         asOf,
         columns: typedColumns(columns),
         collationUnsupported: notReadFor(kind, dialect),
      };
   }
   const catalogFailed =
      "unread" in read
         ? read.unread !== "not_found" && read.unread !== "unparseable"
         : !collations;
   // A catalog read that failed for a passing reason (a throttle, a
   // timeout) is not answered from `tables.get`: that answer proves nothing
   // to a proxy until a reload, where a failed read is asked again on its
   // next save.
   const transient =
      "unread" in read &&
      (read.transient === true || read.unread === "timed_out");
   if (bigquery && catalogFailed && tableGet && !transient) {
      // An account scoped to a dataset with data access only is refused its
      // INFORMATION_SCHEMA, and may still read the table's own metadata.
      const viaTableGet = bigqueryTableGetCollations(dialect, tableGet, asOf);
      if (viaTableGet) return viaTableGet;
   }
   if ("unread" in read) {
      if (read.unread === "not_found" || read.unread === "unparseable") {
         throw new TableNotFoundError(`Table ${request.tablePath} not found`);
      }
      logger.warn("column collations did not read", { unread: read.unread });
      return without("The catalog's column read failed");
   }
   const typed = typedColumns(read.columns);
   if (dialectReadsCollations(dialect) !== true || !collations) {
      return {
         method: "catalog",
         asOf,
         columns: typed,
         collationUnsupported:
            dialectReadsCollations(dialect) !== true
               ? `Collations are not read for ${dialect} connections`
               : kind === "view"
                 ? "Collations are not read for a view"
                 : "The catalog's collation read failed",
      };
   }
   const columns = typed.map((c) => withCollation(c, collations, dialect));
   if (!bigquery) {
      return {
         method: "catalog",
         asOf,
         columns,
         defaultCollation: await defaultCollationOf(
            connection,
            parts,
            collations,
         ),
      };
   }
   // Only a record (or an array of one) has fields below it, so only a
   // table with one reads them: each read is an INFORMATION_SCHEMA job,
   // billed at least 10 MB.
   const members = typed.some((c) => holdsFields(c.nativeType))
      ? await bigqueryFieldPathsOf(connection, parts)
      : [];
   if (members === undefined || members === "too_many") {
      // A record's fields are where its strings are; unread, the answer
      // would report the table without them.
      return {
         method: "catalog",
         asOf,
         columns: typed,
         collationUnsupported:
            members === "too_many"
               ? TOO_MANY_FIELD_PATHS
               : "The catalog's field path read failed",
      };
   }
   return {
      method: "catalog",
      asOf,
      collationRead: "information_schema",
      columns: withMembers(columns, members),
      defaultCollation: await defaultCollationOf(connection, parts, collations),
   };
}

/**
 * Whether a BigQuery column of `nativeType` has fields below it: a `STRUCT`
 * (a `RECORD`), or an array of one. A type names `STRUCT` only for a record,
 * or in a field name inside one.
 */
function holdsFields(nativeType: string): boolean {
   return /\b(STRUCT|RECORD)\b/i.test(nativeType);
}

/** A read's columns with their native types, collations not yet read. */
function typedColumns(
   columns: readonly {
      name: string;
      nativeType?: string;
      type?: string;
      storedAsDouble?: boolean;
   }[],
): ColumnNativeMetadata[] {
   return columns.map((c) => ({
      name: c.name,
      nativeType: c.nativeType ?? c.type ?? "",
      ...(c.storedAsDouble ? { storedAsDouble: true } : {}),
   }));
}

/**
 * BigQuery `columns` with `members`, the table's fields below its columns,
 * after them by path; a member that is not a string or an `ARRAY<STRING>`
 * has a null collation, as a column does.
 */
function withMembers(
   columns: readonly ColumnNativeMetadata[],
   members: readonly BigQueryFieldPath[],
): ColumnNativeMetadata[] {
   return [
      ...columns,
      ...members
         .filter((m) => m.path.includes("."))
         .map((m) => ({
            name: m.path,
            nativeType: m.nativeType,
            collation: bigqueryHoldsOwnCollation(m.nativeType)
               ? m.collation
               : null,
         })),
   ];
}

/**
 * Every field path of the BigQuery table `parts` names, from its dataset's
 * `INFORMATION_SCHEMA.COLUMN_FIELD_PATHS`, the view a build reads its
 * fields' collations from; `too_many` when the read may have been cut
 * short, which reading again does not change; undefined when it fails.
 * Billed at least 10 MB.
 */
async function bigqueryFieldPathsOf(
   connection: ReadConnection,
   parts: readonly string[],
): Promise<BigQueryFieldPath[] | "too_many" | undefined> {
   if (parts.length < 2) return undefined;
   const dialect = connection.dialectName;
   try {
      const rows = await catalogRows(
         connection,
         "SELECT field_path, data_type, collation_name FROM " +
            `${TablePath.render(parts.slice(0, -1), dialect)}.INFORMATION_SCHEMA.COLUMN_FIELD_PATHS ` +
            `WHERE table_name = ${sqlString(parts[parts.length - 1], dialect)}`,
      );
      if (rows.length >= NATIVE_SCHEMA_ROW_LIMIT) return "too_many";
      if (rows.length === 0) return undefined;
      return rows.map((r) => ({
         path: String(r.field_path),
         nativeType: String(r.data_type ?? ""),
         collation: bigqueryColumnCollation(r.collation_name),
      }));
   } catch (err) {
      logger.warn("field paths did not read", { code: errorCodeOf(err) });
      return undefined;
   }
}

/**
 * BigQuery's columns and collations from a `tables.get` answer, read with
 * the catalog read's identities (`bigqueryTableGetColumns`), or undefined
 * when it lists no column.
 */
function bigqueryTableGetCollations(
   dialect: string,
   tableGet: BigQueryTableResource,
   asOf: string,
): ColumnCollations | undefined {
   const read = bigqueryTableGetColumns(tableGet);
   if (read.columns.length === 0) return undefined;
   return {
      method: "catalog",
      asOf,
      collationRead: "table_metadata",
      columns: withMembers(
         read.columns.map((c) => withCollation(c, read.collations, dialect)),
         read.members,
      ),
      defaultCollation: read.defaultCollation,
   };
}

/** `column` with its collation identity, null for a column that is not a string. */
function withCollation(
   column: ColumnNativeMetadata,
   collations: TableCollations,
   dialect: string,
): ColumnNativeMetadata {
   // A BigQuery `ARRAY<STRING>` carries its elements' collation.
   const string =
      !column.storedAsDouble &&
      (isStringNativeType(column.nativeType, dialect) ||
         (readsCollationsPerDataset(dialect) &&
            bigqueryHoldsOwnCollation(column.nativeType)));
   return {
      ...column,
      collation: string ? collationOf(collations, column.name) : null,
   };
}

/**
 * The collation a string compares under when its column declares none, as
 * an identity, or null when it did not read (`defaultCollationRead`).
 */
async function defaultCollationOf(
   connection: ReadConnection,
   parts: readonly string[],
   collations: TableCollations,
): Promise<string | null> {
   const read = defaultCollationRead(connection.dialectName, parts);
   if (read === "fromCollations") return collations.defaultCollation ?? null;
   if (!read) return null;
   try {
      return read.judge(await catalogRows(connection, read.sql));
   } catch (err) {
      logger.warn("default collation did not read", {
         code: errorCodeOf(err),
      });
      return null;
   }
}

/**
 * Rows of Publisher's own catalog read, admitted past a locked DuckDB gate
 * (the table it names was held to the gate's refusal first), under
 * `signal` when one is given.
 */
async function catalogRows(
   connection: ReadConnection,
   sql: string,
   signal?: AbortSignal,
): Promise<Row[]> {
   // A read of committed tables: on the connection's catalog connection,
   // never a query or build session (docs/database-sessions.md §4).
   const result = await inMetadataLane("table-stats", () =>
      runAsInternalStatement(sql, () =>
         connection.runSQL(sql, {
            ...(signal ? { abortSignal: signal } : {}),
            rowLimit: NATIVE_SCHEMA_ROW_LIMIT,
         }),
      ),
   );
   return (result.rows ?? []) as Row[];
}

/** The table's row count, bytes and last modification, from its catalog. */
export async function readTableStats(
   request: TableMetadataRequest,
): Promise<TableStats> {
   const { connection } = request;
   const dialect = connection.dialectName;
   if (!readsTableMetadata(dialect)) {
      return unsupported(request, dialectNotRead(request, "Table stats"));
   }
   const { parts } = resolvedTable(request);
   // The type recorded with the connection when the caller names none, so a
   // DuckLake table is never counted for want of it.
   if (
      statsReadDuckLakeCatalog(
         request.connectionType ?? connectionTypeOf(request.connection),
      )
   ) {
      return duckLakeStats(request, parts);
   }
   const read = tableStatsRead(dialect, parts);
   if (!read) {
      throw new TableNotFoundError(`Table ${request.tablePath} not found`);
   }
   const kind = await relationKindOf(request, parts);
   if (kind !== undefined && kind !== "table" && read.method === "counted") {
      return unsupported(
         request,
         `Stats are not read for ${withArticle(relationKindWords(kind, dialect))}`,
      );
   }
   if (read.method === "counted" && request.countRows === false) {
      return duckdbEstimate(request, parts);
   }
   const base = {
      status: "answered" as const,
      resource: request.tablePath,
      asOf: asOfOf(request),
   };
   let rows: Row[];
   try {
      rows = await catalogRows(connection, read.sql, request.signal);
   } catch (err) {
      // BigQuery: an account refused the dataset's `__TABLES__` may still
      // read the table's own metadata.
      const viaTableGet = readsCollationsPerDataset(dialect)
         ? await bigqueryTableGetStats(connection, parts)
         : undefined;
      if (!viaTableGet) throw err;
      return "notATable" in viaTableGet
         ? unsupported(
              request,
              `Stats are not read for ${withArticle(viaTableGet.notATable)}`,
           )
         : { ...base, method: "catalog", ...viaTableGet };
   }
   const found = read.read(rows);
   if (found === "not_found") {
      throw new TableNotFoundError(`Table ${request.tablePath} not found`);
   }
   if (found === "ambiguous") {
      throw new TableNotFoundError(
         `Table ${request.tablePath} names more than one table; qualify it`,
      );
   }
   if ("notATable" in found) {
      return unsupported(
         request,
         `Stats are not read for ${withArticle(found.notATable)}`,
      );
   }
   return { ...base, method: read.method, ...found };
}

/**
 * A DuckDB table's stats without a count, for a caller that declines one:
 * DuckDB's own row-group estimate, never below the live rows
 * ({@link duckdbStorageEstimateRead}). A table in storage DuckDB does not
 * keep itself (a catalog an extension attaches) answers unsupported, as
 * counting it would scan it.
 */
async function duckdbEstimate(
   request: TableMetadataRequest,
   parts: readonly string[],
): Promise<TableStats> {
   const read = duckdbStorageEstimateRead(parts);
   const found = read.read(
      await catalogRows(request.connection, read.sql, request.signal),
   );
   if (found === "not_found") {
      return unsupported(
         request,
         "This table's rows are not estimated from DuckDB's own storage, and only the stats route counts them, on request",
      );
   }
   return {
      status: "answered",
      resource: request.tablePath,
      asOf: asOfOf(request),
      method: read.method,
      ...found,
   };
}

/**
 * A DuckLake table's stats from its catalog's metadata tables, never a count:
 * a view answers unsupported, as a table the catalog cannot size does.
 */
async function duckLakeStats(
   request: TableMetadataRequest,
   parts: readonly string[],
): Promise<TableStats> {
   const kind = await relationKindOf(request, parts);
   if (kind !== undefined && kind !== "table") {
      return unsupported(
         request,
         `Stats are not read for ${withArticle(relationKindWords(kind))}`,
      );
   }
   const found = await readDuckLakeTableStats(
      (sql) => catalogRows(request.connection, sql, request.signal),
      parts,
      request.ducklakeMetadataSchema ?? recordedMetadataSchema(request),
      request.connection.dialectName,
   );
   if (found === undefined) {
      return unsupported(
         request,
         "Stats are read from the DuckLake catalog, which does not hold this table",
      );
   }
   if ("unsupported" in found) return unsupported(request, found.unsupported);
   return {
      status: "answered",
      resource: request.tablePath,
      asOf: asOfOf(request),
      method: "catalog",
      ...found,
   };
}

/** The metadata schema recorded with a DuckLake connection's configuration. */
function recordedMetadataSchema(
   request: TableMetadataRequest,
): string | undefined {
   const config = connectionConfigOf(request.connection) as
      | { ducklakeConnection?: { catalog?: { metadataSchema?: string } } }
      | undefined;
   return config?.ducklakeConnection?.catalog?.metadataSchema;
}

/**
 * BigQuery's stats from `tables.get`, or undefined when that call fails: a
 * view's or an external table's are not its own.
 */
async function bigqueryTableGetStats(
   connection: ReadConnection,
   parts: readonly string[],
): Promise<StatsNumbers | { notATable: string } | undefined> {
   try {
      const table = await bigqueryTableGet(connection, parts);
      // BigQuery names a `type` on every relation it answers. One with none
      // is read as a table here: a stats answer is a size a person reads,
      // and a relation that keeps no size has no `numRows` to report. A
      // collation read leaves it unread instead (readColumnCollations), as a
      // proxy decides from it whether a build's collations are proven.
      const kind = bigqueryRelationKind(table.type) ?? "table";
      if (kind !== "table") {
         return {
            notATable: relationKindWords(kind, connection.dialectName),
         };
      }
      return {
         rowCount: catalogNumber(table.numRows),
         bytes: catalogNumber(table.numBytes),
         lastModified: catalogInstant(table.lastModifiedTime),
      };
   } catch {
      return undefined;
   }
}
