// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The SQL half of a dialect's port: the shape of one dialect's row
 * ({@link DialectSql}), the row a dialect no row names gets
 * ({@link UNREGISTERED_SQL}, which every other row spreads and overrides
 * where it differs), and the catalog helpers more than one row reads.
 *
 * Keyed, like the capability row (`materialization/domain/dialect.ts`), by
 * Malloy's `dialectName`. Pure: SQL text in, SQL text out. The dispatchers
 * that pick a row, and what each statement is for, are in
 * `materialization/run/warehouse_sql.ts`; every statement is pinned, per
 * dialect, in `dialect_statements.golden.json`.
 *
 * A row's methods read the row they are called on (`this`), so a statement
 * that writes a literal or wraps a probe writes its own dialect's.
 */

import type { RelationKind } from "../../../connections/types/types";
import {
   quoteIdentifier,
   sqlString as dialectString,
   TablePath,
} from "../../../core/quoting";
import type { Collation, TableCollations } from "../../domain/collation";
import { escapeStringBody, QUOTE_DOUBLED } from "../../domain/sql_literal";

/** A column and its warehouse type. */
export interface NativeColumn {
   name: string;
   type: string;
}

/** One table a batched catalog read asks for: a caller's key and its path's parts. */
export interface CatalogTable {
   key: string;
   parts: readonly string[];
}

/**
 * One catalog query for several tables: its SQL, the keys it answers, and
 * how its rows read back as each key's columns. A key the rows do not name
 * is absent (no such table); a key whose name matched more than one table is
 * `ambiguous`.
 */
export interface CatalogBatch {
   sql: string;
   keys: string[];
   columnsOf(
      rows: Record<string, unknown>[],
   ): Map<string, NativeColumn[] | "ambiguous">;
   /**
    * On a DuckDB connection, which may attach a DuckLake catalog: the query
    * that lists its attached catalogs and their types, and the catalog the
    * batch's one table names (undefined: the session's current one).
    */
   attachedCatalogs?: { sql: string; catalog: string | undefined };
}

/**
 * One catalog query that reads several tables' column collations: the
 * tables it answers for, by key, and how to read each one's collations from
 * its rows. A table the query found nothing for is absent from what
 * `collationsOf` returns.
 */
export interface CollationBatch {
   sql: string;
   keys: string[];
   collationsOf(rows: Record<string, unknown>[]): Map<string, TableCollations>;
}

/** The numbers a stats read finds, each null where the catalog keeps none. */
export interface StatsNumbers {
   rowCount: number | null;
   /** Present only on an estimate: the spread of the catalog's estimates. */
   rowCountBand?: { low: number; high: number };
   bytes: number | null;
   lastModified: string | null;
}

/**
 * What a stats read finds: the numbers, no such table, a name that matched
 * more than one, or a relation whose catalog keeps no size of its own (a
 * view, an index, an external table), named in words for a message
 * (`relationKindWords` where the warehouse's kind is a `RelationKind`).
 */
type StatsFound =
   | StatsNumbers
   | "not_found"
   | "ambiguous"
   | { notATable: string };

/** One stats statement: its SQL, how it reads, and how its rows read. */
export interface StatsRead {
   sql: string;
   method: "catalog" | "counted";
   read(rows: Record<string, unknown>[]): StatsFound;
}

/** A native-type catalog read of one table. */
export interface NativeTypeRead {
   sql: string;
   read: (row: Record<string, unknown>) => NativeColumn;
   tableOf?: (row: Record<string, unknown>) => string;
}

/** A read of each of a statement's columns' types. */
export interface ColumnTypesRead {
   sql: string;
   typesOf(rows: Record<string, unknown>[]): Map<string, string>;
}

/** Reads that judge how a statement's columns compare. */
export interface LiveCollationReads {
   statements: string[];
   judge(rows: Record<string, unknown>[][]): Map<string, Collation>;
}

/** A read of what a relation is. */
export interface RelationKindRead {
   sql: string;
   read(
      rows: Record<string, unknown>[],
   ): RelationKind | "not_found" | "ambiguous";
}

/** Where a table's default collation is read. */
export type DefaultCollationRead =
   | "fromCollations"
   | { sql: string; judge(rows: Record<string, unknown>[]): string | null }
   | undefined;

/** A transactional swap's text, and the rollback to send after a failure. */
export interface SwapStatements {
   sql: string;
   rollback: string | undefined;
}

/** The names a transactional swap swaps, quoted for the dialect. */
export interface SwapNames {
   quotedPhysical: string;
   quotedStaging: string;
   renameTarget: string;
   /** Statements run first inside the swap's transaction (the host fence's, run/fence_in_place.ts). */
   prelude?: readonly string[];
}

/**
 * One dialect's SQL text: each method is that dialect's arm of the
 * dispatcher of the same family in `materialization/run/warehouse_sql.ts`,
 * which documents what the statement is for. `dialect` is the connection's
 * own `dialectName`, as the dispatcher was given it.
 */
export interface DialectSql {
   /** A SQL string, as the marks and their probes write one. */
   literal(value: string, dialect: string): string;
   /** A string's body escaped for a single-quoted literal. */
   escape(value: string): string;
   /** What holds the name `segments` names, with its comment and location. */
   relationProbe(segments: string[], dialect: string): string;
   /** The ownership probe: the relation probe, or the dialect's own. */
   ownedTableProbe(segments: string[], dialect: string): string;
   /** The DDL that sets a table's comment; `table` and `literal` rendered. */
   tableComment(
      segments: string[],
      comment: string,
      dialect: string,
      table: string,
      literal: string,
   ): string;
   /** A probe SELECT wrapped so the driver hands back named columns. */
   probeSelect(innerSelect: string): string;
   /** The statements the driver tries, in order, for a raw-SQL request. */
   driverStatements(sql: string): string[];
   /** The read of the server's version number, where a version gates one. */
   serverVersion(): string | undefined;
   /** `sql` bounded to `ms` on the warehouse itself. */
   withStatementTimeout(sql: string, ms: number): string;
   /** A date or timestamp watermark expression as TEXT. */
   watermarkText(malloyType: "date" | "timestamp", expression: string): string;
   /** A number bound's exact decimal text as a literal read exactly. */
   numberLiteral(text: string): string;
   /** A number watermark expression as TEXT. */
   numberText(expression: string): string;
   /** The read of a stored table's column names and types. */
   targetColumnsProbe(
      segments: string[],
      dialect: string,
      alias: string,
      typeAlias: string,
   ): string | undefined;
   /** The read of each of a statement's columns' types, without a row. */
   deltaColumnTypes(
      sql: string,
      columns: readonly string[],
      dialect: string,
   ): ColumnTypesRead | undefined;
   /** A transaction's keywords. */
   readonly transactionKeywords: {
      begin: string;
      commit: string;
      rollback: string;
   };
   /** A transaction is one scripting block whose rollback is its own. */
   readonly transactsInScriptingBlock: boolean;
   /** A per-row guard that fails the statement where `failing` is true. */
   passesUnless(failing: string, text: string): string | undefined;
   /** The transactional swap of a staging table onto its physical one. */
   transactionalSwap(swap: SwapNames): SwapStatements;
   /** The catalog read of one table's native column types. */
   nativeTypeCatalogRead(
      parts: string[],
      dialect: string,
      quoted: string,
   ): NativeTypeRead | undefined;
   /** The precision columns `information_schema.columns` is read with. */
   readonly informationSchemaPrecision: string;
   /** The schema filter for an unqualified name. */
   readonly unqualifiedSchemaFilter: string;
   /** `DESCRIBE` of any relation a model names, where it is read so. */
   relationDescribe(path: string): string | undefined;
   /**
    * The catalog queries that read several tables' native column types. With
    * `onlyReadable`, a catalog that lists columns that the login may not read
    * leaves them out.
    */
   nativeTypeCatalogBatches(
      tables: readonly CatalogTable[],
      dialect: string,
      onlyReadable?: boolean,
   ): CatalogBatch[];
   /** The catalog queries that read tables' column collations. */
   collationCatalogBatches(
      tables: readonly CatalogTable[],
      dialect: string,
   ): CollationBatch[];
   /** The reads that judge how a statement's columns compare live. */
   liveCollationReads(
      sql: string,
      columns: readonly string[],
      dialect: string,
   ): LiveCollationReads | undefined;
   /** Its table metadata is read. */
   readonly readsTableMetadata: boolean;
   /** Its connections run on DuckDB's locked instance. */
   readonly readsThroughDuckDBGate: boolean;
   /** The statement that says what a relation is. */
   relationKindRead(
      parts: readonly string[],
      dialect: string,
   ): RelationKindRead | undefined;
   /** Where a table's default collation is read. */
   defaultCollationRead(
      parts: readonly string[],
      dialect: string,
   ): DefaultCollationRead;
   /** The statement that reads a table's stats; `quoted` its rendered path. */
   tableStatsRead(
      parts: readonly string[],
      dialect: string,
      quoted: string,
   ): StatsRead | undefined;
   /** A date watermark mark as a literal. */
   dateLiteral(text: string): string;
   /** A timestamp watermark mark as a literal: a UTC instant when `zoned`. */
   timestampLiteral(text: string, zoned: boolean): string;
   /** The predicate for a watermark no mark bounds (NaN, ±Infinity). */
   nonFiniteWatermark(column: string, numeric: boolean): string | undefined;
   /** A string watermark compared bytewise. */
   bytewiseWatermark(column: string): string | undefined;
}

/** Thrown when a dialect or a name shape cannot be probed. */
export class RelationProbeUnsupportedError extends Error {}

/** The relation probe's refusal of a dialect it cannot read. */
function unsupportedDialect(dialect: string): RelationProbeUnsupportedError {
   return new RelationProbeUnsupportedError(
      `Publisher cannot read a relation's comment in dialect '${dialect}'`,
   );
}

/**
 * The answer of every family for a dialect no row names, and so of every
 * row that does not override it: a refusal (a thrown error), a default
 * spelling, or undefined.
 */
export const UNREGISTERED_SQL: DialectSql = Object.freeze({
   literal: (value: string, dialect: string) => dialectString(value, dialect),
   escape: (value: string) => escapeStringBody(value, QUOTE_DOUBLED),
   relationProbe(_segments: string[], dialect: string): string {
      throw unsupportedDialect(dialect);
   },
   ownedTableProbe(this: DialectSql, segments: string[], dialect: string) {
      return this.relationProbe(segments, dialect);
   },
   tableComment: (
      _segments: string[],
      _comment: string,
      _dialect: string,
      table: string,
      literal: string,
   ) => `COMMENT ON TABLE ${table} IS ${literal}`,
   probeSelect: (innerSelect: string) => innerSelect,
   driverStatements: (sql: string) => [sql],
   serverVersion: () => undefined,
   withStatementTimeout: (sql: string) => sql,
   watermarkText: (_malloyType: "date" | "timestamp", expression: string) =>
      `CAST(${expression} AS VARCHAR)`,
   numberLiteral: (text: string) => text,
   numberText: (expression: string) => `CAST(${expression} AS VARCHAR)`,
   targetColumnsProbe(
      this: DialectSql,
      segments: string[],
      dialect: string,
      alias: string,
      typeAlias: string,
   ): string | undefined {
      // BigQuery's INFORMATION_SCHEMA is per-dataset, so the view itself must be
      // dataset-qualified: an unqualified target has no dataset to look in.
      if (segments.length < 2) return undefined;
      const table = segments[segments.length - 1];
      const container = segments
         .slice(0, -1)
         .map((s) => quoteIdentifier(s, dialect))
         .join(".");
      return `SELECT column_name AS ${alias}, data_type AS ${typeAlias}
              FROM ${container}.INFORMATION_SCHEMA.COLUMNS
              WHERE table_name = '${this.escape(table)}'
              ORDER BY ordinal_position`;
   },
   deltaColumnTypes: () => undefined,
   transactionKeywords: Object.freeze({
      begin: "BEGIN",
      commit: "COMMIT",
      rollback: "ROLLBACK",
   }),
   transactsInScriptingBlock: false,
   passesUnless: () => undefined,
   transactionalSwap: (swap: SwapNames) =>
      swapStatements(swap, ["BEGIN TRANSACTION"], ["COMMIT"], "ROLLBACK"),
   nativeTypeCatalogRead(
      this: DialectSql,
      parts: string[],
      dialect: string,
   ): NativeTypeRead {
      return informationSchemaCatalogRead(this, parts, dialect);
   },
   informationSchemaPrecision: ", numeric_precision, numeric_scale",
   unqualifiedSchemaFilter: "",
   relationDescribe: () => undefined,
   nativeTypeCatalogBatches(
      this: DialectSql,
      tables: readonly CatalogTable[],
      dialect: string,
   ): CatalogBatch[] {
      return groupBy(tables, (t) =>
         JSON.stringify(t.parts.slice(0, Math.max(0, t.parts.length - 2))),
      ).flatMap((group) =>
         chunks(group).map((batch) =>
            informationSchemaBatch(this, batch, dialect),
         ),
      );
   },
   collationCatalogBatches: () => [],
   liveCollationReads: () => undefined,
   readsTableMetadata: false,
   readsThroughDuckDBGate: false,
   relationKindRead: () => undefined,
   defaultCollationRead: () => undefined,
   tableStatsRead: () => undefined,
   dateLiteral: (text: string) => `DATE '${text}'`,
   timestampLiteral: (text: string, zoned: boolean) =>
      zoned ? `TIMESTAMPTZ '${text}+00'` : `TIMESTAMP '${text}'`,
   nonFiniteWatermark: () => undefined,
   bytewiseWatermark: () => undefined,
});

/** A swap's DROP and RENAME between `begin` and `commit`, each terminated. */
export function swapStatements(
   swap: SwapNames,
   begin: string[],
   commit: string[],
   rollback: string | undefined,
): SwapStatements {
   const body = [
      ...(swap.prelude ?? []),
      `DROP TABLE IF EXISTS ${swap.quotedPhysical}`,
      `ALTER TABLE ${swap.quotedStaging} RENAME TO ${swap.renameTarget}`,
   ];
   return {
      sql: [...begin, ...body, ...commit].map((s) => `${s};`).join("\n"),
      rollback,
   };
}

/** A column of a result row, whatever case the driver reports it in; `key` is lower-case. */
export function field(row: Record<string, unknown>, key: string): unknown {
   if (key in row) return row[key];
   const k = Object.keys(row).find((x) => x.toLowerCase() === key);
   return k === undefined ? undefined : row[k];
}

/** A number from a catalog value, or null. */
export function catalogNumber(value: unknown): number | null {
   if (value === null || value === undefined || value === "") return null;
   const n = Number(value);
   return Number.isFinite(n) ? n : null;
}

/** An instant from a catalog value (a Date, a string, epoch milliseconds), or null. */
export function catalogInstant(value: unknown): string | null {
   if (value === null || value === undefined || value === "") return null;
   const date =
      value instanceof Date
         ? value
         : typeof value === "number" || /^\d+$/.test(String(value))
           ? new Date(Number(value))
           : new Date(String(value));
   return Number.isNaN(date.getTime()) ? null : date.toISOString();
}

/** Tables per catalog query: keeps an `IN (...)` list and its SQL bounded. */
const CATALOG_BATCH_SIZE = 100;

/** `items` in chunks of {@link CATALOG_BATCH_SIZE}. */
export function chunks<T>(items: readonly T[]): T[][] {
   const out: T[][] = [];
   for (let i = 0; i < items.length; i += CATALOG_BATCH_SIZE) {
      out.push(items.slice(i, i + CATALOG_BATCH_SIZE));
   }
   return out;
}

/** `items` grouped by `keyOf`, in first-seen order. */
function groupBy<T>(items: readonly T[], keyOf: (t: T) => string): T[][] {
   const groups = new Map<string, T[]>();
   for (const item of items) {
      const k = keyOf(item);
      const group = groups.get(k);
      if (group) group.push(item);
      else groups.set(k, [item]);
   }
   return [...groups.values()];
}

/**
 * `tables` grouped by the dataset or schema that holds each, those with
 * none left out, and chunked: one `INFORMATION_SCHEMA` read per chunk.
 */
export function perContainer(
   tables: readonly CatalogTable[],
): CatalogTable[][] {
   return groupBy(
      tables.filter((t) => t.parts.length >= 2),
      (t) => JSON.stringify(t.parts.slice(0, -1)),
   ).flatMap((group) => chunks(group));
}

/**
 * `information_schema.columns`' `data_type` as a full type: a decimal type
 * reported without its precision and scale (Snowflake's `NUMBER`, SQL
 * Server's `decimal`) gets them from their own columns.
 */
function informationSchemaType(row: Record<string, unknown>): string {
   const type = String(field(row, "data_type") ?? "").trim();
   const precision = field(row, "numeric_precision");
   const scale = field(row, "numeric_scale");
   if (
      /^(number|numeric|decimal)$/i.test(type) &&
      precision !== null &&
      precision !== undefined
   ) {
      return `${type}(${Number(precision)},${Number(scale ?? 0)})`;
   }
   return type;
}

/**
 * Whether a dialect folds an unquoted name (Snowflake to upper case): its
 * catalog stores every name exactly as the engine resolves it, unquoted
 * names folded and quoted ones as written, which is what each part already
 * is (`foldedTablePathParts` for a model's name, and a name Publisher wrote,
 * created quoted). Such a dialect may narrow an information_schema read only
 * on a plain equality of its name columns: Snowflake's `lower(table_name)`
 * scans every column of the database, which a large one times out on or
 * refuses as too much data.
 */
function foldsNames(dialect: string): boolean {
   return TablePath.foldUnquoted("aZ", dialect) !== "aZ";
}

/**
 * `column` names `value` in an information_schema read: by plain equality
 * where the dialect folds names ({@link foldsNames}), case-sensitive as the
 * engine resolves a quoted name; otherwise case-insensitively.
 */
function catalogNameEquals(
   row: DialectSql,
   column: string,
   value: string,
   dialect: string,
): string {
   const lit = row.literal(value, dialect);
   return foldsNames(dialect)
      ? `${column} = ${lit}`
      : `lower(${column}) = lower(${lit})`;
}

/** A catalog row's name is `value`, as {@link catalogNameEquals} matches it. */
function sameCatalogName(
   catalog: string,
   value: string,
   dialect: string,
): boolean {
   return foldsNames(dialect)
      ? catalog === value
      : catalog.toLowerCase() === value.toLowerCase();
}

/**
 * A native-type catalog read from `information_schema.columns`, for every
 * dialect but DuckDB, Postgres and BigQuery, an unknown one included.
 */
function informationSchemaCatalogRead(
   row: DialectSql,
   parts: string[],
   dialect: string,
): NativeTypeRead & { tableOf: (row: Record<string, unknown>) => string } {
   const table = parts[parts.length - 1];
   const schema = parts.length > 1 ? parts[parts.length - 2] : undefined;
   // A three-part name's catalog (Snowflake's or SQL Server's database,
   // Trino's or Databricks' catalog) holds its own `information_schema`;
   // unqualified, the view is the session's, where a table of the same
   // schema and name would be read instead.
   const catalog =
      parts.length > 2
         ? `${TablePath.render(parts.slice(0, -2), dialect)}.`
         : "";
   const schemaFilter = schema
      ? ` AND ${catalogNameEquals(row, "table_schema", schema, dialect)}`
      : row.unqualifiedSchemaFilter;
   return {
      sql:
         "SELECT table_catalog, table_schema, table_name, column_name, data_type" +
         row.informationSchemaPrecision +
         ` FROM ${catalog}information_schema.columns` +
         ` WHERE ${catalogNameEquals(row, "table_name", table, dialect)}` +
         schemaFilter +
         " ORDER BY ordinal_position",
      read: (r) => ({
         name: String(field(r, "column_name")),
         type: informationSchemaType(r),
      }),
      tableOf: (r) =>
         ["table_catalog", "table_schema", "table_name"]
            .map((k) => String(field(r, k)))
            .join("."),
   };
}

/**
 * A native-type catalog batch from `information_schema.columns`, for tables
 * in one catalog: the rows of every table asked, each matched back by its
 * schema and name as {@link informationSchemaCatalogRead} matches one.
 */
function informationSchemaBatch(
   row: DialectSql,
   batch: readonly CatalogTable[],
   dialect: string,
): CatalogBatch {
   const parts = batch[0].parts;
   const catalog =
      parts.length > 2
         ? `${TablePath.render(parts.slice(0, -2), dialect)}.`
         : "";
   const named = batch.map((t) => ({
      key: t.key,
      table: t.parts[t.parts.length - 1],
      schema: t.parts.length > 1 ? t.parts[t.parts.length - 2] : undefined,
   }));
   const equals = (column: string, value: string) =>
      catalogNameEquals(row, column, value, dialect);
   const same = (catalog: string, value: string) =>
      sameCatalogName(catalog, value, dialect);
   const condition = named
      .map(
         (t) =>
            `(${equals("table_name", t.table)}` +
            (t.schema !== undefined
               ? ` AND ${equals("table_schema", t.schema)}`
               : row.unqualifiedSchemaFilter) +
            ")",
      )
      .join(" OR ");
   return {
      sql:
         "SELECT table_catalog, table_schema, table_name, column_name, data_type" +
         row.informationSchemaPrecision +
         ` FROM ${catalog}information_schema.columns WHERE ${condition}` +
         " ORDER BY table_catalog, table_schema, table_name, ordinal_position",
      keys: batch.map((t) => t.key),
      columnsOf: (rows) => {
         const out = new Map<string, NativeColumn[] | "ambiguous">();
         for (const t of named) {
            const own = rows.filter(
               (r) =>
                  same(String(field(r, "table_name")), t.table) &&
                  (t.schema === undefined ||
                     same(String(field(r, "table_schema")), t.schema)),
            );
            if (own.length === 0) continue;
            const tables = new Set(
               own.map((r) =>
                  ["table_catalog", "table_schema", "table_name"]
                     .map((k) => String(field(r, k)))
                     .join("."),
               ),
            );
            out.set(
               t.key,
               tables.size > 1
                  ? "ambiguous"
                  : own.map((r) => ({
                       name: String(field(r, "column_name")),
                       type: informationSchemaType(r),
                    })),
            );
         }
         return out;
      },
   };
}

/**
 * The read of a stored table's column names and types from
 * `information_schema.columns` (Postgres, Snowflake), wrapped as a probe.
 * An unqualified name lives in the session's default schema, where the CTAS
 * created it. Not "any schema on the search path": two schemas can hold the
 * same table name. `perDatabase`: the view is per database (Snowflake), so a
 * database-qualified name probes that database's view; Postgres cannot cross
 * databases, so any leading segment is the current one by construction.
 */
export function informationSchemaColumnsProbe(
   row: DialectSql,
   segments: string[],
   dialect: string,
   alias: string,
   typeAlias: string,
   perDatabase: boolean,
): string {
   const table = segments[segments.length - 1];
   const schema =
      segments.length >= 2
         ? `'${row.escape(segments[segments.length - 2])}'`
         : "current_schema()";
   const infoSchema =
      perDatabase && segments.length >= 3
         ? `${quoteIdentifier(segments[segments.length - 3], dialect)}.information_schema.columns`
         : "information_schema.columns";
   return row.probeSelect(
      `SELECT column_name AS ${alias}, data_type AS ${typeAlias}
           FROM ${infoSchema}
           WHERE table_schema = ${schema}
             AND table_name = '${row.escape(table)}'
           ORDER BY ordinal_position`,
   );
}

/**
 * A lower-casing catalog's `information_schema.tables` for a name: a
 * three-part name's catalog's view, else the session's catalog's, which
 * answers bare (Databricks, Trino, Presto, which fold identifiers to lower
 * case).
 */
export function foldedTablesView(segments: string[], dialect: string): string {
   return segments.length === 3
      ? `${quoteIdentifier(segments[0], dialect)}.information_schema.tables`
      : "information_schema.tables";
}
