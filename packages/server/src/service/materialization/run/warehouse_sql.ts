// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The SQL text that differs by warehouse dialect, one family per section: the
 * string literal, the relation probe, the ownership probe and mark, the
 * incremental refresh's probes and its transaction around a delta, the
 * database swap's transaction, the native-type catalog read, the read cost
 * and the query tag.
 *
 * Each family dispatches to the dialect's row of the dialect port
 * (`service/dialects/sql/`, keyed by Malloy's `dialectName`), which holds
 * that dialect's text; `domain/dialect.ts` says whether a dialect can do
 * something, the row says how it is spelled. A dialect no row names gets the
 * unregistered row, which states each family's answer for it: a refusal (a
 * thrown error), a default spelling, or undefined. Text that is the same in
 * every dialect (but for quoting) stays with the statement that runs it;
 * identifiers are quoted by `quoting.ts`. Every statement is pinned, per
 * dialect, in `dialect_statements.golden.json`.
 */

import { sqlOf } from "../../dialects/sql";
import type {
   CatalogBatch,
   CatalogTable,
   CollationBatch,
   ColumnTypesRead,
   DefaultCollationRead,
   LiveCollationReads,
   NativeTypeRead,
   RelationKindRead,
   StatsRead,
   SwapNames,
   SwapStatements,
} from "../../dialects/sql/port";
import { field } from "../../dialects/sql/port";
import { snowflakeScriptingBlock } from "../../dialects/sql/snowflake";
import { fromSubselect, plainSubselect, type SqlSubselect } from "../subselect";
import {
   deltaPredicate,
   type DeltaBound,
   type DeltaRange,
} from "../domain/watermark";
import {
   quoteIdentifier,
   TablePath,
   UnquotableIdentifierError,
} from "../../core/quoting";
import { PG_COLLATION_IDENTITY } from "../domain/collation";
import { capabilitiesOf } from "../domain/dialect";

export { catalogInstant, catalogNumber, field } from "../../dialects/sql/port";
export type {
   CatalogBatch,
   CatalogTable,
   NativeColumn,
   StatsNumbers,
} from "../../dialects/sql/port";
export { BIGQUERY_COST_COLUMNS } from "../../dialects/sql/bigquery";
export {
   duckdbNameMatch,
   duckdbStorageEstimateRead,
} from "../../dialects/sql/duckdb";
export {
   snowflakeCostSQL,
   snowflakeScriptingBlock,
   snowflakeSetQueryTagStatement,
} from "../../dialects/sql/snowflake";

// ---------------------------------------------------------------------------
// String literals.
// ---------------------------------------------------------------------------

/**
 * A SQL string for `dialect`, as the marks and their probes write one: the
 * one owner's literal (`quoting.ts`'s `sqlString`; on MySQL an expression
 * when the value holds a backslash), except Databricks, which keeps main's
 * literal form, a backslash-escaped quote.
 */
export function sqlString(value: string, dialect: string): string {
   return sqlOf(dialect).literal(value, dialect);
}

// ---------------------------------------------------------------------------
// The ownership probe and mark.
// ---------------------------------------------------------------------------

/**
 * A query answering what holds the name `segments` names: one row per
 * relation, with `kind` (`VIEW`, or anything else for a table) and `comment`.
 * The shared relation probe (the row's `relationProbe`, which refuses an
 * unknown dialect), plus MySQL, and Presto with no comments (a Presto table
 * is never read as marked, only as this package's by its records). Each row
 * names, besides `kind` and `comment`, where the relation actually is, as
 * the warehouse's own catalog spells it: `location_database` (absent on
 * MySQL), `location_schema` and `location_name`, whatever schema search or
 * default the name resolved through; an ownership mark names the location
 * it was written at (relationLocationOf).
 */
export function ownedTableProbeSql(
   segments: string[],
   dialect: string,
): string {
   return sqlOf(dialect).ownedTableProbe(segments, dialect);
}

/**
 * The DDL that sets the comment of the table `segments` names to `comment`.
 * An unknown dialect gets `COMMENT ON TABLE`.
 */
export function tableCommentSql(
   segments: string[],
   comment: string,
   dialect: string,
): string {
   const table = TablePath.render(segments, dialect);
   const literal = sqlString(comment, dialect);
   return sqlOf(dialect).tableComment(
      segments,
      comment,
      dialect,
      table,
      literal,
   );
}

// ---------------------------------------------------------------------------
// The incremental refresh: its probes and the transaction around a delta.
// ---------------------------------------------------------------------------

/**
 * Wrap a probe SELECT so the dialect's driver hands back named columns.
 *
 * Postgres only: `PostgresConnection` rewrites every `runSQL` row as
 * `rows[i].row` (Malloy queries project one `row` JSON column), so a plain
 * `SELECT max(x) AS m` comes back as `[undefined]`. Wrapping in `row_to_json`
 * supplies that column. Every other dialect, an unknown one included, takes
 * the SELECT as it is. Pinned in incremental_apply.spec.ts.
 *
 * The argument is `__p.*`, not `__p`: a bare `__p` names a column called
 * `__p` when the SELECT has one, and `__p.*` is always the whole row.
 */
export function probeSelect(dialect: string, innerSelect: string): string {
   return sqlOf(dialect).probeSelect(innerSelect);
}

/**
 * The statements the driver tries, in order, for a raw-SQL request. The last
 * is always the caller's statement as sent. The controller moves to the next
 * only when Postgres rejects the text before running it, so the statement
 * runs once.
 *
 * Malloy's Postgres driver returns each row's `row` column, because its
 * compiled queries project one JSON column, so a caller's plain SELECT came
 * back as rows of `undefined` (and the streaming byte count failed on them,
 * answering 502). Wrapping the statement in `row_to_json` supplies that
 * column. Trailing semicolons are dropped, and the statement sits on its own
 * lines so a trailing `--` comment cannot swallow the closing parenthesis.
 * There are two wrappers, tried in this order:
 *
 * 1. A subquery ({@link probeSelect}), for a statement that starts with
 *    SELECT, WITH, VALUES or TABLE.
 * 2. A top-level CTE, for a statement that starts with WITH, INSERT, UPDATE,
 *    DELETE or MERGE and says RETURNING somewhere. A subquery cannot hold a
 *    statement that writes, but a top-level CTE can, and it returns the
 *    RETURNING rows. Without a RETURNING clause Postgres refuses it before
 *    anything runs (0A000), so the text check only saves a round trip.
 *
 * Any other statement (CREATE, a plain INSERT, SET, ...) is tried only as
 * sent: it returns no rows, so it answers 200 with
 * none, where wrapped it would be a syntax error. Other dialects try every
 * statement only as sent.
 *
 * A wrapped statement's rows go through {@link wrappedRows}.
 */
export function driverStatements(dialect: string, sql: string): string[] {
   return sqlOf(dialect).driverStatements(sql);
}

/**
 * The rows of a statement {@link driverStatements} wrapped, as the caller
 * reads them. A statement whose only column is `row` gets that column's value
 * per row, which is what Malloy's Postgres driver returned for it before the
 * wrapper. Malloy-compiled SQL projects exactly that one column, and a
 * `publisher` proxy connection sends it here and reads the answer as the
 * remote driver's rows. Every other statement gets its rows as they are.
 *
 * A caller who wants a lone `row` column back as a column names it anything
 * else. Every row of one result has the same columns (`row_to_json` keeps
 * null ones), so the rule cannot split a result.
 */
export function wrappedRows<T extends { rows: unknown[] }>(result: T): T {
   const loneRow = (row: unknown): row is { row: unknown } =>
      typeof row === "object" &&
      row !== null &&
      !Array.isArray(row) &&
      Object.keys(row).length === 1 &&
      "row" in row;
   if (result.rows.length === 0 || !result.rows.every(loneRow)) return result;
   return {
      ...result,
      rows: result.rows.map((r) => (r as { row: unknown }).row),
   };
}

/**
 * The read of the server's version number as `version_num`, wrapped as a
 * probe ({@link probeSelect}), for a dialect a version gates a statement on
 * (`mergeGatedByServerVersion`: Postgres's MERGE, a syntax error before
 * Postgres 15); undefined for any other.
 */
export function serverVersionSql(dialect: string): string | undefined {
   return sqlOf(dialect).serverVersion();
}

/**
 * `sql` bounded to `timeoutMs` on the warehouse itself, for a read that may be
 * given up on (the late-row check): Postgres takes a transaction-local
 * `statement_timeout` (`set_config(…, true)`) in the same simple-protocol
 * call, which holds for that call's implicit transaction alone, because
 * Malloy's Postgres connection cannot cancel a statement in flight; a
 * stricter timeout the session already has is kept. Every other dialect takes `sql` as it
 * is: BigQuery, Snowflake and DuckDB cancel through the run options' abort
 * signal.
 */
export function withStatementTimeout(
   dialect: string,
   sql: string,
   timeoutMs: number,
): string {
   const ms = Math.max(1, Math.round(timeoutMs));
   return sqlOf(dialect).withStatementTimeout(sql, ms);
}

/**
 * A date or timestamp watermark expression as TEXT the bound parser reads
 * (`canonicalBoundValue` in incremental_apply.ts): `YYYY-MM-DD` for a date,
 * `YYYY-MM-DD HH:MM:SS[.f]` in UTC for a timestamp, with no offset or a zero
 * one.
 *
 * Text, not the driver's own value, because drivers disagree about a
 * timestamp: node-postgres hands back a zone-naive one as a Date in the
 * PROCESS's zone, which off UTC would move the bound by hours. Every
 * incremental session is pinned to UTC, so a zoned timestamp's text is UTC.
 * Postgres and Snowflake spell an explicit format, because a cast follows the
 * session's `DateStyle` (Postgres) or the account's `TIMESTAMP_OUTPUT_FORMAT`
 * (Snowflake), which a connection's setup may change; Snowflake converts
 * first, because a `TIMESTAMP_TZ` prints in the offset it was stored with. A
 * dialect with no incremental refresh takes the standard cast.
 */
export function watermarkTextSql(
   dialect: string,
   malloyType: "date" | "timestamp",
   expression: string,
): string {
   return sqlOf(dialect).watermarkText(malloyType, expression);
}

/**
 * A number bound's exact decimal `text` (checked by the caller) as a literal
 * `dialect` reads exactly. A bare literal everywhere but BigQuery. There a
 * bare integer literal is an INT64, invalid past 2^63, and a bare decimal a
 * FLOAT64, which rounds one with more digits than a double holds: such a
 * bound, read from a NUMERIC or BIGNUMERIC column, is spelled as the
 * narrower of the two that holds it. Everything a bare literal already
 * carried exactly stays bare.
 */
export function numberLiteralSql(text: string, dialect?: string): string {
   return sqlOf(dialect).numberLiteral(text);
}

/**
 * A number watermark expression as TEXT, the warehouse's own spelling, read
 * beside the driver's value (`numberFrontier` in incremental_apply.ts keeps
 * whichever is exact). For a fixed-point column the text is: a driver may
 * hand a BIGINT or DECIMAL back as a JS number, which rounds past 2^53
 * (9007199254740993 reads as …992). For a float the driver's double is.
 */
export function numberTextSql(dialect: string, expression: string): string {
   return sqlOf(dialect).numberText(expression);
}

/**
 * The query reading the column names, in ordinal order, of the table whose
 * decoded path is `segments` (one row per column, `column_name`). Undefined
 * when the name gives no container to read the catalog in: every dialect but
 * DuckDB, Postgres and Snowflake (an unknown one included) is read as
 * BigQuery, whose INFORMATION_SCHEMA is per-dataset.
 */
export function targetColumnsProbeSql(
   dialect: string,
   segments: string[],
): string | undefined {
   const alias = quoteIdentifier("column_name", dialect);
   // Each column's type as the catalog spells it, which a delta's own types
   // are compared with (domain/lossless_widening.ts).
   const typeAlias = quoteIdentifier("column_type", dialect);
   return sqlOf(dialect).targetColumnsProbe(
      segments,
      dialect,
      alias,
      typeAlias,
   );
}

/**
 * The read of each of `columns` of `sql`'s rows with its type, without
 * reading a row, spelled as targetColumnsProbeSql reads a stored column's,
 * or undefined for a dialect it is not read on.
 *
 * Postgres: `pg_typeof` of each column of an empty read, joined to one row so
 * there is a row to type; a domain reads as its base type. Its `regtype`
 * text is `information_schema`'s `data_type` for every number type
 * (`integer`, `bigint`, `real`, `double precision`, `numeric`).
 *
 * DuckDB (MotherDuck too): `DESCRIBE` of the query, which binds it and runs
 * nothing, spelled as `duckdb_columns()` spells a stored column.
 *
 * Not read elsewhere. BigQuery has one integer and one float type, so
 * neither widens; Snowflake's types are not read without running the query.
 */
export function deltaColumnTypesSql(
   dialect: string,
   sql: string,
   columns: readonly string[],
): ColumnTypesRead | undefined {
   if (columns.length === 0) return undefined;
   return sqlOf(dialect).deltaColumnTypes(sql, columns, dialect);
}

/**
 * A transaction's keywords. BigQuery spells them out; every other dialect, an
 * unknown one included, takes the bare `BEGIN`, `COMMIT` and `ROLLBACK`.
 */
export function transactionKeywords(dialect: string): {
   begin: string;
   commit: string;
   rollback: string;
} {
   return sqlOf(dialect).transactionKeywords;
}

/**
 * Whether `dialect` runs a transaction as one scripting block whose rollback
 * is its own EXCEPTION handler (Snowflake), rather than a BEGIN, the
 * statements and a COMMIT the caller rolls back on failure.
 */
export function transactsInScriptingBlock(dialect: string): boolean {
   return sqlOf(dialect).transactsInScriptingBlock;
}

/**
 * A condition true for a row where `failing` is false or NULL, which fails
 * the statement with `message` (plain text, no quote) where `failing` is
 * true, or undefined on a dialect where that is not proven.
 *
 * DuckDB raises it with its `error()`, BigQuery with its `ERROR()`, both
 * evaluated per row inside the CASE branch (BigQuery's documented runtime
 * error). Postgres has none, so the message is cast to an integer, which
 * fails quoting it; the cast is of a CASE over a row's value, never a
 * constant, so the planner does not raise it while planning. Postgres and
 * DuckDB are executed against the engine in incremental_dml_semantics.spec.ts
 * and the component specs; BigQuery's text is pinned. Snowflake has no
 * runtime error function, and a cast there might be folded while planning
 * and fail every statement, so it gets no guard (see mergeKeyGuard).
 */
export function passesUnless(
   dialect: string,
   failing: string,
   message: string,
): string | undefined {
   return sqlOf(dialect).passesUnless(failing, `'${message}'`);
}

/**
 * A delta's statements as one transaction: a Snowflake Scripting block on
 * Snowflake (one statement per call, each possibly on a different pooled
 * session), otherwise the statements between {@link transactionKeywords}'
 * BEGIN and COMMIT.
 */
export function inOneTransaction(dialect: string, body: string[]): string[] {
   if (transactsInScriptingBlock(dialect)) {
      return [snowflakeScriptingBlock(body)];
   }
   const transaction = transactionKeywords(dialect);
   return [transaction.begin, ...body, transaction.commit];
}

// ---------------------------------------------------------------------------
// The database swap's transaction.
// ---------------------------------------------------------------------------

/**
 * The transactional swap of `staging` onto `physical` (quoted paths and the
 * rename target already spelled for the dialect), as ONE driver call's text,
 * and the rollback to send as its own call after a failure, if any.
 *
 * - Postgres: no BEGIN/COMMIT in the text. The simple query protocol runs a
 *   multi-statement string as one implicit transaction, which a failure rolls
 *   back and ends, so there is no rollback to send.
 * - DuckDB (and any other dialect asked): bracketed by BEGIN TRANSACTION and
 *   COMMIT, with a ROLLBACK after a failure.
 */
export function transactionalSwapSql(
   dialect: string,
   swap: SwapNames,
): SwapStatements {
   return sqlOf(dialect).transactionalSwap(swap);
}

// ---------------------------------------------------------------------------
// The native-type catalog read.
// ---------------------------------------------------------------------------

/**
 * A table name's parts as the manifest reads them, so a quoted path finds the
 * table its build wrote. A name the manifest cannot parse keeps its plain
 * `.` split; every part is quoted either way.
 */
function catalogPathParts(name: string, dialect: string): string[] {
   try {
      return TablePath.manifestParts(name, dialect);
   } catch (error) {
      if (error instanceof UnquotableIdentifierError) return name.split(".");
      throw error;
   }
}

/**
 * The catalog query for a table's columns, how to read its rows, and, for a
 * read that can match more than one table, which table a row describes.
 * DuckDB's `DESCRIBE`, Postgres's `format_type`, and
 * `information_schema.columns` for the rest, an unknown dialect included.
 * Undefined for an unqualified BigQuery name, which has no dataset to read.
 */
export function nativeTypeCatalogRead(
   /** The table's path, unquoted and dot-separated, or its parts. */
   physicalTableName: string | readonly string[],
   dialect: string,
): NativeTypeRead | undefined {
   const parts =
      typeof physicalTableName === "string"
         ? catalogPathParts(physicalTableName, dialect)
         : [...physicalTableName];
   const quoted = TablePath.render(parts, dialect);
   return sqlOf(dialect).nativeTypeCatalogRead(parts, dialect, quoted);
}

/**
 * The statement that reads the columns, with their native types, of any
 * relation a model names (a table, a DuckDB file or URL), as Malloy reads
 * its schema: `DESCRIBE SELECT * FROM <path>`, its rows' `column_name` and
 * `column_type`. `path` is the model's table path, canonical SQL. Undefined
 * on a dialect whose catalog is read instead.
 */
export function relationDescribeSQL(
   path: string,
   dialect: string,
): string | undefined {
   return sqlOf(dialect).relationDescribe(path);
}

/**
 * The catalog queries that read several tables' columns with their
 * warehouse types, as few as the dialect allows: one per schema or dataset
 * (`information_schema.columns ... table_name IN (...)` and the like), one
 * for every Postgres table, and DuckDB's in-process `DESCRIBE` per table.
 * Each literal is escaped for the dialect ({@link sqlString}) and each
 * identifier quoted ({@link TablePath.render}). A table the dialect cannot read
 * (an unqualified BigQuery name) is in no batch.
 *
 * The same reads, row for row, as {@link nativeTypeCatalogRead}'s.
 */
export function nativeTypeCatalogBatches(
   tables: readonly CatalogTable[],
   dialect: string,
): CatalogBatch[] {
   return sqlOf(dialect).nativeTypeCatalogBatches(tables, dialect);
}

// ---------------------------------------------------------------------------
// Column collations.
// ---------------------------------------------------------------------------

/**
 * The catalog queries that read tables' column collations, where the
 * engine's catalog says (`domain/collation.ts` for the identities): one for
 * every Postgres table (`pg_attribute.attcollation`), one per BigQuery
 * dataset (`INFORMATION_SCHEMA.COLUMNS.collation_name`), and DuckDB's table
 * definition per table (`duckdb_tables().sql`, since its catalog lists no
 * column collation). No other dialect's collations are read: a string
 * column there records no collation, which compares `none`.
 *
 * The same reads at build (the column contract's capture) and at bind (the
 * contract's check), so a table straight out of a build reads as it was
 * recorded.
 */
export function collationCatalogBatches(
   tables: readonly CatalogTable[],
   dialect: string,
): CollationBatch[] {
   return sqlOf(dialect).collationCatalogBatches(tables, dialect);
}

/**
 * The reads that judge how each of `columns` compares where live reads
 * `sql` (a build's own warehouse SQL), without running it: on Postgres,
 * `pg_collation_for` of each column under `WHERE false`, one statement; on
 * DuckDB, the instance's `default_collation` and the definitions that name
 * a `COLLATE`, instance-wide as the serve side reads a DuckDB source.
 * Undefined for a dialect whose source collation is not read here: its
 * strings compare unknown. `judge` takes each statement's rows, in order.
 */
export function liveCollationReads(
   dialect: string,
   sql: string,
   columns: readonly string[],
): LiveCollationReads | undefined {
   return sqlOf(dialect).liveCollationReads(sql, columns, dialect);
}

/**
 * The collation identity each of `columns` of `sql` would hold in a table a
 * `CREATE TABLE AS` of it wrote in the same database, read without running
 * it (`WHERE false`): the identity a read of that table's catalog gives
 * (`PG_COLLATION_IDENTITY`), since the statement keeps each column's
 * collation. Null for a column with no collation. Undefined for a dialect
 * whose table collations are not read off a statement this way (DuckDB's
 * read from a table's definition, where a column with no `COLLATE` is
 * binary).
 */
export function builtCollationIdentityReads(
   dialect: string,
   sql: string,
   columns: readonly string[],
):
   | {
        statement: string;
        identities(
           row: Record<string, unknown> | undefined,
        ): Map<string, string | null>;
     }
   | undefined {
   // Postgres's, the one engine whose collations are per column.
   if (
      capabilitiesOf(dialect).stringCollation !== "column" ||
      columns.length === 0
   ) {
      return undefined;
   }
   const select = columns
      .map(
         (c, i) =>
            `(SELECT ${PG_COLLATION_IDENTITY} FROM pg_collation c, pg_database d ` +
            `WHERE c.oid = (pg_collation_for((SELECT b.${quoteIdentifier(c, dialect)} FROM (${sql}) b WHERE false)))::regcollation ` +
            `AND d.datname = current_database()) AS c${i}`,
      )
      .join(", ");
   return {
      statement: `SELECT row_to_json(x) AS row FROM (SELECT ${select}) x`,
      identities: (row) =>
         new Map(
            columns.map((c, i) => {
               const id = row ? field(row, `c${i}`) : undefined;
               return [c, typeof id === "string" ? id : null];
            }),
         ),
   };
}

/**
 * Whether {@link describedNativeTypeReads} reads a dialect's native types: a
 * connector that describes without running (`describesWithoutRunning`) and
 * whose statement for it is written here (the DuckDB and Postgres catalog
 * families; BigQuery's dry run names Malloy's types only).
 */
export function readsDescribedNativeTypes(dialect: string): boolean {
   const capabilities = capabilitiesOf(dialect);
   return (
      capabilities.describesWithoutRunning &&
      (capabilities.containerCatalog === "duckdb_schemas" ||
         capabilities.containerCatalog === "pg_namespace")
   );
}

/**
 * The native type of each of `columns` of `sql` as the warehouse types the
 * statement's output, read without running it or creating anything: DuckDB
 * describes the SELECT (`DESCRIBE`, planned, never executed); Postgres types
 * each column of one all-NULL row joined to the SELECT under `WHERE false`
 * (`pg_typeof`, which names a type without its modifier: `numeric`, never
 * `numeric(10,2)`). Undefined elsewhere. What a simulated table's columns
 * hold, with the precision Malloy's types lose (a decimal, a float4).
 */
export function describedNativeTypeReads(
   dialect: string,
   sql: string,
   columns: readonly string[],
):
   | {
        statement: string;
        typesOf(rows: Record<string, unknown>[]): Map<string, string>;
     }
   | undefined {
   if (!readsDescribedNativeTypes(dialect)) return undefined;
   const catalog = capabilitiesOf(dialect).containerCatalog;
   if (catalog === "duckdb_schemas") {
      return {
         statement: `DESCRIBE SELECT * ${fromSubselect(sql, "s")}`,
         typesOf: (rows) =>
            new Map(
               rows.flatMap((r) => {
                  const name = field(r, "column_name");
                  const type = field(r, "column_type");
                  return typeof name === "string" && typeof type === "string"
                     ? [[name, type] as [string, string]]
                     : [];
               }),
            ),
      };
   }
   if (catalog !== "pg_namespace" || columns.length === 0) return undefined;
   const select = columns
      .map(
         (c, i) => `pg_typeof(b.${quoteIdentifier(c, dialect)})::text AS c${i}`,
      )
      .join(", ");
   return {
      statement: probeSelect(
         dialect,
         `SELECT ${select} FROM (SELECT 1) AS one LEFT JOIN (SELECT * ${fromSubselect(sql, "s")} WHERE false) AS b ON true`,
      ),
      typesOf: ([row]) =>
         new Map(
            columns.flatMap((c, i) => {
               const type = row ? field(row, `c${i}`) : undefined;
               return typeof type === "string"
                  ? [[c, type] as [string, string]]
                  : [];
            }),
         ),
   };
}

// ---------------------------------------------------------------------------
// The connection resource's table metadata: relation kind, default
// collation and stats.
// ---------------------------------------------------------------------------

/**
 * Whether a dialect's table metadata is read (where it is not, the
 * connection resource answers `unsupported`): Postgres, BigQuery, DuckDB
 * (MotherDuck and DuckLake with it) and Snowflake.
 */
export function readsTableMetadata(dialect: string): boolean {
   return sqlOf(dialect).readsTableMetadata;
}

/**
 * Whether a dialect's connections run on DuckDB, whose locked instances
 * refuse caller SQL that names an introspection relation, a DuckLake
 * metadata catalog or an attached system schema: a metadata read's table is
 * held to that same refusal before Publisher reads it as its own.
 */
export function readsThroughDuckDBGate(dialect: string): boolean {
   return sqlOf(dialect).readsThroughDuckDBGate;
}

/**
 * The statement that says what the relation `parts` names is, or undefined
 * where the dialect's metadata reads judge it themselves. Postgres reads
 * `pg_class.relkind`. DuckDB answers only for a table or view its catalog
 * lists as its own (not internal), so a path no catalog lists, a file a
 * replacement scan would read, or one of DuckDB's system relations, is not
 * found rather than read.
 */
export function relationKindRead(
   dialect: string,
   parts: readonly string[],
): RelationKindRead | undefined {
   return sqlOf(dialect).relationKindRead(parts, dialect);
}

/**
 * Where the default collation of the table `parts` names is read: from the
 * table's own collation read (`fromCollations`, DuckDB's session setting,
 * which {@link collationCatalogBatches} reads beside it), from a statement
 * of its own, or undefined when it is not read. Postgres reads the
 * database's default; BigQuery the table's `default_collation_name` (which
 * it took from its dataset), from the dataset's own `INFORMATION_SCHEMA`,
 * which an account scoped to that dataset may read; a table with none reads
 * binary.
 */
export function defaultCollationRead(
   dialect: string,
   parts: readonly string[],
): DefaultCollationRead {
   return sqlOf(dialect).defaultCollationRead(parts, dialect);
}

/**
 * The statement that reads the stats of the table `parts` names (its parts
 * as the warehouse's catalog stores them), or undefined when its dialect's
 * are not read or its name gives nothing to read (an unqualified BigQuery
 * name). Each literal is escaped ({@link sqlString}) and each identifier
 * quoted ({@link TablePath.render}). Every statement reads the catalog, but
 * DuckDB's, which counts: its catalog keeps an estimate, not a count.
 */
export function tableStatsRead(
   dialect: string,
   parts: readonly string[],
): StatsRead | undefined {
   const quoted = TablePath.render(parts, dialect);
   return sqlOf(dialect).tableStatsRead(parts, dialect, quoted);
}

// ---------------------------------------------------------------------------
// An incremental extract's delta bound (domain/watermark.ts)
// ---------------------------------------------------------------------------

const MARK_NUMBER = /^-?\d+(\.\d+)?([eE][-+]?\d+)?$/;
const MARK_DATE = /^\d{4}-\d{2}-\d{2}$/;
const MARK_TIMESTAMP = /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(\.\d{1,9})?$/;

/**
 * An extract's high-water mark `text` (as `markSql` writes it) as a literal
 * of Malloy type `type` in `dialect`: a `timestamptz` as an explicit UTC
 * instant in the dialect's syntax, so no session zone decides it; a naive
 * `timestamp` naive; a number from its exact text; a string escaped as the
 * dialect reads it. `originType`, the column's own type when the plan has
 * it, decides a civil datetime's literal: BigQuery's DATETIME takes
 * `DATETIME '…'`, which its TIMESTAMP literal is not comparable with. Throws
 * when the text is not what the mark's type writes, rather than paste it.
 */
export function watermarkLiteralSql(
   type: string,
   text: string,
   dialect: string,
   originType?: string,
): string {
   if (type === "timestamp" && originType === "datetime") {
      if (!MARK_TIMESTAMP.test(text)) {
         throw new Error(`not a timestamp mark: ${text}`);
      }
      return `DATETIME '${text}'`;
   }
   switch (type) {
      case "date":
         if (!MARK_DATE.test(text)) throw new Error(`not a date mark: ${text}`);
         return sqlOf(dialect).dateLiteral(text);
      case "timestamp":
      case "timestamptz":
         if (!MARK_TIMESTAMP.test(text)) {
            throw new Error(`not a timestamp mark: ${text}`);
         }
         return sqlOf(dialect).timestampLiteral(text, type === "timestamptz");
      case "number":
         if (!MARK_NUMBER.test(text)) {
            throw new Error(`not a number mark: ${text}`);
         }
         // Exact in the dialect: a BigQuery mark past INT64, or one a
         // FLOAT64 does not hold exactly, is a NUMERIC literal.
         return numberLiteralSql(text, dialect);
      default:
         return sqlString(text, dialect);
   }
}

/**
 * The predicate, in `dialect`, for a watermark `column` (quoted) of Malloy
 * type `type` that no mark bounds: NaN or ±Infinity, a number's or a
 * date's or timestamp's. Such a row is in every delta, as a NULL is.
 * Undefined where the type holds no such value in the dialect.
 */
export function nonFiniteWatermarkSql(
   type: string,
   column: string,
   dialect: string,
): string | undefined {
   const numeric = type === "number";
   const temporal =
      type === "date" || type === "timestamp" || type === "timestamptz";
   if (!numeric && !temporal) return undefined;
   return sqlOf(dialect).nonFiniteWatermark(column, numeric);
}

/**
 * A string watermark `column` (quoted) as `dialect` compares it bytewise,
 * whatever its collation: the copy compares bytewise, so the origin's delta
 * must bound the same rows. Undefined where a comparison cannot be forced
 * bytewise, where a string watermark is refused at load
 * (domain/dialect.ts, `bytewiseStringCompare`).
 */
export function bytewiseWatermarkSql(
   column: string,
   dialect: string,
): string | undefined {
   return sqlOf(dialect).bytewiseWatermark(column);
}

/**
 * The rows of `selectSQL` (in `dialect`) an extract's delta reads: those
 * inside `range` on `column`, and every one whose watermark no range
 * bounds (domain/watermark.ts, `deltaPredicate`). With no range (every
 * stored watermark NULL), every row. Nested by the dialect's `subselect`
 * (subselect.ts), so a trailing `--` comment or `;` in the extract's SQL
 * cannot break it, and a dialect that hoists a WITH can.
 */
export function extractDeltaSql(
   selectSQL: string,
   quotedColumn: string,
   range: DeltaRange | undefined,
   bound: DeltaBound = {},
   subselect: SqlSubselect = plainSubselect,
): string {
   if (range === undefined) return selectSQL;
   const nested = subselect(selectSQL, "__d");
   return `${nested.with}SELECT * ${nested.from} WHERE ${deltaPredicate(quotedColumn, range, bound)}`;
}
