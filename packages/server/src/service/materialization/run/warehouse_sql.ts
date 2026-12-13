// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The SQL text that differs by warehouse dialect, one family per section: the
 * string literal, the relation probe, the ownership probe and mark, the
 * incremental refresh's probes and its transaction around a delta, the
 * database swap's transaction, the native-type catalog read, the read cost
 * and the query tag.
 *
 * The other half of the dialect table: `domain/dialect.ts` says whether a
 * dialect can do something, this module says how it is spelled. Text that is
 * the same in every dialect (but for quoting) stays with the statement that
 * runs it; identifiers are quoted by `quoting.ts`.
 *
 * Pure: SQL text in, SQL text out. Each function takes the connection's own
 * `dialectName` and narrows it once to a registered dialect
 * (`registeredDialect`), so its switch names every registered dialect, and a
 * dialect the table does not name takes the switch's `default`, which states
 * that family's answer for it: a refusal (a thrown error), a default spelling,
 * or undefined. Every statement is pinned, per dialect, in
 * `dialect_statements.golden.json`.
 */

import { DUCKDB } from "../../dialects/duckdb";
import { type RelationKind, relationKindWords } from "../../dialects/types";
import { MOTHERDUCK } from "../../dialects/motherduck";
import { fromSubselect, plainSubselect, type SqlSubselect } from "../subselect";
import { SQLSERVER } from "../../dialects/sqlserver";
import {
   deltaPredicate,
   type DeltaBound,
   type DeltaRange,
} from "../domain/watermark";
import {
   duckdbLiteral,
   quoteIdentifier,
   sqlString as dialectString,
   sqlStringConstant,
   TablePath,
   UnquotableIdentifierError,
} from "../../quoting";
import {
   bigqueryColumnCollation,
   type Collation,
   DUCKDB_COLLATE_DEFINITIONS,
   duckdbDefaultCollation,
   duckdbTableCollations,
   PG_COLLATION_COLUMNS,
   PG_COLLATION_IDENTITY,
   PG_DEFAULT_COLLATION_FROM,
   postgresColumnCollation,
   postgresJudged,
   type TableCollations,
} from "../domain/collation";
import {
   capabilitiesOf,
   registeredDialect,
   type DialectName,
} from "../domain/dialect";

/**
 * The `default` of a switch over a registered dialect, where `knownDialect` is
 * a dialect the table does not name. It takes `undefined` only, so the switch
 * compiles only while every registered dialect has a case of its own.
 */
function unregistered(knownDialect: undefined): void {
   void knownDialect;
}

// ---------------------------------------------------------------------------
// String literals.
// ---------------------------------------------------------------------------

/**
 * A SQL string for `dialect`, as the marks and their probes write one: a
 * literal, except a MySQL value holding a backslash, which is an expression
 * (see {@link mysqlString}). Databricks keeps main's literal form, a
 * backslash-escaped quote; every other dialect takes the one owner's
 * literal ({@link dialectString}).
 */
export function sqlString(value: string, dialect: string): string {
   switch (registeredDialect(dialect)) {
      case "mysql":
         return mysqlString(value);
      case "databricks":
         // MALLOY-GAP(unfiled): Dialect.sqlLiteralString in a form Publisher's bounded statement reader reads the same way
         return `'${value.replace(/\\/g, "\\\\").replace(/'/g, "\\'")}'`;
      default:
         return dialectString(value, dialect);
   }
}

/**
 * Escape a string for a single-quoted SQL literal, as the incremental
 * refresh writes one (its bounds and its target-column probe).
 *
 * Snowflake and BigQuery read `\` in a single-quoted string as an escape
 * character, so a backslash must be doubled there or a value ending in one
 * swallows the closing quote; Postgres (standard_conforming_strings, its
 * default) reads a doubled backslash as two characters. A quote is doubled
 * everywhere except BigQuery, which has no `''` escape (adjacent literals are a
 * syntax error) and takes `\'`; its backslashes are escaped first so they
 * cannot pair with that escape.
 */
// MALLOY-GAP(unfiled): Dialect.sqlLiteralString in a form Publisher's bounded statement reader reads the same way
export function escapeSqlString(value: string, dialect?: string): string {
   const knownDialect = registeredDialect(dialect);
   switch (knownDialect) {
      case "standardsql":
         return bigQueryNewlines(
            value.replace(/\\/g, "\\\\").replace(/'/g, "\\'"),
         );
      case "snowflake":
         return value.replace(/'/g, "''").replace(/\\/g, "\\\\");
      default:
         return value.replace(/'/g, "''");
   }
}

/**
 * A BigQuery string body with its line breaks escaped (`\n`, `\r`), which a
 * quoted BigQuery string cannot hold raw. Its backslashes are escaped first.
 */
function bigQueryNewlines(escaped: string): string {
   return escaped.replace(/\n/g, "\\n").replace(/\r/g, "\\r");
}

/**
 * A MySQL string that reads the same whatever the session's sql_mode. MySQL
 * reads `\` as an escape unless NO_BACKSLASH_ESCAPES is set, so no one
 * spelling of a backslash in a literal is right in both modes: `'a\\b'` is
 * `a\b` in one and `a\\b` in the other, and a probe written that way misses
 * the table it is looking for. A value holding one is therefore written as
 * `CONCAT('a', CHAR(92 USING utf8mb4), 'b')`, an expression, whose pieces hold
 * no backslash; any other value is a plain literal with its quotes doubled,
 * which both modes read alike.
 */
function mysqlString(value: string): string {
   if (!value.includes("\\")) return doubledQuoteString(value);
   const pieces = value.split("\\").map(doubledQuoteString);
   return `CONCAT(${pieces.join(", CHAR(92 USING utf8mb4), ")})`;
}

/** A SQL string literal with its single quotes doubled, in any dialect. */
function doubledQuoteString(value: string): string {
   return `'${value.replace(/'/g, "''")}'`;
}

/** A column of a result row, whatever case the driver reports it in; `key` is lower-case. */
export function field(row: Record<string, unknown>, key: string): unknown {
   if (key in row) return row[key];
   const k = Object.keys(row).find((x) => x.toLowerCase() === key);
   return k === undefined ? undefined : row[k];
}

// ---------------------------------------------------------------------------
// The relation probe.
// ---------------------------------------------------------------------------

/** Thrown when a dialect or a name shape cannot be probed. */
class RelationProbeUnsupportedError extends Error {}

function quotedPath(segments: string[], dialect: DialectName): string {
   return TablePath.render(segments, dialect);
}

/**
 * A query answering what holds the name `segments` names: no row when
 * nothing does, otherwise one row per relation with `kind` (`VIEW` for a
 * view, anything else for a table), `comment` (its comment, or null) and
 * where the relation actually is, as the warehouse's own catalog spells it:
 * `location_database` (absent on MySQL), `location_schema` and
 * `location_name`, whatever schema search or default the name resolved
 * through. table_ownership.ts reads the answer; an ownership mark names the
 * location it was written at (relationLocationOf). Refuses an unknown dialect.
 */
export function relationProbeSql(segments: string[], dialect: string): string {
   const lit = (v: string) => sqlString(v, dialect);
   const name = segments[segments.length - 1];
   const knownDialect = registeredDialect(dialect);
   switch (knownDialect) {
      case "duckdb": {
         const match = (column: string) => duckdbNameMatch(segments, column);
         return (
            `SELECT 'VIEW' AS kind, comment, database_name AS location_database, schema_name AS location_schema, view_name AS location_name ` +
            `FROM duckdb_views() WHERE NOT internal AND ${match("view_name")} ` +
            `UNION ALL SELECT 'TABLE' AS kind, comment, database_name AS location_database, schema_name AS location_schema, table_name AS location_name ` +
            `FROM duckdb_tables() WHERE ${match("table_name")}`
         );
      }
      case "postgres":
         // to_regclass resolves the quoted path as the DDL would, search path
         // included, and answers NULL (no row here) when nothing holds it.
         // Wrapped in row_to_json: Malloy's Postgres runSQL returns each row's
         // one `row` column, so a plain select would come back as nulls.
         return (
            `SELECT row_to_json(p) AS "row" FROM (` +
            `SELECT CASE c.relkind WHEN 'v' THEN 'VIEW' ELSE 'TABLE' END AS kind, ` +
            `obj_description(c.oid, 'pg_class') AS comment, ` +
            `current_database() AS location_database, n.nspname AS location_schema, c.relname AS location_name ` +
            `FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace ` +
            `WHERE c.oid = to_regclass(${lit(quotedPath(segments, knownDialect))})) AS p`
         );
      case "standardsql": {
         if (segments.length < 2) {
            throw new RelationProbeUnsupportedError(
               `a BigQuery name needs a dataset-qualified name, not '${name}'`,
            );
         }
         const schema = `${quotedPath(segments.slice(0, -1), knownDialect)}.INFORMATION_SCHEMA`;
         return (
            `SELECT t.table_type AS kind, o.option_value AS comment, ` +
            `t.table_catalog AS location_database, t.table_schema AS location_schema, t.table_name AS location_name ` +
            `FROM ${schema}.TABLES t LEFT JOIN ${schema}.TABLE_OPTIONS o ` +
            `ON o.table_name = t.table_name AND o.option_name = 'description' ` +
            `WHERE t.table_name = ${lit(name)}`
         );
      }
      case "snowflake": {
         // Quoted identifiers keep their case, so the match is exact.
         const from =
            segments.length === 3
               ? `${quoteIdentifier(segments[0], dialect)}.INFORMATION_SCHEMA.TABLES`
               : "INFORMATION_SCHEMA.TABLES";
         const schema =
            segments.length === 1
               ? "CURRENT_SCHEMA()"
               : lit(segments[segments.length - 2]);
         return (
            `SELECT TABLE_TYPE AS "kind", COMMENT AS "comment", ` +
            `TABLE_CATALOG AS "location_database", TABLE_SCHEMA AS "location_schema", TABLE_NAME AS "location_name" FROM ${from} ` +
            `WHERE TABLE_SCHEMA = ${schema} AND TABLE_NAME = ${lit(name)}`
         );
      }
      case "databricks":
      case "trino": {
         // Both fold identifiers to lower case. A one- or two-part name is in
         // the session's catalog, whose information_schema answers bare.
         const from =
            segments.length === 3
               ? `${quoteIdentifier(segments[0], dialect)}.information_schema.tables`
               : "information_schema.tables";
         const schema =
            segments.length > 1
               ? `lower(${lit(segments[segments.length - 2])})`
               : knownDialect === "databricks"
                 ? "current_schema()"
                 : "current_schema";
         if (knownDialect === "databricks") {
            return (
               `SELECT table_type AS kind, comment, ` +
               `table_catalog AS location_database, table_schema AS location_schema, table_name AS location_name FROM ${from} ` +
               `WHERE table_schema = ${schema} AND table_name = lower(${lit(name)})`
            );
         }
         return (
            `SELECT t.table_type AS kind, c.comment AS comment, ` +
            `t.table_catalog AS location_database, t.table_schema AS location_schema, t.table_name AS location_name FROM ${from} t ` +
            `LEFT JOIN system.metadata.table_comments c ON c.catalog_name = t.table_catalog ` +
            `AND c.schema_name = t.table_schema AND c.table_name = t.table_name ` +
            `WHERE t.table_schema = ${schema} AND t.table_name = lower(${lit(name)})`
         );
      }
      case "sqlserver":
         assertSqlServerShape(segments);
         return (
            `SELECT CASE o.type WHEN 'V' THEN 'VIEW' ELSE 'TABLE' END AS kind, ` +
            `CAST(ep.value AS nvarchar(4000)) AS comment, ` +
            `DB_NAME() AS location_database, SCHEMA_NAME(o.schema_id) AS location_schema, o.name AS location_name FROM sys.objects o ` +
            `LEFT JOIN sys.extended_properties ep ON ep.class = 1 AND ep.major_id = o.object_id ` +
            `AND ep.minor_id = 0 AND ep.name = N'MS_Description' ` +
            `WHERE o.object_id = OBJECT_ID(${lit(quotedPath(segments, knownDialect))})`
         );
      // MySQL and Presto are probed by ownedTableProbeSql's own queries.
      case "mysql":
      case "presto":
         throw unsupportedDialect(dialect);
      default:
         unregistered(knownDialect);
         throw unsupportedDialect(dialect);
   }
}

/**
 * DuckDB: the relation `column` names is the one `segments` names. DuckDB
 * resolves names case-insensitively, and a two-part name as a catalog's
 * `main` schema or a schema of the current catalog: both are matched, so
 * either holder is seen.
 */
export function duckdbNameMatch(segments: string[], column: string): string {
   const lit = (v: string) => sqlString(v, "duckdb");
   const n = `lower(${column}) = lower(${lit(segments[segments.length - 1])})`;
   if (segments.length === 1) {
      return `${n} AND database_name = current_database() AND schema_name = current_schema()`;
   }
   if (segments.length === 2) {
      const a = lit(segments[0]);
      return (
         `${n} AND ((lower(database_name) = lower(${a}) AND schema_name = 'main') ` +
         `OR (database_name = current_database() AND lower(schema_name) = lower(${a})))`
      );
   }
   return (
      `${n} AND lower(database_name) = lower(${lit(segments[0])}) ` +
      `AND lower(schema_name) = lower(${lit(segments[1])})`
   );
}

/** A SQL Server name takes at most a schema, never a database. */
function assertSqlServerShape(segments: string[]): void {
   if (segments.length > 2) {
      throw new RelationProbeUnsupportedError(
         `a SQL Server name takes at most a schema, not '${segments.join(".")}'`,
      );
   }
}

function unsupportedDialect(dialect: string): RelationProbeUnsupportedError {
   return new RelationProbeUnsupportedError(
      `Publisher cannot read a relation's comment in dialect '${dialect}'`,
   );
}

// ---------------------------------------------------------------------------
// The ownership probe and mark.
// ---------------------------------------------------------------------------

/**
 * A query answering what holds the name `segments` names: one row per
 * relation, with `kind` (`VIEW`, or anything else for a table) and `comment`.
 * The shared probe ({@link relationProbeSql}, which refuses an unknown
 * dialect), plus MySQL, and Presto with no comments (a Presto table is never
 * read as marked, only as this package's by its records).
 */
export function ownedTableProbeSql(
   segments: string[],
   dialect: string,
): string {
   const lit = (v: string) => sqlString(v, dialect);
   const name = segments[segments.length - 1];
   const knownDialect = registeredDialect(dialect);
   if (knownDialect === "mysql") {
      const schema =
         segments.length > 1
            ? lit(segments[segments.length - 2])
            : "DATABASE()";
      return (
         `SELECT TABLE_TYPE AS kind, TABLE_COMMENT AS comment, ` +
         `TABLE_SCHEMA AS location_schema, TABLE_NAME AS location_name FROM information_schema.TABLES ` +
         `WHERE TABLE_SCHEMA = ${schema} AND TABLE_NAME = ${lit(name)}`
      );
   }
   if (knownDialect === "presto") {
      const schema =
         segments.length > 1
            ? `lower(${lit(segments[segments.length - 2])})`
            : "current_schema";
      const from =
         segments.length === 3
            ? `${quoteIdentifier(segments[0], dialect)}.information_schema.tables`
            : "information_schema.tables";
      return (
         `SELECT table_type AS kind, CAST(NULL AS varchar) AS comment, ` +
         `table_catalog AS location_database, table_schema AS location_schema, table_name AS location_name FROM ${from} ` +
         `WHERE table_schema = ${schema} AND table_name = lower(${lit(name)})`
      );
   }
   return relationProbeSql(segments, dialect);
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
   const commentOnTable = `COMMENT ON TABLE ${table} IS ${literal}`;
   const knownDialect = registeredDialect(dialect);
   switch (knownDialect) {
      case "standardsql":
         return `ALTER TABLE ${table} SET OPTIONS(description = ${literal})`;
      case "mysql":
         // The table option takes a literal, not the CONCAT a backslash needs
         // (see mysqlString). Publisher's marks are percent-encoded, so none
         // holds one.
         if (comment.includes("\\")) {
            throw new Error(
               "a MySQL table comment cannot hold a backslash: it would read differently under NO_BACKSLASH_ESCAPES",
            );
         }
         return `ALTER TABLE ${table} COMMENT = ${literal}`;
      case "sqlserver": {
         const schema =
            segments.length === 2
               ? sqlString(segments[0], dialect)
               : "SCHEMA_NAME()";
         // An EXEC argument takes a constant, not the expression a line
         // break makes of a SQL Server string.
         const name = sqlStringConstant(segments[segments.length - 1], dialect);
         const value = sqlStringConstant(comment, dialect);
         const property =
            `@name = N'MS_Description', @value = ${value}, @level0type = N'SCHEMA', ` +
            `@level0name = @schema, @level1type = N'TABLE', @level1name = ${name}`;
         return [
            `DECLARE @schema sysname = ${schema};`,
            `IF EXISTS (SELECT 1 FROM sys.extended_properties WHERE class = 1 ` +
               `AND major_id = OBJECT_ID(${sqlString(table, dialect)}) AND minor_id = 0 ` +
               `AND name = N'MS_Description')`,
            `   EXEC sys.sp_updateextendedproperty ${property};`,
            "ELSE",
            `   EXEC sys.sp_addextendedproperty ${property};`,
         ].join("\n");
      }
      case "duckdb":
      case "postgres":
      case "snowflake":
      case "databricks":
      case "trino":
      case "presto":
         return commentOnTable;
      default:
         unregistered(knownDialect);
         return commentOnTable;
   }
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
   const knownDialect = registeredDialect(dialect);
   return knownDialect === "postgres"
      ? `SELECT row_to_json(__p.*) AS "row" FROM (${innerSelect}) AS __p`
      : innerSelect;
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
   switch (registeredDialect(dialect)) {
      case "postgres": {
         const keyword = firstKeyword(sql) ?? "";
         const body = `\n${sql.replace(/[\s;]+$/, "")}\n`;
         const tries: string[] = [];
         if (SUBQUERY_KEYWORDS.has(keyword))
            tries.push(probeSelect(dialect, body));
         if (RETURNING_KEYWORDS.has(keyword) && /\bRETURNING\b/i.test(sql))
            tries.push(
               `WITH __p AS (${body}) SELECT row_to_json(__p.*) AS "row" FROM __p`,
            );
         return [...tries, sql];
      }
      default:
         return [sql];
   }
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

/** The first words of a Postgres statement that can sit in a subquery. */
const SUBQUERY_KEYWORDS = new Set(["SELECT", "WITH", "VALUES", "TABLE"]);

/** The first words of a Postgres statement whose RETURNING a CTE can hold. */
const RETURNING_KEYWORDS = new Set([
   "WITH",
   "INSERT",
   "UPDATE",
   "DELETE",
   "MERGE",
]);

/** The first keyword of `sql`, past leading whitespace, comments and `(`. */
// Known limit: Postgres block comments nest, but this skip ends a block
// comment at its first `*/`. So `/* a /* b */ c */ SELECT 1 AS x` reads as
// starting with `C`, runs only as sent, and answers the 400 for rows it cannot
// read. Rare enough to leave.
function firstKeyword(sql: string): string | undefined {
   const rest = sql.replace(
      /^(?:\s+|--[^\n]*(?:\n|$)|\/\*[\s\S]*?\*\/|\()*/,
      "",
   );
   return /^[A-Za-z]+/.exec(rest)?.[0].toUpperCase();
}

/**
 * The read of the server's version number as `version_num`, wrapped as a
 * probe ({@link probeSelect}), for a dialect a version gates a statement on
 * (`mergeGatedByServerVersion`: Postgres's MERGE, a syntax error before
 * Postgres 15); undefined for any other.
 */
export function serverVersionSql(dialect: string): string | undefined {
   const knownDialect = registeredDialect(dialect);
   switch (knownDialect) {
      case "postgres":
         return probeSelect(
            knownDialect,
            `SELECT current_setting('server_version_num') AS version_num`,
         );
      case "duckdb":
      case "standardsql":
      case "snowflake":
      case "databricks":
      case "trino":
      case "presto":
      case "mysql":
      case "sqlserver":
         return undefined;
      default:
         unregistered(knownDialect);
         return undefined;
   }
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
   const knownDialect = registeredDialect(dialect);
   const ms = Math.max(1, Math.round(timeoutMs));
   switch (knownDialect) {
      case "postgres":
         return (
            // The smaller of this and the session's own timeout (a
            // connection's statementTimeoutMilliseconds, set when the session
            // opens): a stricter one the connection chose is kept.
            `SELECT set_config('statement_timeout', (SELECT CASE WHEN ` +
            `setting::bigint > 0 AND setting::bigint < ${ms} THEN setting ` +
            `ELSE '${ms}' END FROM pg_settings WHERE name = ` +
            `'statement_timeout'), true); ${sql}`
         );
      case "duckdb":
      case "standardsql":
      case "snowflake":
      case "databricks":
      case "trino":
      case "presto":
      case "mysql":
      case "sqlserver":
         return sql;
      default:
         unregistered(knownDialect);
         return sql;
   }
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
   const knownDialect = registeredDialect(dialect);
   switch (knownDialect) {
      case "snowflake":
         return malloyType === "date"
            ? `TO_CHAR(${expression}, 'YYYY-MM-DD')`
            : `TO_CHAR(CONVERT_TIMEZONE('UTC', ${expression})::TIMESTAMP_NTZ, ` +
                 `'YYYY-MM-DD HH24:MI:SS.FF9')`;
      case "standardsql":
         return `CAST(${expression} AS STRING)`;
      case "postgres":
         // `OF`: the session's offset, `+00` under UTC. Without it a session
         // set to a zone with daylight saving prints the fall-back hour's two
         // instants alike; with it, any zone but UTC is refused and the
         // source is rebuilt rather than started an hour late.
         return malloyType === "date"
            ? `to_char(${expression}, 'YYYY-MM-DD')`
            : `to_char(${expression}, 'YYYY-MM-DD HH24:MI:SS.USOF')`;
      case "duckdb":
      case "databricks":
      case "trino":
      case "presto":
      case "mysql":
      case "sqlserver":
         return `CAST(${expression} AS VARCHAR)`;
      default:
         unregistered(knownDialect);
         return `CAST(${expression} AS VARCHAR)`;
   }
}

/** The largest magnitude an INT64 literal holds. */
const INT64_MAX = 2n ** 63n - 1n;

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
   const knownDialect = registeredDialect(dialect);
   switch (knownDialect) {
      case "standardsql":
         return bigQueryNumberLiteral(text);
      case "duckdb":
      case "postgres":
      case "snowflake":
      case "databricks":
      case "trino":
      case "presto":
      case "mysql":
      case "sqlserver":
         return text;
      default:
         unregistered(knownDialect);
         return text;
   }
}

/** {@link numberLiteralSql} on BigQuery. */
function bigQueryNumberLiteral(text: string): string {
   if (/[eE]/.test(text)) return text;
   const [whole, fraction = ""] = text.replace(/^-/, "").split(".");
   if (fraction === "") {
      const n = BigInt(text);
      if (n <= INT64_MAX && n >= -INT64_MAX - 1n) return text;
   } else if (String(Number(text)) === text) {
      return text;
   }
   const integerDigits = whole.replace(/^0+/, "").length;
   if (integerDigits <= 29 && fraction.length <= 9) return `NUMERIC '${text}'`;
   if (integerDigits <= 38 && fraction.length <= 38) {
      return `BIGNUMERIC '${text}'`;
   }
   return text;
}

/**
 * A number watermark expression as TEXT, the warehouse's own spelling, read
 * beside the driver's value (`numberFrontier` in incremental_apply.ts keeps
 * whichever is exact). For a fixed-point column the text is: a driver may
 * hand a BIGINT or DECIMAL back as a JS number, which rounds past 2^53
 * (9007199254740993 reads as …992). For a float the driver's double is.
 */
export function numberTextSql(dialect: string, expression: string): string {
   const knownDialect = registeredDialect(dialect);
   switch (knownDialect) {
      case "postgres":
         return `CAST(${expression} AS TEXT)`;
      case "standardsql":
      case "databricks":
         return `CAST(${expression} AS STRING)`;
      case "mysql":
         return `CAST(${expression} AS CHAR)`;
      case "sqlserver":
         return `CAST(${expression} AS VARCHAR(100))`;
      case "duckdb":
      case "snowflake":
      case "trino":
      case "presto":
         return `CAST(${expression} AS VARCHAR)`;
      default:
         unregistered(knownDialect);
         return `CAST(${expression} AS VARCHAR)`;
   }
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
   const knownDialect = registeredDialect(dialect);
   if (knownDialect === "duckdb") {
      // `duckdb_columns()`: an attached DuckLake catalog has no
      // `information_schema`, and `DESCRIBE` throws on an absent table where this
      // function's contract needs an empty answer. The path resolves as DuckDB
      // resolves the name the build created: a bare name in the session's
      // catalog and schema; `a.b` a schema of the session's catalog, else a
      // catalog's default schema; `a.b.c` a catalog, schema and table.
      const lit = (v: string) => `'${escapeSqlString(v, dialect)}'`;
      const table = lit(segments[segments.length - 1]);
      const where =
         segments.length >= 3
            ? `database_name = ${lit(segments[segments.length - 3])}
                AND schema_name = ${lit(segments[segments.length - 2])}`
            : segments.length === 2
              ? `((database_name = current_database()
                  AND schema_name = ${lit(segments[0])})
                OR (database_name = ${lit(segments[0])}
                  AND schema_name = 'main'
                  AND NOT EXISTS (SELECT 1 FROM duckdb_tables()
                    WHERE database_name = current_database()
                      AND schema_name = ${lit(segments[0])}
                      AND table_name = ${table})))`
              : `database_name = current_database()
                AND schema_name = current_schema()`;
      return `SELECT column_name AS ${alias}, data_type AS ${typeAlias}
              FROM duckdb_columns()
              WHERE ${where}
                AND table_name = ${table}
              ORDER BY column_index`;
   } else if (knownDialect === "postgres" || knownDialect === "snowflake") {
      const table = segments[segments.length - 1];
      // An unqualified name lives in the session's default schema, where the CTAS
      // created it. Not "any schema on the search path": two schemas can hold
      // the same table name.
      const schema =
         segments.length >= 2
            ? `'${escapeSqlString(segments[segments.length - 2], dialect)}'`
            : "current_schema()";
      // Snowflake's information_schema is per-DATABASE, so a database-qualified
      // name must probe that database's view; Postgres cannot cross databases,
      // so any leading segment is the current one by construction.
      const infoSchema =
         knownDialect === "snowflake" && segments.length >= 3
            ? `${quoteIdentifier(segments[segments.length - 3], dialect)}.information_schema.columns`
            : "information_schema.columns";
      return probeSelect(
         dialect,
         `SELECT column_name AS ${alias}, data_type AS ${typeAlias}
           FROM ${infoSchema}
           WHERE table_schema = ${schema}
             AND table_name = '${escapeSqlString(table, dialect)}'
           ORDER BY ordinal_position`,
      );
   }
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
              WHERE table_name = '${escapeSqlString(table, dialect)}'
              ORDER BY ordinal_position`;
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
):
   | {
        sql: string;
        typesOf(rows: Record<string, unknown>[]): Map<string, string>;
     }
   | undefined {
   if (columns.length === 0) return undefined;
   switch (registeredDialect(dialect)) {
      case "postgres":
         break;
      case "duckdb":
         return {
            sql: `DESCRIBE (${sql})`,
            typesOf: (rows) => {
               const wanted = new Set(columns);
               return new Map(
                  rows.flatMap((r) =>
                     typeof r["column_name"] === "string" &&
                     typeof r["column_type"] === "string" &&
                     wanted.has(r["column_name"])
                        ? [[r["column_name"], r["column_type"]] as const]
                        : [],
                  ),
               );
            },
         };
      default:
         return undefined;
   }
   const types = columns
      .map(
         (c, i) =>
            `(SELECT coalesce(nullif(typbasetype, 0), oid)::regtype::text ` +
            `FROM pg_type WHERE oid = pg_typeof(__q.${quoteIdentifier(c, dialect)})) AS t${i}`,
      )
      .join(", ");
   return {
      sql: probeSelect(
         dialect,
         `SELECT ${types} FROM (SELECT 1) AS __one LEFT JOIN ` +
            `(SELECT * FROM (${sql}) AS __b LIMIT 0) AS __q ON true`,
      ),
      typesOf: (rows) => {
         const row = rows[0] ?? {};
         return new Map(
            columns.flatMap((c, i) => {
               const type = row[`t${i}`];
               return typeof type === "string" ? [[c, type] as const] : [];
            }),
         );
      },
   };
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
   const knownDialect = registeredDialect(dialect);
   return knownDialect === "standardsql"
      ? {
           begin: "BEGIN TRANSACTION",
           commit: "COMMIT TRANSACTION",
           rollback: "ROLLBACK TRANSACTION",
        }
      : { begin: "BEGIN", commit: "COMMIT", rollback: "ROLLBACK" };
}

/**
 * The range replace as ONE statement for Snowflake: an anonymous Snowflake
 * Scripting block in `EXECUTE IMMEDIATE $$…$$` (drivers do not accept a bare
 * block).
 *
 * The EXCEPTION handler is the rollback, INSIDE the statement because a separate
 * `ROLLBACK` call could reach a different pooled session, leaving the open
 * transaction holding locks. RAISE re-throws, so the build still fails and the
 * boundary is not advanced.
 */
export function snowflakeScriptingBlock(statements: string[]): string {
   const body = statements.map((s) => `  ${s};`).join("\n");
   // SQL containing `$$` would end the block early and run the rest as separate
   // statements. Generated deltas never contain it, so refuse rather than escape:
   // planSourceRefresh catches the throw and seeds (plan_error).
   const block = `BEGIN\n  BEGIN TRANSACTION;\n${body}\n  COMMIT;\nEXCEPTION\n  WHEN OTHER THEN\n    ROLLBACK;\n    RAISE;\nEND`;
   if (block.includes("$$")) {
      throw new Error(
         "the delta SQL contains '$$', which cannot be carried inside a " +
            "Snowflake Scripting block",
      );
   }
   return `EXECUTE IMMEDIATE $$\n${block}\n$$`;
}

/**
 * Whether `dialect` runs a transaction as one scripting block whose rollback
 * is its own EXCEPTION handler (Snowflake), rather than a BEGIN, the
 * statements and a COMMIT the caller rolls back on failure.
 */
export function transactsInScriptingBlock(dialect: string): boolean {
   return registeredDialect(dialect) === "snowflake";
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
   const text = `'${message}'`;
   switch (registeredDialect(dialect)) {
      case "duckdb":
         return `(CASE WHEN ${failing} THEN error(${text}) END) IS NULL`;
      case "standardsql":
         return `(CASE WHEN ${failing} THEN ERROR(${text}) END) IS NULL`;
      case "postgres":
         return `CAST(CASE WHEN ${failing} THEN ${text} END AS INTEGER) IS NULL`;
      default:
         return undefined;
   }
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
   swap: {
      quotedPhysical: string;
      quotedStaging: string;
      renameTarget: string;
   },
): { sql: string; rollback: string | undefined } {
   const knownDialect = registeredDialect(dialect);
   const explicit = knownDialect !== "postgres";
   const body = [
      `DROP TABLE IF EXISTS ${swap.quotedPhysical}`,
      `ALTER TABLE ${swap.quotedStaging} RENAME TO ${swap.renameTarget}`,
   ];
   const statements = explicit
      ? ["BEGIN TRANSACTION", ...body, "COMMIT"]
      : body;
   return {
      sql: statements.map((s) => `${s};`).join("\n"),
      rollback: explicit ? "ROLLBACK" : undefined,
   };
}

// ---------------------------------------------------------------------------
// The native-type catalog read.
// ---------------------------------------------------------------------------

/** A column and its warehouse type. */
export interface NativeColumn {
   name: string;
   type: string;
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
):
   | {
        sql: string;
        read: (row: Record<string, unknown>) => NativeColumn;
        tableOf?: (row: Record<string, unknown>) => string;
     }
   | undefined {
   const parts =
      typeof physicalTableName === "string"
         ? catalogPathParts(physicalTableName, dialect)
         : [...physicalTableName];
   const quoted = TablePath.render(parts, dialect);
   const table = parts[parts.length - 1];
   const knownDialect = registeredDialect(dialect);
   switch (knownDialect) {
      case "duckdb":
         return {
            sql: `DESCRIBE ${quoted}`,
            read: (r) => ({
               name: String(field(r, "column_name")),
               type: String(field(r, "column_type")),
            }),
         };
      case "postgres":
         return {
            // Wrapped as Malloy's Postgres connection reads every result:
            // one JSON `row` per row.
            sql:
               "SELECT row_to_json(c) AS row FROM (" +
               "SELECT a.attname AS name, format_type(a.atttypid, a.atttypmod) AS type, a.attnum " +
               `FROM pg_attribute a WHERE a.attrelid = to_regclass(${sqlString(quoted, dialect)}) ` +
               "AND a.attnum > 0 AND NOT a.attisdropped) c ORDER BY c.attnum",
            read: (r) => ({
               name: String(field(r, "name")),
               type: String(field(r, "type")),
            }),
         };
      case "standardsql": {
         if (parts.length < 2) return undefined;
         const dataset = TablePath.render(parts.slice(0, -1), dialect);
         return {
            sql:
               `SELECT column_name, data_type FROM ${dataset}.INFORMATION_SCHEMA.COLUMNS ` +
               `WHERE table_name = ${sqlString(table, dialect)} ORDER BY ordinal_position`,
            read: (r) => ({
               name: String(field(r, "column_name")),
               type: String(field(r, "data_type")),
            }),
         };
      }
      case "snowflake":
      case "databricks":
      case "trino":
      case "presto":
      case "mysql":
      case "sqlserver":
         return informationSchemaCatalogRead(parts, dialect, knownDialect);
      default:
         unregistered(knownDialect);
         return informationSchemaCatalogRead(parts, dialect, knownDialect);
   }
}

/**
 * The precision columns `information_schema.columns` is read with: none on
 * Trino and Presto, whose `data_type` carries them (`decimal(38,0)`).
 */
function informationSchemaPrecision(
   knownDialect: DialectName | undefined,
): string {
   switch (knownDialect) {
      case "trino":
      case "presto":
         return "";
      default:
         return ", numeric_precision, numeric_scale";
   }
}

/**
 * The schema filter for an unqualified name: MySQL resolves one in the
 * connection's database, and its `information_schema` shows every
 * database's tables; elsewhere none.
 */
function unqualifiedSchemaFilter(
   knownDialect: DialectName | undefined,
): string {
   switch (knownDialect) {
      case "mysql":
         return " AND table_schema = DATABASE()";
      default:
         return "";
   }
}

/**
 * {@link nativeTypeCatalogRead} from `information_schema.columns`, for every
 * dialect but DuckDB, Postgres and BigQuery, an unknown one included.
 * `dialect` is the connection's own name, `knownDialect` it narrowed.
 */
function informationSchemaCatalogRead(
   parts: string[],
   dialect: string,
   knownDialect: DialectName | undefined,
): {
   sql: string;
   read: (row: Record<string, unknown>) => NativeColumn;
   tableOf: (row: Record<string, unknown>) => string;
} {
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
   const precision = informationSchemaPrecision(knownDialect);
   const schemaFilter = schema
      ? ` AND ${catalogNameEquals("table_schema", schema, dialect)}`
      : unqualifiedSchemaFilter(knownDialect);
   return {
      sql:
         "SELECT table_catalog, table_schema, table_name, column_name, data_type" +
         precision +
         ` FROM ${catalog}information_schema.columns` +
         ` WHERE ${catalogNameEquals("table_name", table, dialect)}` +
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
   switch (registeredDialect(dialect)) {
      case "duckdb":
         return `DESCRIBE SELECT * FROM ${path}`;
      default:
         return undefined;
   }
}

/** One table a batched catalog read asks for: a caller's key and its path's parts. */
export interface CatalogTable {
   key: string;
   parts: readonly string[];
}

/**
 * One catalog query for several tables ({@link nativeTypeCatalogBatches}):
 * its SQL, the keys it answers, and how its rows read back as each key's
 * columns. A key the rows do not name is absent (no such table); a key whose
 * name matched more than one table is `ambiguous`.
 */
export interface CatalogBatch {
   sql: string;
   keys: string[];
   columnsOf(
      rows: Record<string, unknown>[],
   ): Map<string, NativeColumn[] | "ambiguous">;
   /**
    * On a DuckDB connection, which may attach a DuckLake catalog: the query
    * that lists its attached catalogs and their types
    * ({@link DUCKDB_CATALOGS_SQL}), and the catalog the batch's one table
    * names (undefined: the session's current one).
    */
   attachedCatalogs?: { sql: string; catalog: string | undefined };
}

/**
 * A DuckDB session's attached catalogs (`database_name`, `type`) and its
 * current one (`current`): a table in a catalog of type `ducklake` holds a
 * 128-bit integer as a DOUBLE.
 */
const DUCKDB_CATALOGS_SQL =
   "SELECT database_name, type, current_database() AS current FROM duckdb_databases()";

/** Tables per catalog query: keeps an `IN (...)` list and its SQL bounded. */
const CATALOG_BATCH_SIZE = 100;

/** `items` in chunks of {@link CATALOG_BATCH_SIZE}. */
function chunks<T>(items: readonly T[]): T[][] {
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
      groups.set(k, [...(groups.get(k) ?? []), item]);
   }
   return [...groups.values()];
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
   const knownDialect = registeredDialect(dialect);
   const lit = (v: string) => sqlString(v, dialect);
   const tableOf = (t: CatalogTable) => t.parts[t.parts.length - 1];
   switch (knownDialect) {
      case "duckdb":
         return tables.map((t) => {
            const single = nativeTypeCatalogRead(t.parts, dialect)!;
            return {
               sql: single.sql,
               keys: [t.key],
               columnsOf: (rows) => new Map([[t.key, rows.map(single.read)]]),
               attachedCatalogs: {
                  sql: DUCKDB_CATALOGS_SQL,
                  catalog: t.parts.length >= 3 ? t.parts[0] : undefined,
               },
            };
         });
      case "postgres":
         return chunks(tables).map((batch) => ({
            sql:
               "SELECT row_to_json(c) AS row FROM (" +
               "SELECT r.k AS key, a.attname AS name, format_type(a.atttypid, a.atttypmod) AS type, a.attnum " +
               `FROM (VALUES ${batch
                  .map(
                     (t) =>
                        `(${lit(t.key)}, to_regclass(${lit(TablePath.render(t.parts, dialect))}))`,
                  )
                  .join(", ")}) AS r(k, oid) ` +
               "JOIN pg_attribute a ON a.attrelid = r.oid " +
               "WHERE a.attnum > 0 AND NOT a.attisdropped) c ORDER BY c.key, c.attnum",
            keys: batch.map((t) => t.key),
            columnsOf: (rows) => {
               const out = new Map<string, NativeColumn[]>();
               for (const r of rows) {
                  const key = String(field(r, "key"));
                  out.set(key, [
                     ...(out.get(key) ?? []),
                     {
                        name: String(field(r, "name")),
                        type: String(field(r, "type")),
                     },
                  ]);
               }
               return out;
            },
         }));
      case "standardsql":
         return groupBy(
            tables.filter((t) => t.parts.length >= 2),
            (t) => JSON.stringify(t.parts.slice(0, -1)),
         ).flatMap((group) =>
            chunks(group).map((batch) => ({
               sql:
                  "SELECT table_name, column_name, data_type FROM " +
                  `${TablePath.render(batch[0].parts.slice(0, -1), dialect)}.INFORMATION_SCHEMA.COLUMNS ` +
                  `WHERE table_name IN (${batch.map((t) => lit(tableOf(t))).join(", ")}) ` +
                  "ORDER BY table_name, ordinal_position",
               keys: batch.map((t) => t.key),
               columnsOf: (rows) => {
                  const out = new Map<string, NativeColumn[]>();
                  for (const t of batch) {
                     const own = rows.filter(
                        (r) => String(field(r, "table_name")) === tableOf(t),
                     );
                     if (own.length === 0) continue;
                     out.set(
                        t.key,
                        own.map((r) => ({
                           name: String(field(r, "column_name")),
                           type: String(field(r, "data_type")),
                        })),
                     );
                  }
                  return out;
               },
            })),
         );
      // Snowflake, Databricks, Trino, Presto, MySQL, SQL Server, and an
      // unknown dialect: `information_schema.columns`.
      default:
         return groupBy(tables, (t) =>
            JSON.stringify(t.parts.slice(0, Math.max(0, t.parts.length - 2))),
         ).flatMap((group) =>
            chunks(group).map((batch) =>
               informationSchemaBatch(batch, dialect, knownDialect),
            ),
         );
   }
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
   column: string,
   value: string,
   dialect: string,
): string {
   const lit = sqlString(value, dialect);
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
 * {@link nativeTypeCatalogBatches} from `information_schema.columns`, for
 * tables in one catalog: the rows of every table asked, each matched back by
 * its schema and name as {@link informationSchemaCatalogRead} matches one.
 */
function informationSchemaBatch(
   batch: readonly CatalogTable[],
   dialect: string,
   knownDialect: DialectName | undefined,
): CatalogBatch {
   const parts = batch[0].parts;
   const catalog =
      parts.length > 2
         ? `${TablePath.render(parts.slice(0, -2), dialect)}.`
         : "";
   const precision = informationSchemaPrecision(knownDialect);
   const named = batch.map((t) => ({
      key: t.key,
      table: t.parts[t.parts.length - 1],
      schema: t.parts.length > 1 ? t.parts[t.parts.length - 2] : undefined,
   }));
   const equals = (column: string, value: string) =>
      catalogNameEquals(column, value, dialect);
   const same = (catalog: string, value: string) =>
      sameCatalogName(catalog, value, dialect);
   const condition = named
      .map(
         (t) =>
            `(${equals("table_name", t.table)}` +
            (t.schema !== undefined
               ? ` AND ${equals("table_schema", t.schema)}`
               : unqualifiedSchemaFilter(knownDialect)) +
            ")",
      )
      .join(" OR ");
   return {
      sql:
         "SELECT table_catalog, table_schema, table_name, column_name, data_type" +
         precision +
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

// ---------------------------------------------------------------------------
// Read cost.
// ---------------------------------------------------------------------------

/**
 * How much session history to admit before filtering. Set explicitly because the
 * default is 100 and applies before the `WHERE` — see {@link snowflakeCostSQL}.
 */
const SNOWFLAKE_HISTORY_LIMIT = 10_000;

/**
 * BigQuery's cost columns, selected by the query that already locates the
 * read's result table. They must ride on that query: a script's child job is
 * reachable only through its parent, so a separate lookup keyed on the child
 * id finds nothing.
 */
export const BIGQUERY_COST_COLUMNS = `
   total_slot_time_ms,
   json_extract_string(statistics, '$.query.totalBytesProcessed') AS bytes_processed,
   json_extract_string(statistics, '$.query.totalBytesBilled')    AS bytes_billed,
   json_extract_string(statistics, '$.query.cacheHit')            AS cache_hit`;

/**
 * The database to resolve `INFORMATION_SCHEMA` against.
 *
 * Emitted BARE, not quoted: quoting is case-exact while the connection parameter
 * resolves case-insensitively, so `mydb` against a stored `MYDB` would miss. A
 * name needing quotes takes the `SNOWFLAKE` fallback (measured to return the same
 * rows) rather than being interpolated raw into identifier position.
 */
function snowflakeDatabaseQualifier(
   database: string | null | undefined,
): string {
   // Snowflake's unquoted-identifier rule: a leading digit or `$` needs quotes.
   return typeof database === "string" &&
      /^[A-Za-z_][A-Za-z0-9_$]*$/.test(database)
      ? database
      : "SNOWFLAKE";
}

/**
 * Snowflake: the queries this build's session ran, found by the tag the build
 * set on it.
 *
 * - `INFORMATION_SCHEMA`, not `ACCOUNT_USAGE`: the latter lags up to three hours
 *   and needs elevated grants.
 * - Keyed on the TAG, not `LAST_QUERY_ID()`: the ADBC driver issues its own
 *   `SELECT 1` probes on the session, so the last query is often a probe.
 *   `pickSnowflakeReadRow` (build_read_cost.ts) picks the read out of the
 *   result.
 * - `_BY_SESSION` with an explicit `RESULT_LIMIT`: these table functions cap
 *   output (default 100) BEFORE the `WHERE` runs, so no predicate reaches past
 *   the cap. Measured: past 100 statements, the default form matched zero rows.
 * - The accounting query carries the same tag but is not filtered by text: the
 *   exact-SQL match in `pickSnowflakeReadRow` and `EXECUTION_STATUS` already
 *   exclude it, and a text filter would misfire on a source that models
 *   Snowflake's query history.
 * - Aliases are QUOTED: Snowflake folds bare aliases to uppercase.
 * - The tag is Snowflake's own literal, not quote-doubling: it is JSON,
 *   so backslashes arrive doubled and Snowflake consumes one as an escape.
 * - Always database-qualified: a database-less connection has no CURRENT
 *   database, so the unqualified form fails with `002004 (42601)`. The
 *   `SNOWFLAKE` shared database exists on every account; a role that cannot read
 *   it loses only the cost, since a failed lookup is treated as no cost.
 */
export function snowflakeCostSQL(
   queryTag: string,
   /** The connection's configured database, absent for a database-less one. */
   database?: string | null,
): string {
   const qualifier = `${snowflakeDatabaseQualifier(database)}.INFORMATION_SCHEMA`;
   return `
      SELECT QUERY_ID       AS "job_id",
             QUERY_TEXT     AS "query_text",
             BYTES_SCANNED  AS "bytes_scanned",
             EXECUTION_TIME AS "execution_time_ms",
             ROWS_PRODUCED  AS "rows_produced"
      FROM TABLE(${qualifier}.QUERY_HISTORY_BY_SESSION(
                 RESULT_LIMIT => ${SNOWFLAKE_HISTORY_LIMIT}))
      WHERE QUERY_TAG = ${sqlString(queryTag, "snowflake")}
        AND EXECUTION_STATUS = 'SUCCESS'`;
}

// ---------------------------------------------------------------------------
// The query tag.
// ---------------------------------------------------------------------------

/**
 * Snowflake: the statement that sets `tag` as the `QUERY_TAG` of the build's
 * session, sent through the DuckDB passthrough on the secret `secretName`.
 *
 * <b>Written as Snowflake's own literal (`sqlString`), not by doubling
 * quotes.</b> A property value may contain a backslash — the contract admits
 * printable ASCII except `"` — and JSON renders one as `\\`. Snowflake treats
 * backslash as an escape inside a single-quoted literal, so quote-doubling alone
 * delivers `\` where the JSON needed `\\`, and the stored tag no longer parses:
 * unqueryable in `QUERY_HISTORY`, which is the entire purpose of tagging, and
 * silent because the statement itself succeeds.
 */
export function snowflakeSetQueryTagStatement(
   tag: string,
   secretName: string,
): string {
   const inner = `ALTER SESSION SET QUERY_TAG = ${sqlString(tag, "snowflake")}`;
   // The outer literal is parsed by DuckDB, so it is DuckDB's literal.
   return `SELECT * FROM snowflake_query(${duckdbLiteral(inner)}, ${duckdbLiteral(secretName)})`;
}

/**
 * One catalog query that reads several tables' column collations
 * ({@link collationCatalogBatches}): the tables it answers for, by key, and
 * how to read each one's collations from its rows. A table the query found
 * nothing for is absent from what `collationsOf` returns.
 */
interface CollationBatch {
   sql: string;
   keys: string[];
   collationsOf(rows: Record<string, unknown>[]): Map<string, TableCollations>;
}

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
   const lit = (v: string) => sqlString(v, dialect);
   const tableOf = (t: CatalogTable) => t.parts[t.parts.length - 1];
   switch (registeredDialect(dialect)) {
      case "duckdb":
         return tables.map((t) => {
            // A two-part name is a catalog's table or a schema's, as DuckDB
            // resolves it: either matches.
            const [p0, p1] = t.parts;
            const qualifier =
               t.parts.length >= 3
                  ? ` AND lower(database_name) = lower(${lit(p0)}) AND lower(schema_name) = lower(${lit(p1)})`
                  : t.parts.length === 2
                    ? ` AND (lower(schema_name) = lower(${lit(p0)}) OR lower(database_name) = lower(${lit(p0)}))`
                    : "";
            return {
               sql:
                  "SELECT sql, current_setting('default_collation') AS dc " +
                  "FROM duckdb_tables() WHERE NOT internal " +
                  `AND lower(table_name) = lower(${lit(tableOf(t))})` +
                  qualifier,
               keys: [t.key],
               collationsOf: (rows) => {
                  const defs = rows
                     .map((r) => field(r, "sql"))
                     .filter((d): d is string => typeof d === "string");
                  // Not found, or found in more than one schema: unread.
                  return defs.length === 1
                     ? new Map([
                          [
                             t.key,
                             {
                                ...duckdbTableCollations(defs[0]),
                                defaultCollation: duckdbDefaultCollation(
                                   field(rows[0], "dc"),
                                ),
                             },
                          ],
                       ])
                     : new Map();
               },
            };
         });
      case "postgres": {
         const where =
            "FROM pg_collation c, pg_database d WHERE c.oid = a.attcollation AND d.datname = current_database()";
         return chunks(tables).map((batch) => ({
            sql:
               "SELECT row_to_json(x) AS row FROM (" +
               "SELECT r.k AS key, a.attname AS name, " +
               `CASE WHEN a.attcollation = 0 THEN NULL ELSE (SELECT ${PG_COLLATION_IDENTITY} ${where}) END AS id, ` +
               `CASE WHEN a.attcollation = 0 THEN NULL ELSE (SELECT row_to_json(j) FROM (SELECT ${PG_COLLATION_COLUMNS} ${where}) j) END AS judged ` +
               `FROM (VALUES ${batch
                  .map(
                     (t) =>
                        `(${lit(t.key)}, to_regclass(${lit(TablePath.render(t.parts, dialect))}))`,
                  )
                  .join(", ")}) AS r(k, oid) ` +
               "JOIN pg_attribute a ON a.attrelid = r.oid " +
               "WHERE a.attnum > 0 AND NOT a.attisdropped) x",
            keys: batch.map((t) => t.key),
            collationsOf: (rows) => {
               const byKey = new Map<string, Map<string, string | null>>();
               for (const r of rows) {
                  const key = String(field(r, "key"));
                  const id = field(r, "id");
                  const judged = field(r, "judged");
                  const columns = byKey.get(key) ?? new Map();
                  columns.set(
                     String(field(r, "name")),
                     typeof id === "string"
                        ? postgresColumnCollation(
                             id,
                             postgresJudged(
                                typeof judged === "object" && judged !== null
                                   ? (judged as Record<string, unknown>)
                                   : undefined,
                             ),
                          )
                        : null,
                  );
                  byKey.set(key, columns);
               }
               return new Map(
                  [...byKey].map(([key, byColumn]) => [
                     key,
                     { byColumn, otherwise: null },
                  ]),
               );
            },
         }));
      }
      case "standardsql":
         return groupBy(
            tables.filter((t) => t.parts.length >= 2),
            (t) => JSON.stringify(t.parts.slice(0, -1)),
         ).flatMap((group) =>
            chunks(group).map((batch) => ({
               sql:
                  "SELECT table_name, column_name, collation_name FROM " +
                  `${TablePath.render(batch[0].parts.slice(0, -1), dialect)}.INFORMATION_SCHEMA.COLUMNS ` +
                  `WHERE table_name IN (${batch.map((t) => lit(tableOf(t))).join(", ")})`,
               keys: batch.map((t) => t.key),
               collationsOf: (rows) => {
                  const out = new Map<string, TableCollations>();
                  for (const t of batch) {
                     const own = rows.filter(
                        (r) => String(field(r, "table_name")) === tableOf(t),
                     );
                     if (own.length === 0) continue;
                     out.set(t.key, {
                        byColumn: new Map(
                           own.map((r) => [
                              String(field(r, "column_name")),
                              bigqueryColumnCollation(
                                 field(r, "collation_name"),
                              ),
                           ]),
                        ),
                        otherwise: null,
                     });
                  }
                  return out;
               },
            })),
         );
      default:
         return [];
   }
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
):
   | {
        statements: string[];
        judge(rows: Record<string, unknown>[][]): Map<string, Collation>;
     }
   | undefined {
   switch (registeredDialect(dialect)) {
      case "postgres": {
         const select = columns
            .map(
               (c, i) =>
                  `(SELECT row_to_json(j) FROM (SELECT ${PG_COLLATION_COLUMNS} FROM pg_collation c, pg_database d ` +
                  `WHERE c.oid = (pg_collation_for((SELECT b.${quoteIdentifier(c, dialect)} FROM (${sql}) b WHERE false)))::regcollation ` +
                  `AND d.datname = current_database()) j) AS c${i}`,
            )
            .join(", ");
         return {
            statements: [
               `SELECT row_to_json(x) AS row FROM (SELECT ${select}) x`,
            ],
            judge: ([rows]) => {
               const row = rows?.[0];
               return new Map(
                  columns.map((c, i) => {
                     const judged = row ? field(row, `c${i}`) : undefined;
                     return [
                        c,
                        postgresJudged(
                           typeof judged === "object" && judged !== null
                              ? (judged as Record<string, unknown>)
                              : undefined,
                        ),
                     ];
                  }),
               );
            },
         };
      }
      case "duckdb":
         return {
            statements: [
               "SELECT current_setting('default_collation') AS c",
               DUCKDB_COLLATE_DEFINITIONS,
            ],
            judge: ([setting, defs]) => {
               const binary =
                  !/\bcollate\b/i.test(sql) &&
                  String(setting?.[0]?.c ?? "").trim() === "" &&
                  Number(defs?.[0]?.n ?? 1) === 0;
               const judged: Collation = binary ? "binary" : "unknown";
               return new Map(columns.map((c) => [c, judged]));
            },
         };
      default:
         return undefined;
   }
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
   const knownDialect = registeredDialect(dialect);
   switch (knownDialect) {
      case "postgres":
      case "standardsql":
      case "duckdb":
      case "snowflake":
         return true;
      case "databricks":
      case "trino":
      case "presto":
      case "mysql":
      case "sqlserver":
         return false;
      default:
         unregistered(knownDialect);
         return false;
   }
}

/**
 * Whether a dialect's connections run on DuckDB, whose locked instances
 * refuse caller SQL that names an introspection relation, a DuckLake
 * metadata catalog or an attached system schema: a metadata read's table is
 * held to that same refusal before Publisher reads it as its own.
 */
export function readsThroughDuckDBGate(dialect: string): boolean {
   switch (registeredDialect(dialect)) {
      case "duckdb":
         return true;
      default:
         return false;
   }
}

/** Postgres's `pg_class.relkind`, named. */
const POSTGRES_RELKINDS: Readonly<Record<string, RelationKind>> = {
   r: "table",
   p: "partitioned_table",
   m: "materialized_view",
   v: "view",
   f: "foreign_table",
   i: "index",
   I: "partitioned_index",
   S: "sequence",
   t: "toast_table",
   c: "composite_type",
};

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
):
   | {
        sql: string;
        read(
           rows: Record<string, unknown>[],
        ): RelationKind | "not_found" | "ambiguous";
     }
   | undefined {
   switch (registeredDialect(dialect)) {
      case "postgres":
         return {
            sql:
               "SELECT row_to_json(x) AS row FROM (SELECT c.relkind::text AS kind " +
               `FROM pg_class c WHERE c.oid = to_regclass(${sqlString(TablePath.render(parts, dialect), dialect)})) x`,
            read: ([row]) => {
               const kind = row ? field(row, "kind") : undefined;
               if (typeof kind !== "string") return "not_found";
               return Object.hasOwn(POSTGRES_RELKINDS, kind)
                  ? POSTGRES_RELKINDS[kind]
                  : "relation";
            },
         };
      case "duckdb": {
         const segments = [...parts];
         return {
            sql:
               "SELECT " +
               `(SELECT count(*) FROM duckdb_tables() WHERE NOT internal AND ${duckdbNameMatch(segments, "table_name")}) AS tables, ` +
               `(SELECT count(*) FROM duckdb_views() WHERE NOT internal AND ${duckdbNameMatch(segments, "view_name")}) AS views`,
            read: ([row]) => {
               const tables = row ? catalogNumber(field(row, "tables")) : 0;
               const views = row ? catalogNumber(field(row, "views")) : 0;
               const total = (tables ?? 0) + (views ?? 0);
               if (total === 0) return "not_found";
               if (total > 1) return "ambiguous";
               return tables === 1 ? "table" : "view";
            },
         };
      }
      default:
         return undefined;
   }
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
):
   | "fromCollations"
   | { sql: string; judge(rows: Record<string, unknown>[]): string | null }
   | undefined {
   switch (registeredDialect(dialect)) {
      case "duckdb":
         return "fromCollations";
      case "postgres":
         return {
            sql:
               "SELECT row_to_json(x) AS row FROM (" +
               `SELECT ${PG_COLLATION_IDENTITY} AS id, ${PG_COLLATION_COLUMNS} ${PG_DEFAULT_COLLATION_FROM}) x`,
            judge: ([row]) => {
               const id = row ? field(row, "id") : undefined;
               return typeof id === "string"
                  ? postgresColumnCollation(id, postgresJudged(row))
                  : null;
            },
         };
      case "standardsql": {
         if (parts.length < 2) return undefined;
         return {
            sql:
               `SELECT option_value FROM ${TablePath.render(parts.slice(0, -1), dialect)}.INFORMATION_SCHEMA.TABLE_OPTIONS ` +
               `WHERE table_name = ${sqlString(parts[parts.length - 1], dialect)} ` +
               "AND option_name = 'default_collation_name'",
            // The option's value is a string literal, quotes and all.
            judge: ([row]) => {
               const value = row ? field(row, "option_value") : undefined;
               return bigqueryColumnCollation(
                  typeof value === "string"
                     ? value.replace(/^"(.*)"$/, "$1")
                     : undefined,
               );
            },
         };
      }
      default:
         return undefined;
   }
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
interface StatsRead {
   sql: string;
   method: "catalog" | "counted";
   read(rows: Record<string, unknown>[]): StatsFound;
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
   switch (registeredDialect(dialect)) {
      case "postgres":
         return postgresStatsRead(sqlString(quoted, dialect));
      case "duckdb":
         return {
            sql: `SELECT count(*) AS n FROM ${quoted}`,
            method: "counted",
            read: ([row]) => ({
               rowCount: row ? catalogNumber(field(row, "n")) : null,
               bytes: null,
               lastModified: null,
            }),
         };
      case "standardsql":
         return parts.length < 2
            ? undefined
            : bigqueryStatsRead(parts, dialect);
      case "snowflake":
         return snowflakeStatsRead(parts, dialect);
      default:
         return undefined;
   }
}

/**
 * DuckDB's stats without a count, for a caller that declines one: the
 * table's `estimated_size` from `duckdb_tables()`, for a table in storage
 * DuckDB keeps itself: a database whose `duckdb_databases().type` is
 * `duckdb`, or `motherduck` (the type MotherDuck's documentation shows for
 * its databases, not yet observed here). A table of a catalog an extension
 * attaches (SQLite, Postgres, MySQL) reports that engine's guess instead,
 * which may fall below its rows; DuckLake is read from its own catalog
 * (`ducklake_table_stats.ts`). Those database types share the connection
 * types' spelling, so the SQL reads them from the registry entries, as
 * DuckLake's own catalog read does. It is the rows the
 * table's row groups hold: every committed insert raises it at once, and a
 * delete never lowers it (a checkpoint that drops whole deleted row groups
 * brings it back only so far), so it is never below the live rows, and may
 * be far above them after deletes. The answer says so: `rowCount` is that
 * figure, and `rowCountBand` runs from 0 to it, as DuckLake's runs down by
 * the most its unaccounted deletes could remove. A table in any other
 * storage reads no row (`not_found`), and its caller answers unsupported.
 */
export function duckdbStorageEstimateRead(parts: readonly string[]): {
   sql: string;
   method: "catalog";
   read(rows: Record<string, unknown>[]): StatsNumbers | "not_found";
} {
   return {
      sql:
         "SELECT estimated_size AS n FROM duckdb_tables() " +
         `WHERE NOT internal AND ${duckdbNameMatch([...parts], "table_name")} ` +
         `AND database_name IN (SELECT database_name FROM duckdb_databases() WHERE type IN ('${DUCKDB.type}', '${MOTHERDUCK.type}'))`,
      method: "catalog",
      read: (rows) => {
         if (rows.length !== 1) return "not_found";
         const n = catalogNumber(field(rows[0], "n"));
         if (n === null || n < 0) return "not_found";
         return {
            rowCount: n,
            rowCountBand: { low: 0, high: n },
            bytes: null,
            lastModified: null,
         };
      },
   };
}

/**
 * Postgres, over a table's leaves (the table itself, or every leaf partition
 * of a partitioned table, summed): `reltuples` (the planner's estimate, -1
 * on a leaf never analyzed), that estimate scaled to the leaf's current
 * pages as the planner scales it (only where `relpages` is positive), the
 * statistics collector's live-row count, and the total relation size. The
 * scaled estimate leads; the band is the spread of the three. A sum counts
 * only when every leaf has its part; a table with pages and no estimate but
 * an empty live count has no row count. Only a table, a partitioned table or
 * a materialized view has stats.
 */
function postgresStatsRead(quotedLiteral: string): StatsRead {
   const pages =
      "(pg_relation_size(l.oid) / current_setting('block_size')::float8)";
   return {
      sql:
         "SELECT row_to_json(x) AS row FROM (" +
         "SELECT t.relkind::text AS kind, count(l.oid) AS leaves, " +
         "count(l.oid) FILTER (WHERE l.reltuples >= 0) AS analyzed, " +
         "sum(l.reltuples) FILTER (WHERE l.reltuples >= 0) AS reltuples, " +
         `sum(CASE WHEN l.reltuples >= 0 AND l.relpages > 0 THEN l.reltuples / l.relpages * ${pages} ` +
         "WHEN l.reltuples >= 0 THEN l.reltuples END) AS scaled, " +
         "count(s.n_live_tup) AS counted, sum(s.n_live_tup)::float8 AS live, " +
         "sum(pg_relation_size(l.oid))::float8 AS heap, " +
         "sum(pg_total_relation_size(l.oid))::float8 AS bytes " +
         "FROM pg_class t LEFT JOIN LATERAL (" +
         "SELECT c.oid, c.reltuples::float8 AS reltuples, c.relpages::float8 AS relpages FROM pg_class c " +
         "WHERE (t.relkind = 'p' AND c.oid IN (SELECT relid FROM pg_partition_tree(t.oid) WHERE isleaf)) " +
         "OR (t.relkind IN ('r', 'm') AND c.oid = t.oid)) l ON true " +
         "LEFT JOIN pg_stat_all_tables s ON s.relid = l.oid " +
         `WHERE t.oid = to_regclass(${quotedLiteral}) GROUP BY t.relkind) x`,
      method: "catalog",
      read: ([row]) => {
         if (!row) return "not_found";
         const kind = String(field(row, "kind") ?? "");
         if (!["r", "p", "m"].includes(kind)) {
            return {
               notATable: relationKindWords(
                  Object.hasOwn(POSTGRES_RELKINDS, kind)
                     ? POSTGRES_RELKINDS[kind]
                     : "relation",
               ),
            };
         }
         return postgresStatsNumbers(row);
      },
   };
}

/** {@link postgresStatsRead}'s numbers, from its one row. */
function postgresStatsNumbers(row: Record<string, unknown>): StatsNumbers {
   const n = (k: string) => catalogNumber(field(row, k));
   const leaves = n("leaves") ?? 0;
   const every = (k: string) => (n(k) ?? 0) === leaves;
   const tuples = every("analyzed") ? (n("reltuples") ?? 0) : undefined;
   const scaled = every("analyzed") ? (n("scaled") ?? 0) : undefined;
   const live = every("counted") ? (n("live") ?? 0) : undefined;
   // Pages but no estimate and no live rows counted: nothing to say.
   const silent =
      tuples === undefined && (n("heap") ?? 0) > 0 && !live ? true : false;
   const estimates = silent
      ? []
      : [tuples, scaled, live]
           .filter((v): v is number => v !== undefined)
           .map(Math.round);
   const value = silent ? undefined : (scaled ?? tuples ?? live);
   return {
      rowCount: value === undefined ? null : Math.round(value),
      ...(estimates.length > 0
         ? {
              rowCountBand: {
                 low: Math.min(...estimates),
                 high: Math.max(...estimates),
              },
           }
         : {}),
      bytes: n("bytes"),
      lastModified: null,
   };
}

/**
 * BigQuery's `__TABLES__.type` (a table, a view, an external table), named
 * as a table read with `include=collations` names the same relation.
 */
const BIGQUERY_TABLE_TYPES: Readonly<Record<string, RelationKind>> = {
   "1": "table",
   "2": "view",
   "3": "foreign_table",
};

/**
 * BigQuery: the dataset's own `__TABLES__`, which an account scoped to that
 * dataset may read (the region-wide `TABLE_STORAGE` view refuses it).
 * Exact: BigQuery keeps the counts, for a table; a view's or an external
 * table's row count reads 0, so neither has stats.
 */
function bigqueryStatsRead(
   parts: readonly string[],
   dialect: string,
): StatsRead {
   const table = parts[parts.length - 1];
   return {
      sql:
         "SELECT row_count, size_bytes, last_modified_time, type " +
         `FROM ${TablePath.render(parts.slice(0, -1), dialect)}.__TABLES__ ` +
         `WHERE table_id = ${sqlString(table, dialect)}`,
      method: "catalog",
      read: ([row]) => {
         if (row === undefined) return "not_found";
         const type = String(field(row, "type") ?? "1");
         if (type !== "1") {
            return {
               notATable: relationKindWords(
                  BIGQUERY_TABLE_TYPES[type] ?? "relation",
                  dialect,
               ),
            };
         }
         return {
            rowCount: catalogNumber(field(row, "row_count")),
            bytes: catalogNumber(field(row, "size_bytes")),
            lastModified: catalogInstant(field(row, "last_modified_time")),
         };
      },
   };
}

/**
 * Snowflake: `ROW_COUNT`, `BYTES` and `LAST_ALTERED` from the database's
 * `INFORMATION_SCHEMA.TABLES`, its name and schema matched exactly as the
 * catalog stores them (the path's parts arrive folded, as Snowflake folds an
 * unquoted name), the database quoted the same way. Exact, for a base
 * table; a view keeps none.
 */
function snowflakeStatsRead(
   parts: readonly string[],
   dialect: string,
): StatsRead {
   const table = parts[parts.length - 1];
   const schema = parts.length > 1 ? parts[parts.length - 2] : undefined;
   const catalog =
      parts.length > 2
         ? `${TablePath.render(parts.slice(0, -2), dialect)}.`
         : "";
   return {
      sql:
         'SELECT row_count AS "row_count", bytes AS "bytes", last_altered AS "last_altered", table_type AS "table_type" ' +
         `FROM ${catalog}information_schema.tables ` +
         `WHERE table_name = ${sqlString(table, dialect)}` +
         (schema ? ` AND table_schema = ${sqlString(schema, dialect)}` : ""),
      method: "catalog",
      read: (rows) => {
         if (rows.length === 0) return "not_found";
         if (rows.length > 1) return "ambiguous";
         const type = String(field(rows[0], "table_type") ?? "BASE TABLE");
         if (type !== "BASE TABLE") return { notATable: type.toLowerCase() };
         return {
            rowCount: catalogNumber(field(rows[0], "row_count")),
            bytes: catalogNumber(field(rows[0], "bytes")),
            lastModified: catalogInstant(field(rows[0], "last_altered")),
         };
      },
   };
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
         return dialect === SQLSERVER.type
            ? `CAST('${text}' AS date)`
            : `DATE '${text}'`;
      case "timestamp":
      case "timestamptz":
         if (!MARK_TIMESTAMP.test(text)) {
            throw new Error(`not a timestamp mark: ${text}`);
         }
         return timestampLiteral(text, type === "timestamptz", dialect);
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
   const knownDialect = registeredDialect(dialect);
   switch (knownDialect) {
      case "duckdb":
         return numeric
            ? `NOT isfinite(${column}::DOUBLE)`
            : `NOT isfinite(${column})`;
      case "postgres":
         // numeric and float8 both spell NaN and ±Infinity so (numeric's
         // infinities since 14); isfinite() reads only dates and timestamps.
         return numeric
            ? `${column}::text IN ('NaN', 'Infinity', '-Infinity')`
            : `NOT isfinite(${column})`;
      case "standardsql":
         // A NUMERIC holds no such value; a FLOAT64 may. Dates and
         // timestamps are always finite.
         return numeric
            ? `(IS_NAN(CAST(${column} AS FLOAT64)) OR IS_INF(CAST(${column} AS FLOAT64)))`
            : undefined;
      case "snowflake":
         return numeric
            ? `${column}::FLOAT IN ('NaN'::FLOAT, 'inf'::FLOAT, '-inf'::FLOAT)`
            : undefined;
      case "databricks":
         // A DOUBLE or FLOAT may hold them; a decimal casts to a finite
         // double. Dates and timestamps are always finite.
         return numeric
            ? `(isnan(CAST(${column} AS DOUBLE)) OR abs(CAST(${column} AS DOUBLE)) = double('Infinity'))`
            : undefined;
      case "trino":
      case "presto":
      case "mysql":
      case "sqlserver":
         return undefined;
      default:
         unregistered(knownDialect);
         return undefined;
   }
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
   const knownDialect = registeredDialect(dialect);
   switch (knownDialect) {
      case "duckdb":
         return column;
      case "postgres":
         return `${column} COLLATE "C"`;
      case "standardsql":
      case "snowflake":
         return `COLLATE(${column}, '')`;
      case "databricks":
      case "trino":
      case "presto":
      case "mysql":
      case "sqlserver":
         return undefined;
      default:
         unregistered(knownDialect);
         return undefined;
   }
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

/** {@link watermarkLiteralSql}'s timestamp: a UTC instant when `zoned`. */
function timestampLiteral(
   text: string,
   zoned: boolean,
   dialect: string,
): string {
   const knownDialect = registeredDialect(dialect);
   switch (knownDialect) {
      case "snowflake":
         return zoned
            ? `'${text} +00:00'::TIMESTAMP_TZ`
            : `'${text}'::TIMESTAMP_NTZ`;
      // Malloy's `timestamp` on BigQuery is its TIMESTAMP, a UTC instant
      // (the dialect maps DATETIME to `sql native`, rendered above), so its
      // literal names UTC explicitly.
      case "standardsql":
         return `TIMESTAMP '${text}+00'`;
      case "postgres":
         return zoned ? `TIMESTAMPTZ '${text}+00:00'` : `TIMESTAMP '${text}'`;
      case "duckdb":
      case "databricks":
      case "trino":
      case "presto":
      case "mysql":
         return zoned ? `TIMESTAMPTZ '${text}+00'` : `TIMESTAMP '${text}'`;
      case "sqlserver":
         return zoned
            ? `CAST('${text}+00:00' AS datetimeoffset(7))`
            : `CAST('${text}' AS datetime2(7))`;
      default:
         unregistered(knownDialect);
         return zoned ? `TIMESTAMPTZ '${text}+00'` : `TIMESTAMP '${text}'`;
   }
}
