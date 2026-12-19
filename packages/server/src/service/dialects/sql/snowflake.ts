// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Snowflake's SQL text: its per-database `INFORMATION_SCHEMA`, its
 * backslash-escaping literal, its typed timestamps, a transaction as one
 * Snowflake Scripting block, and the read-cost and query-tag statements.
 */

import {
   duckdbLiteral,
   quoteIdentifier,
   sqlString as dialectString,
   TablePath,
} from "../../core/quoting";
import {
   escapeStringBody,
   QUOTE_DOUBLED_BACKSLASH,
} from "../../materialization/domain/sql_literal";
import {
   catalogInstant,
   catalogNumber,
   type DialectSql,
   field,
   informationSchemaColumnsProbe,
   type StatsRead,
   UNREGISTERED_SQL,
} from "./port";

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
 * How much session history to admit before filtering. Set explicitly because the
 * default is 100 and applies before the `WHERE` — see {@link snowflakeCostSQL}.
 */
const SNOWFLAKE_HISTORY_LIMIT = 10_000;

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
      WHERE QUERY_TAG = ${dialectString(queryTag, "snowflake")}
        AND EXECUTION_STATUS = 'SUCCESS'`;
}

/**
 * Snowflake: the statement that sets `tag` as the `QUERY_TAG` of the build's
 * session, sent through the DuckDB passthrough on the secret `secretName`.
 *
 * <b>Written as Snowflake's own literal, not by doubling quotes.</b> A
 * property value may contain a backslash — the contract admits printable
 * ASCII except `"` — and JSON renders one as `\\`. Snowflake treats
 * backslash as an escape inside a single-quoted literal, so quote-doubling alone
 * delivers `\` where the JSON needed `\\`, and the stored tag no longer parses:
 * unqueryable in `QUERY_HISTORY`, which is the entire purpose of tagging, and
 * silent because the statement itself succeeds.
 */
export function snowflakeSetQueryTagStatement(
   tag: string,
   secretName: string,
): string {
   const inner = `ALTER SESSION SET QUERY_TAG = ${dialectString(tag, "snowflake")}`;
   // The outer literal is parsed by DuckDB, so it is DuckDB's literal.
   return `SELECT * FROM snowflake_query(${duckdbLiteral(inner)}, ${duckdbLiteral(secretName)})`;
}

/**
 * Snowflake: `ROW_COUNT`, `BYTES` and `LAST_ALTERED` from the database's
 * `INFORMATION_SCHEMA.TABLES`, its name and schema matched exactly as the
 * catalog stores them (the path's parts arrive folded, as Snowflake folds an
 * unquoted name), the database quoted the same way. Exact, for a base
 * table; a view keeps none.
 */
function snowflakeStatsRead(
   row: DialectSql,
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
         `WHERE table_name = ${row.literal(table, dialect)}` +
         (schema ? ` AND table_schema = ${row.literal(schema, dialect)}` : ""),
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

export const SNOWFLAKE_SQL: DialectSql = Object.freeze({
   ...UNREGISTERED_SQL,
   escape: (value: string) => escapeStringBody(value, QUOTE_DOUBLED_BACKSLASH),
   relationProbe(this: DialectSql, segments: string[], dialect: string) {
      // Quoted identifiers keep their case, so the match is exact.
      const lit = (v: string) => this.literal(v, dialect);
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
         `WHERE TABLE_SCHEMA = ${schema} AND TABLE_NAME = ${lit(segments[segments.length - 1])}`
      );
   },
   watermarkText: (malloyType: "date" | "timestamp", expression: string) =>
      malloyType === "date"
         ? `TO_CHAR(${expression}, 'YYYY-MM-DD')`
         : `TO_CHAR(CONVERT_TIMEZONE('UTC', ${expression})::TIMESTAMP_NTZ, ` +
           `'YYYY-MM-DD HH24:MI:SS.FF9')`,
   targetColumnsProbe(this: DialectSql, segments, dialect, alias, typeAlias) {
      return informationSchemaColumnsProbe(
         this,
         segments,
         dialect,
         alias,
         typeAlias,
         true,
      );
   },
   transactsInScriptingBlock: true,
   readsTableMetadata: true,
   tableStatsRead(this: DialectSql, parts, dialect) {
      return snowflakeStatsRead(this, parts, dialect);
   },
   timestampLiteral: (text: string, zoned: boolean) =>
      zoned ? `'${text} +00:00'::TIMESTAMP_TZ` : `'${text}'::TIMESTAMP_NTZ`,
   nonFiniteWatermark: (column: string, numeric: boolean) =>
      numeric
         ? `${column}::FLOAT IN ('NaN'::FLOAT, 'inf'::FLOAT, '-inf'::FLOAT)`
         : undefined,
   bytewiseWatermark: (column: string) => `COLLATE(${column}, '')`,
} satisfies DialectSql);
