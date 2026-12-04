// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An incremental extract's watermark (docs/extracts.md, "Incremental
 * extracts"): which output column types may be one, the high-water mark a
 * build derives from the data at its base snapshot (less `lookback=`), and
 * that mark as a literal in each dialect a delta is bounded in.
 *
 * - The mark is computed in DuckDB over the stored copy and read back as
 *   text, so a number never passes through a JavaScript `Number` and a
 *   timestamp keeps its microseconds.
 * - A `timestamptz` mark is a UTC instant, and its literal names its zone in
 *   every dialect, so no session zone at the origin decides what it means.
 *   A naive `timestamp` literal is compared with a naive column as written.
 * - A row whose watermark is NULL is in every delta: the delta reads
 *   `wm IS NULL OR wm >= <mark>`, and a range replace deletes the same.
 *
 * Pure.
 */

/** The temporal Malloy types a watermark may be. */
const TEMPORAL = new Set(["date", "timestamp", "timestamptz"]);

/** A `lookback=` written as a number, in the column's own units. */
const NUMERIC_LOOKBACK = /^\d+(\.\d+)?$/;

/** A watermark's `lookback=`, read for its type. */
export type Lookback = { seconds?: number; number?: string };

/**
 * What a column of Malloy type `type` takes as a watermark with `lookback`
 * (as written), or why it cannot be one (`extract-watermark-unsupported`):
 *
 * - `type`: a date, a timestamp or a timestamptz, a number, or a string
 *   declared `compare="exact"` (`exact`), so the origin and the copy order
 *   it alike; any other type is refused;
 * - `lookback`: a duration on a temporal watermark (`seconds`, read by
 *   `durationSeconds`), a number in the column's own units on a numeric
 *   one, and none on a string; one that does not fit is refused.
 */
export function watermarkLookback(
   type: string,
   exact: boolean,
   lookback: string | undefined,
   durationSeconds: (text: string) => number | undefined,
): { problem: "type" | "lookback" } | { lookback: Lookback } {
   if (TEMPORAL.has(type)) {
      if (lookback === undefined) return { lookback: {} };
      const seconds = durationSeconds(lookback);
      return seconds === undefined
         ? { problem: "lookback" }
         : { lookback: { seconds } };
   }
   if (type === "number") {
      if (lookback === undefined) return { lookback: {} };
      return NUMERIC_LOOKBACK.test(lookback)
         ? { lookback: { number: lookback } }
         : { problem: "lookback" };
   }
   if (type === "string" && exact) {
      return lookback === undefined
         ? { lookback: {} }
         : { problem: "lookback" };
   }
   return { problem: "type" };
}

/** A double-quoted DuckDB identifier. */
const ident = (name: string) => `"${name.replace(/"/g, '""')}"`;

/**
 * The DuckDB statement answering one row, `mark`, the high-water mark of
 * `column` in `relation` (quoted, read at `snapshot`) less `lookback`, as
 * text: a date `YYYY-MM-DD`; a timestamp `YYYY-MM-DD HH:MM:SS.ffffff` (a
 * timestamptz in UTC); a number as DuckDB writes it exactly; a string as
 * it is. NULL when every value is NULL. The session reads in UTC.
 */
export function markSql(
   relation: string,
   snapshot: number,
   column: string,
   type: string,
   lookback: Lookback,
): string {
   const c = ident(column);
   const back = lookback.seconds ?? 0;
   let expr: string;
   switch (type) {
      case "date":
         expr = `strftime(max(${c}) - INTERVAL (${Math.ceil(back / 86400)}) DAY, '%Y-%m-%d')`;
         break;
      case "timestamp":
         expr = `strftime(max(${c}) - INTERVAL (${back}) SECOND, '%Y-%m-%d %H:%M:%S.%f')`;
         break;
      case "timestamptz":
         expr = `strftime(timezone('UTC', max(${c})) - INTERVAL (${back}) SECOND, '%Y-%m-%d %H:%M:%S.%f')`;
         break;
      case "number":
         expr =
            lookback.number !== undefined && NUMERIC_LOOKBACK.test(lookback.number)
               ? `(max(${c}) - ${lookback.number})::VARCHAR`
               : `max(${c})::VARCHAR`;
         break;
      default:
         expr = `max(${c})::VARCHAR`;
   }
   return `SELECT ${expr} AS mark FROM ${relation} AT (VERSION => ${snapshot})`;
}

/** BigQuery, by its Malloy dialect name. */
const BIGQUERY = new Set(["standardsql", "bigquery"]);

/**
 * The Malloy dialects a naive `timestamp` watermark's bound is read exactly
 * in: the literal is naive and compared with a naive column as written
 * (Postgres, DuckDB), the zone is UTC by definition (BigQuery's TIMESTAMP),
 * or the session's zone is pinned to UTC (Snowflake's passthrough session).
 */
const NAIVE_EXACT_DIALECTS = new Set([
   "postgres",
   "duckdb",
   "snowflake",
   ...BIGQUERY,
]);

/** Whether a naive `timestamp` watermark's bound reads exactly in `dialect`. */
export function naiveTimestampExact(dialect: string): boolean {
   return NAIVE_EXACT_DIALECTS.has(dialect);
}

/** A SQL string literal, `'` doubled, and `\` doubled where the dialect escapes with it. */
function stringLiteral(value: string, dialect: string): string {
   const backslash = BIGQUERY.has(dialect) || dialect === "mysql";
   const body = (backslash ? value.replace(/\\/g, "\\\\") : value).replace(
      /'/g,
      "''",
   );
   return `'${body}'`;
}

const NUMBER = /^-?\d+(\.\d+)?([eE][-+]?\d+)?$/;
const DATE = /^\d{4}-\d{2}-\d{2}$/;
const TIMESTAMP = /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(\.\d{1,9})?$/;

/**
 * The mark `text` (as {@link markSql} writes it) as a literal of Malloy type
 * `type` in `dialect`; throws when the text is not what the mark's type
 * writes, rather than paste it.
 */
export function watermarkLiteral(
   type: string,
   text: string,
   dialect: string,
): string {
   switch (type) {
      case "date":
         if (!DATE.test(text)) throw new Error(`not a date mark: ${text}`);
         return `DATE '${text}'`;
      case "timestamp":
         if (!TIMESTAMP.test(text)) {
            throw new Error(`not a timestamp mark: ${text}`);
         }
         return dialect === "snowflake"
            ? `'${text}'::TIMESTAMP_NTZ`
            : `TIMESTAMP '${text}'`;
      case "timestamptz":
         if (!TIMESTAMP.test(text)) {
            throw new Error(`not a timestamp mark: ${text}`);
         }
         switch (dialect) {
            case "postgres":
               return `TIMESTAMPTZ '${text}+00:00'`;
            case "standardsql":
            case "bigquery":
               return `TIMESTAMP '${text}+00:00'`;
            case "snowflake":
               return `'${text} +00:00'::TIMESTAMP_TZ`;
            default:
               return `TIMESTAMPTZ '${text}+00'`;
         }
      case "number":
         if (!NUMBER.test(text)) throw new Error(`not a number mark: ${text}`);
         return text;
      default:
         return stringLiteral(text, dialect);
   }
}

/**
 * The rows of `selectSQL` (in its dialect) a delta reads: those at or past
 * `literal` on `column`, and every one whose watermark is NULL. With no
 * mark (every stored watermark NULL), every row.
 */
export function deltaSql(
   selectSQL: string,
   quotedColumn: string,
   literal: string | undefined,
): string {
   if (literal === undefined) return selectSQL;
   return `SELECT * FROM (${selectSQL}) AS __d WHERE ${quotedColumn} IS NULL OR ${quotedColumn} >= ${literal}`;
}
