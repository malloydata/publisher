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

/** The Malloy types a watermark may be; a string only when it compares exactly. */
const TEMPORAL = new Set(["date", "timestamp", "timestamptz"]);

/**
 * Why a column of Malloy type `type` cannot be a watermark
 * (`extract-watermark-unsupported`), or undefined when it can: a date, a
 * timestamp, a timestamptz or a number; a string only when it is declared
 * `compare="exact"` (`exact`), so origin and copy order it alike, and with no
 * `lookback=`.
 */
export function watermarkProblem(
   type: string,
   exact: boolean,
   lookbackSeconds: number | undefined,
): string | undefined {
   if (TEMPORAL.has(type) || type === "number") return undefined;
   if (type === "string") {
      if (!exact) {
         return 'a string watermark is read only when it is declared #(column) compare="exact", so the origin and the copy order it alike';
      }
      if (lookbackSeconds !== undefined) {
         return "lookback= does not apply to a string watermark";
      }
      return undefined;
   }
   return `a ${type} column cannot be a watermark: a watermark is a date, a timestamp, a timestamptz, a number, or a string declared #(column) compare="exact"`;
}

/** A double-quoted DuckDB identifier. */
const ident = (name: string) => `"${name.replace(/"/g, '""')}"`;

/**
 * The DuckDB statement answering one row, `mark`, the high-water mark of
 * `column` in `relation` (quoted, read at `snapshot`) less `lookbackSeconds`,
 * as text: a date `YYYY-MM-DD`; a timestamp `YYYY-MM-DD HH:MM:SS.ffffff`
 * (a timestamptz in UTC); a number as DuckDB writes it exactly; a string as
 * it is. NULL when every value is NULL. The session reads in UTC.
 */
export function markSql(
   relation: string,
   snapshot: number,
   column: string,
   type: string,
   lookbackSeconds: number | undefined,
): string {
   const c = ident(column);
   const back = lookbackSeconds ?? 0;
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
         expr = back > 0 ? `(max(${c}) - ${back})::VARCHAR` : `max(${c})::VARCHAR`;
         break;
      default:
         expr = `max(${c})::VARCHAR`;
   }
   return `SELECT ${expr} AS mark FROM ${relation} AT (VERSION => ${snapshot})`;
}

/** A SQL string literal, `'` doubled, and `\` doubled where the dialect escapes with it. */
function stringLiteral(value: string, dialect: string): string {
   const backslash = dialect === "bigquery" || dialect === "mysql";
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
