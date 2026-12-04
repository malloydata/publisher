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

/**
 * The watermark type a column of Malloy type `type` is read as: its Malloy
 * type, except a civil (zone-less) datetime Malloy has no type for (a `sql
 * native` column whose origin type is `datetime`, as BigQuery's DATETIME
 * arrives), which is a naive `timestamp`: its mark is a naive timestamp, and
 * its literal the origin's own (`DATETIME '…'`).
 */
export function watermarkType(
   type: string,
   originType: string | undefined,
): string {
   return type === "sql native" && originType === "datetime"
      ? "timestamp"
      : type;
}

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
         expr = `strftime(max(${c}) FILTER (WHERE isfinite(${c})) - INTERVAL (${Math.ceil(back / 86400)}) DAY, '%Y-%m-%d')`;
         break;
      case "timestamp":
         expr = `strftime(max(${c}) FILTER (WHERE isfinite(${c})) - INTERVAL (${back}) SECOND, '%Y-%m-%d %H:%M:%S.%f')`;
         break;
      case "timestamptz":
         expr = `strftime(timezone('UTC', max(${c}) FILTER (WHERE isfinite(${c}))) - INTERVAL (${back}) SECOND, '%Y-%m-%d %H:%M:%S.%f')`;
         break;
      case "number": {
         const finiteMax = `max(${c}) FILTER (WHERE isfinite(${c}::DOUBLE))`;
         expr =
            lookback.number !== undefined &&
            NUMERIC_LOOKBACK.test(lookback.number)
               ? `(${finiteMax} - ${lookback.number})::VARCHAR`
               : `${finiteMax}::VARCHAR`;
         break;
      }
      default:
         expr = `max(${c})::VARCHAR`;
   }
   return `SELECT ${expr} AS mark FROM ${relation} AT (VERSION => ${snapshot})`;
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
   bound: DeltaBound = {},
): string {
   if (literal === undefined) return selectSQL;
   return `SELECT * FROM (${selectSQL}) AS __d WHERE ${deltaPredicate(quotedColumn, literal, bound)}`;
}

/** How a delta's bound reads its column, in the dialect it runs in. */
export interface DeltaBound {
   /** The predicate for a non-finite watermark (NaN, ±Infinity), which is in every delta as a NULL is. */
   nonFinite?: string;
   /** The column as compared with the mark, when not as is: a string's bytewise form. */
   compared?: string;
}

/**
 * The rows a delta holds, and a range replace deletes: at or past
 * `literal`, and every one whose watermark is NULL or (with `nonFinite`)
 * NaN or infinite, which no mark bounds.
 */
export function deltaPredicate(
   quotedColumn: string,
   literal: string,
   bound: DeltaBound = {},
): string {
   return `${quotedColumn} IS NULL${bound.nonFinite ? ` OR ${bound.nonFinite}` : ""} OR ${bound.compared ?? quotedColumn} >= ${literal}`;
}
