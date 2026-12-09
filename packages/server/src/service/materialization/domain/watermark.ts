// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The watermark and lookback rule of an incremental table, for both
 * mechanisms: which column types may be a watermark, which `lookback=` each
 * takes, and which rows a delta reads.
 *
 * The two mechanisms share the declaration (`refresh="incremental"`,
 * `watermark=`, `merge_key=`, `lookback=`), one range and one NULL rule. A
 * delta reads the rows from the previous mark less `lookback=` through
 * the new mark, the data's newest value when the read starts
 * ({@link deltaPredicate}). A row whose watermark is NULL falls in no
 * range, so it is in every delta, and a range replace deletes the same.
 * They differ, by design, in what follows from a table's being stored
 * live-equal or being a write-once generation:
 *
 * | | stored table | extract |
 * |---|---|---|
 * | watermark types | {@link STORED_WATERMARK_TYPES} | a date, timestamp or timestamptz, a number, or a `compare="exact"` string ({@link watermarkLookback}) |
 * | `lookback=` | a duration, on a date or timestamp watermark, with a `merge_key=` ({@link STORED_LOOKBACK_TYPES}, at most {@link MAX_LOOKBACK_SECONDS}; the planner's rule 13, plan/incremental_policy.ts) | a duration on a temporal watermark, a number in the column's own units on a numeric one, none on a string; no `merge_key=` needed |
 * | previous mark | the run store's recorded boundary, capped by the newest stored value (run/incremental_apply.ts) | the boundary its base generation recorded in its snapshot's tag (domain/extract_snapshots.ts), else the copy's newest value at the base snapshot ({@link markSql}) |
 * | new mark | the source's newest value, read before the delta and recorded once it commits; a non-finite one is refused | the read's own snapshot, and the copy's newest finite value recorded as the generation's boundary; NaN and ±Infinity rows are in every delta as NULL ones are |
 *
 * In both, a recorded date or timestamp mark is a value at or below a cap on
 * the run's clock ({@link markCap}): a future-stamped row moves no mark,
 * while every read runs through the data's newest value.
 *
 * For an extract:
 *
 * - The mark is computed in DuckDB over the stored copy and read back as
 *   text, so a number never passes through a JavaScript `Number` and a
 *   timestamp keeps its microseconds.
 * - A `timestamptz` mark is a UTC instant, and its literal names its zone in
 *   every dialect, so no session zone at the origin decides what it means.
 *   A naive `timestamp` literal is compared with a naive column as written.
 *
 * Pure.
 */

import { freshnessWindowSeconds } from "./freshness";

/**
 * The Malloy types a stored table's watermark may be: a `>`/`<=` range is
 * built over it and its bound rendered as a literal in every dialect.
 * Struct and array columns never reach the output schema, so they fail name
 * resolution instead.
 */
export const STORED_WATERMARK_TYPES: ReadonlySet<string> = new Set([
   "number",
   "string",
   "date",
   "timestamp",
]);

/** Whether a stored table's watermark of Malloy type `malloyType` can be bounded. */
export function isRenderableWatermarkType(malloyType: string): boolean {
   return STORED_WATERMARK_TYPES.has(malloyType);
}

/**
 * The watermark types a stored table's `lookback=` may move back: a
 * duration is time.
 */
export const STORED_LOOKBACK_TYPES: ReadonlySet<string> = new Set([
   "date",
   "timestamp",
]);

/** The longest `lookback=` a stored table may declare: 365 days. */
export const MAX_LOOKBACK_SECONDS = 365 * 86_400;

/** The temporal Malloy types an extract's watermark may be. */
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
type Lookback = { seconds?: number; number?: string };

/**
 * What an extract's column of Malloy type `type` takes as a watermark with `lookback`
 * (as written), or why it cannot be one (`extract-watermark-unsupported`):
 *
 * - `type`: a date, a timestamp or a timestamptz, a number, or a string
 *   declared `compare="exact"` (`exact`), so the origin and the copy order
 *   it alike; any other type is refused;
 * - `lookback`: a duration on a temporal watermark (`seconds`, read by
 *   `freshnessWindowSeconds`), a number in the column's own units on a numeric
 *   one, and none on a string; one that does not fit is refused.
 */
export function watermarkLookback(
   type: string,
   exact: boolean,
   lookback: string | undefined,
): { problem: "type" | "lookback" } | { lookback: Lookback } {
   if (TEMPORAL.has(type)) {
      if (lookback === undefined) return { lookback: {} };
      const seconds = freshnessWindowSeconds(lookback);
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

/**
 * `max(column)` (`column` quoted, DuckDB) over the values a watermark of
 * Malloy type `type` can be bounded by: never NaN or ±Infinity, and none
 * past `atMost` (a DuckDB literal, a clock) when given, so the result is
 * always a value the data holds, and a row stamped in the future is never
 * it.
 */
export function finiteMaxSql(
   column: string,
   type: string,
   atMost?: string,
): string {
   const finite =
      type === "number"
         ? `isfinite(${column}::DOUBLE)`
         : TEMPORAL.has(type)
           ? `isfinite(${column})`
           : undefined;
   const terms = [finite, atMost && `${column} <= ${atMost}`].filter(Boolean);
   return terms.length > 0
      ? `max(${column}) FILTER (WHERE ${terms.join(" AND ")})`
      : `max(${column})`;
}

/** The widest a zone-less watermark's wall time can run ahead of UTC's, west of it: UTC−12. */
const ZONELESS_MARGIN_MS = 12 * 3600 * 1000;

/**
 * The cap on a recorded mark of a date or timestamp watermark of Malloy type
 * `type` at the clock `now`, in both mechanisms: a mark is the newest value
 * at or below it, so it is always one the data holds, and a row stamped in
 * the future is never it. A `timestamptz` is an instant, capped at `now`. A
 * zone-less `timestamp` or `date` may be any zone's wall time, so it is
 * capped at `now` less twelve hours, the widest any zone runs behind UTC.
 * Undefined for a number or string, which have no clock. Only the mark is
 * capped, never a read: a row past the cap is read, and read again by each
 * run until the cap passes it.
 */
export function markCap(type: string, now: Date): Date | undefined {
   switch (markRule(type)) {
      case "zoned_clock":
         return now;
      case "zoneless_clock_minus_12h":
         return new Date(now.getTime() - ZONELESS_MARGIN_MS);
      case "newest_value":
         return undefined;
   }
}

/**
 * The rule a mark of a watermark of type `type` is recorded under, as the
 * manifest reports it (`markRule`): `zoned_clock`, a `timestamptz` capped at
 * the run's UTC clock; `zoneless_clock_minus_12h`, a zone-less `timestamp`
 * or `date` capped twelve hours behind it; `newest_value`, a number or
 * string, which has no clock and is the newest value. A mark recorded by a
 * release before this field reads as `unknown` ({@link readMarkRule}).
 */
export type MarkRule =
   | "zoned_clock"
   | "zoneless_clock_minus_12h"
   | "newest_value";

/** The rule {@link markCap} applies to a mark of type `type`. */
export function markRule(type: string): MarkRule {
   if (!TEMPORAL.has(type)) return "newest_value";
   return type === "timestamptz" ? "zoned_clock" : "zoneless_clock_minus_12h";
}

const MARK_RULES: ReadonlySet<string> = new Set<MarkRule>([
   "zoned_clock",
   "zoneless_clock_minus_12h",
   "newest_value",
]);

/**
 * A recorded mark's rule as stored or echoed; undefined, reported as
 * `unknown`, when there is none (a mark an earlier release recorded) or it
 * is not one this release knows.
 */
export function readMarkRule(value: unknown): MarkRule | undefined {
   return typeof value === "string" && MARK_RULES.has(value)
      ? (value as MarkRule)
      : undefined;
}

/** {@link markCap} as a mark's text, as {@link markSql} writes one, in UTC. */
export function capText(type: string, now: Date): string | undefined {
   const cap = markCap(type, now);
   if (cap === undefined) return undefined;
   const iso = cap.toISOString();
   return type === "date"
      ? iso.slice(0, 10)
      : iso.slice(0, 23).replace("T", " ");
}

/**
 * The DuckDB statement answering one row, `mark`: `value` (a DuckDB
 * expression of Malloy type `type`, read `from`, a FROM clause, when given)
 * less `lookback`, as text: a date `YYYY-MM-DD`; a timestamp
 * `YYYY-MM-DD HH:MM:SS.ffffff` (a timestamptz in UTC); a number as DuckDB
 * writes it exactly; a string as it is. NULL when `value` is. The session
 * reads in UTC.
 */
export function markSql(
   value: string,
   type: string,
   lookback: Lookback = {},
   from = "",
): string {
   const back = lookback.seconds ?? 0;
   let expr: string;
   switch (type) {
      case "date":
         expr = `strftime(${value} - INTERVAL (${Math.ceil(back / 86400)}) DAY, '%Y-%m-%d')`;
         break;
      case "timestamp":
         expr = `strftime(${value} - INTERVAL (${back}) SECOND, '%Y-%m-%d %H:%M:%S.%f')`;
         break;
      case "timestamptz":
         expr = `strftime(timezone('UTC', ${value}) - INTERVAL (${back}) SECOND, '%Y-%m-%d %H:%M:%S.%f')`;
         break;
      case "number":
         expr =
            lookback.number !== undefined &&
            NUMERIC_LOOKBACK.test(lookback.number)
               ? `(${value} - ${lookback.number})::VARCHAR`
               : `${value}::VARCHAR`;
         break;
      default:
         expr = `${value}::VARCHAR`;
   }
   return `SELECT ${expr} AS mark${from ? ` ${from}` : ""}`;
}

/** How a delta's bound reads its column, in the dialect it runs in. */
export interface DeltaBound {
   /** The predicate for a non-finite watermark (NaN, ±Infinity), which is in every delta as a NULL is. */
   nonFinite?: string;
   /** The column as compared with the mark, when not as is: a string's bytewise form. */
   compared?: string;
}

/**
 * The range a delta reads on its watermark, each end a literal in the
 * dialect it runs in: from `from` (the previous mark, less `lookback=`),
 * inclusive, through `through` (the new mark). Both ends are read again
 * safely: every incremental write replaces the range it reads, or merges by
 * key. An end left out does not bound it; at
 * least one is given.
 */
export type DeltaRange =
   | { from: string; through?: string }
   | { from?: string; through: string };

/** `compared` (a column, as compared) inside `range`. */
export function rangeSql(compared: string, range: DeltaRange): string {
   return [
      range.from !== undefined && `${compared} >= ${range.from}`,
      range.through !== undefined && `${compared} <= ${range.through}`,
   ]
      .filter(Boolean)
      .join(" AND ");
}

/**
 * The rows a delta holds, and a range replace deletes: those inside
 * `range`, and every one whose watermark is NULL or (with `nonFinite`)
 * NaN or infinite, which no range bounds.
 */
export function deltaPredicate(
   quotedColumn: string,
   range: DeltaRange,
   bound: DeltaBound = {},
): string {
   const inRange = rangeSql(bound.compared ?? quotedColumn, range);
   const both = range.from !== undefined && range.through !== undefined;
   return `(${quotedColumn} IS NULL${bound.nonFinite ? ` OR ${bound.nonFinite}` : ""} OR ${both ? `(${inRange})` : inRange})`;
}
