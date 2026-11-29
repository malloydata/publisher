// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Whether a caller's number given compares with an exact stored number
 * column as live compares it, on a `storage=` table.
 *
 * Malloy writes a number given into SQL as its literal text, and each engine
 * types that text itself. The destination (DuckDB) reads an integer literal
 * of up to 38 digits exactly, but reads every other form as a binary double:
 * Malloy's DuckDB dialect casts a literal with a decimal point to `DOUBLE`,
 * and DuckDB itself reads an exponent, or an integer too wide for its 128-bit
 * integers, as one. An exact column (`DECIMAL`, an integer) compared with a
 * double is compared as a double, so two distinct exact values a double
 * cannot tell apart compare equal, where the warehouse may compare them
 * exactly (Postgres reads `1.5` and `1e37` as exact `numeric`) or as doubles
 * (BigQuery and Snowflake read an exponent as a float). No one rendering of
 * the given matches every warehouse's live comparison, so a stored read whose
 * gate compares an exact number column is not used for such a given: the
 * query answers live, which is always live's comparison.
 *
 * An integer is read exactly only within a signed 64-bit integer's range:
 * Malloy writes it unchanged for every dialect, and a warehouse may reject
 * a wider integer literal, or read it as another type (BigQuery's integer
 * literals are `INT64`), where the destination compares it exactly. Its
 * table's warehouse is not known where this is judged, so the narrower bound
 * holds for every one.
 */

/** Malloy's own grammar for a number-as-string given (`given_binding`). */
const NUMBER_TEXT = /^-?(\d+(\.\d+)?|\.\d+)([eE][+-]?\d+)?$/;

/** An integer literal: no point, no exponent. */
const INTEGER_TEXT = /^-?\d+$/;

/** The largest magnitude of a signed 64-bit integer. */
const INT64_MAX = 2n ** 63n - 1n;

/** Whether `text` is an integer literal within a signed 64-bit integer's range. */
function exactIntegerText(text: string): boolean {
   if (!INTEGER_TEXT.test(text)) return false;
   const magnitude = BigInt(text.replace(/^-/, ""));
   return text.startsWith("-")
      ? magnitude <= INT64_MAX + 1n
      : magnitude <= INT64_MAX;
}

/**
 * The SQL literal text Malloy writes for `value` as a number given, or
 * undefined when it is not one Malloy would write as a number (a string that
 * is not numeric, a boolean, a date, null).
 */
function numberLiteralText(value: unknown): string | undefined {
   if (typeof value === "number") {
      return Number.isFinite(value) ? String(value) : undefined;
   }
   if (typeof value === "bigint") return value.toString();
   if (typeof value === "string" && NUMBER_TEXT.test(value)) return value;
   return undefined;
}

/**
 * Whether any of the caller's givens could be written as a number literal
 * not every engine reads exactly: a number with a fractional part or an
 * exponent, or an integer outside a signed 64-bit range, alone or in a list. A string
 * given whose text is such a number counts too (its declared type is not
 * consulted): that only ever answers live more often.
 */
export function givensRenderAsDouble(
   givens: Readonly<Record<string, unknown>> | undefined,
): boolean {
   const inexact = (value: unknown): boolean => {
      if (Array.isArray(value)) return value.some(inexact);
      const text = numberLiteralText(value);
      return text !== undefined && !exactIntegerText(text);
   };
   return Object.values(givens ?? {}).some(inexact);
}

/**
 * Whether a compiled expression (a `where:` term) holds a number literal not
 * every engine reads exactly ({@link givensRenderAsDouble}'s rule, for an
 * author's literal: `rnum = 0.1`). A walk past its bound counts as one.
 */
export function exprHasDoubleLiteral(e: unknown, depth = 0): boolean {
   if (depth > 64) return true;
   if (Array.isArray(e))
      return e.some((x) => exprHasDoubleLiteral(x, depth + 1));
   if (e === null || typeof e !== "object") return false;
   const n = e as { node?: unknown; literal?: unknown };
   if (n.node === "numberLiteral") {
      return typeof n.literal !== "string" || !exactIntegerText(n.literal);
   }
   return Object.values(e).some((x) => exprHasDoubleLiteral(x, depth + 1));
}

/**
 * Whether a gate's text holds a number literal not every engine reads
 * exactly: a number with a point or an exponent, or an integer past 64
 * bits. Read off the text, string literals included, which only ever
 * answers live more often.
 */
export function gateTextHasDoubleLiteral(text: string): boolean {
   for (const m of text.matchAll(
      /(?<![\w$.])(\d+(\.\d+)?|\.\d+)([eE][+-]?\d+)?(?![\w.])/g,
   )) {
      if (!exactIntegerText(m[0])) return true;
   }
   return false;
}

/**
 * A stored type that holds an exact number: a `DECIMAL`/`NUMERIC` or an
 * integer of any width. Matched anywhere in the type, so a record or list of
 * one counts too.
 */
const EXACT_NUMBER_TYPE =
   /\b(DECIMAL|NUMERIC|U?(TINY|SMALL|BIG|HUGE)?INT(EGER)?|U?INT(8|16|32|64|128))\b/i;

/** Whether a stored column of `type` holds an exact number. */
export function exactNumberType(type: string): boolean {
   return EXACT_NUMBER_TYPE.test(type);
}
