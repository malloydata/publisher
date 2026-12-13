// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Whether an author's number literal is one every engine reads exactly.
 *
 * Malloy writes a number literal into SQL as its text, and each engine types
 * that text itself: one reads `1.5` or `1e37` as an exact `numeric`, another
 * as a binary double. An integer is read exactly only within a signed 64-bit
 * integer's range: Malloy writes it unchanged for every dialect, and a
 * warehouse may reject a wider integer literal, or read it as another type
 * (BigQuery's integer literals are `INT64`).
 */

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
 * Whether a compiled expression (a `where:` term) holds a number literal not
 * every engine reads exactly (`rnum = 0.1`). A walk past its bound counts as
 * one.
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
