// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * How a condition compares the strings it reads: the one rule both string
 * walks judge a condition by. A condition is a `where:` or `having:` term, a
 * source's `where:`, a filtered measure's filter or a join's `on`. The gate
 * walk (`gate_reads.ts`) judges every condition that scopes a read; the
 * result walk (`result_reads.ts`) judges a query's `where:` and `having:`
 * terms and its joins' `on`s by it too, so the two never disagree on one.
 *
 * The rule fails closed. A condition compares its strings only by equality
 * when every IR node it holds is one of {@link EQUALITY_NODES}; any other node
 * (a range comparison, a function such as `lower` or `length`, a pattern, a
 * `pick`, a node this does not know) orders them, which only a binary
 * collation answers as live does. A condition whose every leaf is a
 * non-string value compares no string at all. Whether a leaf is a string is
 * the caller's to say: each walk types fields its own way.
 */

/**
 * The operators a comparison of non-string values may be built with. Time
 * arithmetic is among them: `delta` (`now - 3650 days`, its `base` and its
 * count both operands), `trunc` (`created_at.month`) and `extract`
 * (`day(now)`) each make a time or a number of their operands alone, so they
 * compare a string only when an operand is one, which the walk still reads.
 * So do `timeDiff` (`hours(ts to now)`) and arithmetic (`+ - * / %`, a unary
 * minus), whose operands Malloy types as numbers or times.
 */
export const NON_STRING_OPERATORS = new Set([
   "=",
   "!=",
   "<",
   "<=",
   ">",
   ">=",
   "in",
   "not",
   "and",
   "or",
   "()",
   "is-null",
   "is-not-null",
   "delta",
   "trunc",
   "extract",
   "timeDiff",
   "+",
   "-",
   "*",
   "/",
   "%",
   "unary-",
]);

/** A known type that is not a string. Unknown is not. */
export function nonStringType(t: unknown): boolean {
   return typeof t === "string" && t !== "string";
}

/** The IR nodes an equality-only comparison is built from. */
const EQUALITY_NODES = new Set([
   "=",
   "!=",
   "in",
   "not",
   "and",
   "or",
   "()",
   "field",
   "given",
   "stringLiteral",
   "numberLiteral",
   "true",
   "false",
   "null",
   "is-null",
   "is-not-null",
]);

/**
 * Whether an expression compares only by equality: every IR node it holds is
 * one of {@link EQUALITY_NODES}. Any other node, known or not, reads false.
 */
export function equalityOnlyExpr(e: unknown, depth = 0): boolean {
   if (depth > 64) return false;
   if (e === null || typeof e !== "object") return true;
   if (Array.isArray(e)) return e.every((x) => equalityOnlyExpr(x, depth + 1));
   const n = (e as { node?: unknown }).node;
   if (typeof n === "string" && !EQUALITY_NODES.has(n)) return false;
   return Object.values(e).every((v) => equalityOnlyExpr(v, depth + 1));
}

/** How a condition compares the strings it reads ({@link conditionUse}). */
type ConditionUse = "none" | "equality" | "order";

/**
 * How condition `e` compares strings: `none` when `leavesNotString` says
 * every leaf of it is a non-string value, `equality` when it is built only
 * of {@link EQUALITY_NODES}, and `order` otherwise.
 */
export function conditionUse(
   e: unknown,
   leavesNotString: (e: unknown) => boolean,
): ConditionUse {
   if (leavesNotString(e)) return "none";
   return equalityOnlyExpr(e) ? "equality" : "order";
}
