// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * DuckDB's `HUGEINT` and `UHUGEINT` keys. Malloy records both as a `bigint`
 * number with no native type, so the key type rule (`keyTypeProblem`) takes
 * one compared to the other as one type, and DuckDB's `=` compares that pair
 * as DOUBLE, which holds 53 bits: two keys one apart past 2^53 equal one
 * value of the other side. Every other pair of DuckDB integer types compares
 * in an integer type. A stored table keyed through such a join (an inlined
 * join, a rollup read through a join or grouped through one) proves its key
 * only by the native types its two sides compare in, which a build reads by
 * describing a probe query and the serve reads from a table's captured
 * column types. The dialects this applies to are `mixedBigintKeys` in
 * `dialect.ts`.
 *
 * Pure.
 */

import { createHash } from "crypto";

/** DuckDB's two 128-bit integer types, as its catalog spells them. */
const WIDE_INTEGERS: ReadonlySet<string> = new Set(["HUGEINT", "UHUGEINT"]);

/** Whether a native type name is a 128-bit integer. */
export function isWideInteger(nativeType: string): boolean {
   return WIDE_INTEGERS.has(nativeType.trim().toUpperCase());
}

/** Whether two native types are one `HUGEINT` and one `UHUGEINT`. */
export function mixedWideIntegers(a: string, b: string): boolean {
   return (
      isWideInteger(a) &&
      isWideInteger(b) &&
      a.trim().toUpperCase() !== b.trim().toUpperCase()
   );
}

/** Whether both sides of a key equality are `bigint` numbers, which may be either 128-bit type. */
export function bigintKeySides(
   joined: { numberType?: string } | undefined,
   joining: { numberType?: string } | undefined,
): boolean {
   return joined?.numberType === "bigint" && joining?.numberType === "bigint";
}

/**
 * One key equality a probe selects: each side's field path from the source
 * the probe reads (`["j", "k"]` and `["k"]`). The probe names the joined side
 * of the key at index i `k<i>_joined` and the other `k<i>_joining`.
 */
export interface KeyTypeProbeSides {
   joined: readonly string[];
   joining: readonly string[];
}

/** The column a probe names one side of the key at `index`. */
export function probeColumn(index: number, side: "joined" | "joining"): string {
   return `k${index}_${side}`;
}

/**
 * Compiler bookkeeping a field definition carries that says nothing of what
 * it computes: where it, or a use of it, is written (`location`, `at`, which
 * name the model file's URL), and its notes.
 */
const UNCOMPUTED_KEYS: ReadonlySet<string> = new Set([
   "location",
   "at",
   "annotation",
]);

/** `value` as JSON with its object keys sorted and {@link UNCOMPUTED_KEYS} left out, at every depth. */
function computedJson(value: unknown): string {
   if (Array.isArray(value)) return `[${value.map(computedJson).join(",")}]`;
   if (value !== null && typeof value === "object") {
      const entries = Object.entries(value as Record<string, unknown>)
         .filter(([k, v]) => !UNCOMPUTED_KEYS.has(k) && v !== undefined)
         .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
      return `{${entries
         .map(([k, v]) => `${JSON.stringify(k)}:${computedJson(v)}`)
         .join(",")}}`;
   }
   return JSON.stringify(value) ?? "null";
}

/**
 * What the joining side of a join's key computes, as an identity: a digest
 * of field `field`'s compiled definition on source `def` (its expression,
 * its type, the columns it reads), or undefined when `def` declares no such
 * field. A field of the same name that computes something else since (a
 * dimension pointed at another column, an expression changed) has another
 * identity, so a key type recorded for it is never read for the new one.
 */
export function joiningFieldIdentity(
   def: unknown,
   field: string,
): string | undefined {
   const fields = (def as { fields?: unknown } | undefined)?.fields;
   if (!Array.isArray(fields)) return undefined;
   const found = fields.find((f) => {
      const { as, name } = (f ?? {}) as { as?: unknown; name?: unknown };
      return (as ?? name) === field;
   });
   if (found === undefined) return undefined;
   return createHash("sha256")
      .update(`${field}\u0000${computedJson(found)}`)
      .digest("hex")
      .slice(0, 16);
}
