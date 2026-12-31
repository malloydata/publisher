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
