// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Native type text, spelled and read one way: the spelling a comparison or
 * a content address compares, a DuckDB `DECIMAL(p,s)`'s digits, and a
 * type's name before its arguments. No I/O. DuckDB's full type grammar is
 * extracts/duckdb_type.ts's.
 */

/**
 * A native type spelled one way whatever the catalog's spacing and case:
 * `numeric(12, 4)` and `NUMERIC(12,4)` are one type.
 *
 * Content addresses hash this spelling (upstream_schemas.ts), so any change
 * to what it returns re-addresses, and rebuilds, every stored table.
 */
export function spelledNative(nativeType: string): string {
   return nativeType
      .replace(/\s+/g, " ")
      .replace(/\s*([(),])\s*/g, "$1")
      .trim()
      .toUpperCase();
}

/** A DuckDB `DECIMAL(p,s)`, exactly as DuckDB spells it, as its digits. */
export function duckdbDecimal(
   type: string | undefined,
): { precision: number; scale: number } | undefined {
   const m = /^DECIMAL\((\d+),(\d+)\)$/.exec(type ?? "");
   return m ? { precision: Number(m[1]), scale: Number(m[2]) } : undefined;
}
