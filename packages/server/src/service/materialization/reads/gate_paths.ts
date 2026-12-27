// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The field paths a Malloy IR expression reads, for the gate walk
 * (`gate_reads.ts`) and the collation check (`admission_lookup.ts`), in a leaf
 * module so neither imports the other for it.
 */

import { forEachFieldPath } from "../../model/ir/array_query";

/** Keys that hold positions or function templates, never a field read. */
const SKIP_KEYS: ReadonlySet<string> = new Set(["at", "location", "overload"]);

/**
 * Every field path an expression reads (`node: "field"`), at any depth, from
 * the row it is evaluated on: a path inside an array query is re-rooted under
 * the array's path, as every other walk over a compiled expression reads it.
 */
export function fieldPathsIn(e: unknown): string[][] {
   const out: string[][] = [];
   forEachFieldPath(e, (path) => out.push(path), {
      skipKeys: SKIP_KEYS,
      maxDepth: 64,
   });
   return out;
}
