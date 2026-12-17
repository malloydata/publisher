// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The gate record: one `#(authorize)` or `#(access_filter)` body and what it
 * reads, built by one constructor so a caller reads the record rather than
 * deriving a gate's givens again. A thin adapter, shaped like the compiled
 * condition Malloy would hand back (`Explore.compileCondition`: its code,
 * expression, givens and field usage); its givens are read from the body's
 * text today, by the reader that already did so. Its field usage is not on
 * the record yet: the one text reader of a gate's field paths lives in
 * materialization/reads, which may not import this module back.
 */

import { referencedGivenNames } from "../authorize";

/** One gate body and what it reads. */
export interface Gate {
   /** `authorize` (may the caller reach the source) or `access_filter` (which rows). */
   route: string;
   /** The body as the author wrote it. */
   expr: string;
   /** The givens it compares, by surface name, deduped in first-seen order. */
   givens: readonly string[];
}

/** The {@link Gate} for one body read under `route`. */
export function gateOf(route: string, expr: string): Gate {
   return { route, expr, givens: gateGivens([expr]) };
}

/** The givens any of `exprs` compares, deduped in first-seen order. */
export function gateGivens(exprs: Iterable<string>): string[] {
   const names = new Set<string>();
   for (const expr of exprs) {
      // MALLOY-GAP(unfiled): Explore.compileCondition (the condition's
      // givens, read from the compiled expression rather than its text)
      for (const name of referencedGivenNames(expr)) names.add(name);
   }
   return [...names];
}
