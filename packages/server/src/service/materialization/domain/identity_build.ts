// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The identity build of a `#@ persist` source: when its build is the source
 * itself, so its table keeps the address its `#@ persist` table had. Read by
 * the plan (the build source it emits, the build copy's re-root) and by the
 * serve side (the re-root that keeps the source's own `extend` run). Pure.
 */

import { isLowerBound, type CurrentTimeReadTerm } from "./read_time_terms";
import type { MaterializePlan } from "./table_plans";

/**
 * Whether a `#@ persist` source's build stores its own output unchanged: every
 * column one of its query's (none computed by its `extend` or joined), no
 * window the build writes again, no pair, no parent it builds over. Its build
 * source is then the source itself, as its `#@ persist` table's was, so the
 * address does not move: a `select:` stage over the same columns would
 * change the build's SQL, and so its address, without changing a row. Its
 * table is served with the source's own `extend` run kept whole, as a v1
 * table was.
 */
export function storesOwnOutput(plan: MaterializePlan): boolean {
   return (
      plan.persistSynonym === true &&
      !plan.buildsOver &&
      !plan.pair &&
      !plan.pairBlocks &&
      !(plan.readTimeTerms ?? []).some(
         (t) =>
            t.kind === "current_time" &&
            (t as CurrentTimeReadTerm).leftOut !== undefined &&
            isLowerBound((t as CurrentTimeReadTerm).window),
      ) &&
      plan.columns.every(
         (c) => !c.computed && c.join === undefined && c.column === c.dimension,
      )
   );
}
