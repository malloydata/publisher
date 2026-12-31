// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a query's walk through files reads of the plan in force: the steps from each
 * source to what it is written over (`PackagePlan.sourceBases`), and which sources there
 * are. A published version holds no model but the queried file's, so nothing else says it.
 *
 * Made by the snapshot of a plan (plan_snapshot.ts) and by the warning about such sources
 * (plan/refuse_through_files.ts); read by `sourcesBuiltOn` (text/refined_sources.ts).
 *
 * Pure.
 */

import type { PackagePlan } from "./package_plan";

/** What each source is written over (`PackagePlan.sourceBases`), for a walk through files. */
export interface SavedBases {
   bases: PackagePlan["sourceBases"];
   /** Each source that is known: what `bases` names, and those that the plan holds. */
   known: ReadonlySet<string>;
}

export function savedBasesOf(
   bases: SavedBases["bases"],
   held: Iterable<string>,
): SavedBases {
   return {
      bases,
      known: new Set([
         ...held,
         ...Object.entries(bases).flatMap(([sourceID, steps]) => [
            sourceID,
            ...steps.map(({ base }) => base),
         ]),
      ]),
   };
}
