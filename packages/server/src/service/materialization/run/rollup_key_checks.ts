// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which key checks a rollup's build runs and records on its contract, and
 * whether that build reads its base's stored table: the run's decision
 * (instructed_build.ts), which the simulated build predicts from
 * (simulation_facts.ts), so the two record the same keys.
 */

import type {
   GrainJoinKeyCheck,
   ParentKeyCheck,
   RollupKeyCheck,
} from "../domain/table_plans";
import type { RunPlan } from "./run_plan";

/** The key checks a run plan holds for the rollup `sourceID`. */
function planned(
   compiled: RunPlan,
   sourceID: string,
): {
   keyCheck?: RollupKeyCheck;
   grainJoinKeyChecks?: GrainJoinKeyCheck[];
   parentKeyChecks?: ParentKeyCheck[];
} {
   return (
      (compiled.tables[sourceID]?.rollup as
         | {
              keyCheck?: RollupKeyCheck;
              grainJoinKeyChecks?: GrainJoinKeyCheck[];
              parentKeyChecks?: ParentKeyCheck[];
           }
         | undefined) ?? {}
   );
}

/** The rollup's own key check a run plans for `sourceID`, if any. */
export function rollupKeyCheckOf(
   compiled: RunPlan,
   sourceID: string,
): RollupKeyCheck | undefined {
   return planned(compiled, sourceID).keyCheck;
}

/**
 * The key checks a build of the rollup `sourceID` on connection
 * `connectionName` runs, each recorded on its contract when it runs:
 * - its own key, over the base's rows;
 * - each grain join's key, on that connection only;
 * - each query source's primary key, on that connection only.
 *
 * A build that stacked on a stored upstream (`upstreamReuse: "reused"`)
 * grouped that table's rows, which a check over the base's own rows may not
 * describe: its own key, its grain joins' keys and its base's primary key
 * are then not checked.
 */
export function rollupKeyChecksRun(
   compiled: RunPlan,
   sourceID: string,
   build: { connectionName: string; upstreamReuse?: "reused" },
): {
   own?: RollupKeyCheck;
   grainJoins: GrainJoinKeyCheck[];
   parents: ParentKeyCheck[];
} {
   const groupsBaseRows = build.upstreamReuse !== "reused";
   const plan = planned(compiled, sourceID);
   const baseSourceID = compiled.tables[sourceID]?.rollup?.baseSourceID;
   const own = groupsBaseRows ? plan.keyCheck : undefined;
   return {
      ...(own ? { own } : {}),
      grainJoins: groupsBaseRows
         ? (plan.grainJoinKeyChecks ?? []).filter(
              (check) => check.connectionName === build.connectionName,
           )
         : [],
      parents: (plan.parentKeyChecks ?? []).filter(
         (check) =>
            check.connectionName === build.connectionName &&
            (groupsBaseRows || check.sourceID !== baseSourceID),
      ),
   };
}

/**
 * The sources whose stored tables a build of the rollup `sourceID` reads
 * instead of the warehouse: the base tables its compile re-roots, or the
 * upstream (else the base) a base that only inherits one is a chain over.
 * Undefined when it builds from the warehouse. A build that reads them
 * records `upstreamReuse: "reused"`.
 */
export function rollupStoredBaseIDs(
   compiled: RunPlan,
   sourceID: string,
): string[] | undefined {
   const table = compiled.tables[sourceID];
   if (table?.kind !== "rollup" || !table.overStoredBase) return undefined;
   const over = table.overStoredBase;
   if (over.rerootedSourceID) {
      return [
         over.rerootedSourceID,
         ...(over.alsoOver ?? []).map((b) => b.rerootedSourceID),
      ];
   }
   const fallback = over.upstreamSourceIDs?.[0] ?? table.rollup.baseSourceID;
   return fallback === undefined ? undefined : [fallback];
}
