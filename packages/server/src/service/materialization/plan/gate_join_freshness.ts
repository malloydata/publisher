// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored table read past a row-level gate whose field is computed through
 * a join: the table holds the joined value as of its build, so a change in
 * the joined source (an account moved to another org) reaches the gate only
 * when the table is rebuilt. A freshness window with a live fallback bounds
 * that: past the window the source is answered live. Without one the load
 * warns, and the package still loads.
 *
 * Every database table plan admitted is judged
 * (`databaseSourceEligibility`): plan never builds a table over a gated
 * source that cannot be read past that source's own gate, so an admitted
 * one is read past it. A `storage=` table, a rollup and a persisted view's
 * or query's table are left out: none is read past such a gate today.
 */

import type { components } from "../../../api";
import type { DatabaseSourceEligibility } from "../domain/package_plan";
import {
   isPersistedResultSourceID,
   type MaterializePlan,
} from "../domain/table_plans";
import type { BuildPlan } from "../domain/types";
import type { SourceMap } from "../text/source_map";
import {
   declaredBaseFreshness,
   gateFieldsReadThroughJoin,
} from "./rollup_plan";

type ApiPackageWarning = NonNullable<
   components["schemas"]["Package"]["warnings"]
>[number];

/** The warning's code. */
export const GATE_FIELD_THROUGH_JOIN_NO_FRESHNESS_CODE =
   "gate-field-through-join-no-freshness";

/**
 * The author's sourceIDs of the database tables plan admitted: a
 * `#(materialize)` table under the source it materializes, a v1
 * `#@ persist` source as itself. A rollup, a persisted view's or query's
 * table and a `storage=` table are left out.
 */
function admittedDatabaseTables(
   eligibility: DatabaseSourceEligibility | undefined,
   plan: BuildPlan | null,
   materializePlans: Readonly<Record<string, MaterializePlan>>,
): string[] {
   const out: string[] = [];
   for (const [id, source] of Object.entries(plan?.sources ?? {})) {
      if (source.preaggregate || isPersistedResultSourceID(id)) continue;
      if (source.annotationFields?.storage?.trim()) continue;
      if (!eligibility?.eligibleEntityIds.has(source.sourceEntityId)) continue;
      out.push(materializePlans[id]?.sourceID ?? id);
   }
   return out;
}

/**
 * One warning per database table read past a gate whose field is computed
 * through a join, with no freshness window falling back to live. `maps` are
 * the package's models, each with its source map; a source is judged in the
 * first model that declares it.
 */
export function gateJoinFreshnessWarnings(
   eligibility: DatabaseSourceEligibility | undefined,
   plan: BuildPlan | null,
   materializePlans: Readonly<Record<string, MaterializePlan>>,
   maps: readonly (readonly [modelPath: string, map: SourceMap])[],
): ApiPackageWarning[] {
   const warnings: ApiPackageWarning[] = [];
   const seen = new Set<string>();
   for (const sourceID of admittedDatabaseTables(
      eligibility,
      plan,
      materializePlans,
   )) {
      if (seen.has(sourceID)) continue;
      seen.add(sourceID);
      const found = maps.find(([, map]) => map.node(sourceID) !== undefined);
      if (!found) continue;
      const [modelPath, map] = found;
      const node = map.node(sourceID)!;
      const freshness = declaredBaseFreshness(node.def as never);
      if (freshness?.window !== undefined && freshness.fallback === "live") {
         continue;
      }
      const fields = gateFieldsReadThroughJoin(map, sourceID);
      if (fields.length === 0) continue;
      const name = node.name ?? sourceID.split("@")[0];
      warnings.push({
         model: modelPath,
         subject: name,
         code: GATE_FIELD_THROUGH_JOIN_NO_FRESHNESS_CODE,
         severity: "warn",
         message:
            `\`${name}\` is answered from its stored table past its row-level ` +
            `gate, and the gate reads ${fields.map((f) => `\`${f}\``).join(", ")}, ` +
            `computed through a join: the table holds the joined value as of ` +
            `its last build, so a change in the joined source reaches the ` +
            `gate only when the table is rebuilt. Declare ` +
            `freshness.window="<how stale it may be>" freshness.fallback="live" ` +
            `on its materialization, so a table past that window is answered ` +
            `live.`,
      });
   }
   return warnings;
}
