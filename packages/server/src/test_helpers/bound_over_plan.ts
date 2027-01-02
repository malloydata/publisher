// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { BoundVersion } from "../service/materialization";
import type {
   FreshnessManifest,
   ManifestEntry,
   ObservedColumns,
} from "../service/materialization/domain/types";
import {
   admittedEntries,
   type PlanInForce,
   snapshotOfPlan,
   withKeyChecks,
} from "../service/materialization/plan_snapshot";
import type { VersionTables } from "../service/materialization/serve_verdicts";
import { makePlanOutcome } from "./materialization_test_fixtures";

type Plan = ReturnType<typeof makePlanOutcome>;

interface BoundAs {
   tables?: FreshnessManifest;
   extracts?: Record<string, ManifestEntry>;
   /** By address. A table that is not in it is not read. */
   observed?: ReadonlyMap<string, ObservedColumns>;
   /** The primary keys that the models declare, by sourceID. */
   primaryKeys?: Readonly<Record<string, string>>;
   /** `runs`: this server's own. Absent: a host's manifest names the tables. */
   from?: "runs";
}

/**
 * What a bind of `tables` over `plan` makes, for a spec that writes its plan by
 * hand: `boundVersion` makes the plan from what a version's file stores.
 */
export function boundOverPlan(
   plan: Plan,
   { tables = {}, extracts = {}, observed, primaryKeys = {}, from }: BoundAs,
): BoundVersion {
   const inForce: PlanInForce = {
      sources: plan.plan?.sources ?? {},
      serving: plan.plan,
      eligibility: plan.databaseSourceEligibility,
      materializePlans: plan.materializePlans,
      asOfBuild: plan.asOfBuild ?? {},
      sourceBases: plan.sourceBases,
      heldRollups: plan.heldRollups,
      refusing: plan.unplanned?.refusing,
      compilerKeys: {},
      unbound: new Set(),
      guard: { withheld: new Set() },
   };
   const { entries, declined } = admittedEntries(
      inForce,
      withKeyChecks(tables, () => ({
         sources: inForce.sources,
         materializePlans: inForce.materializePlans,
         keyed: Object.entries(primaryKeys).map(([sourceID, primaryKey]) => ({
            sourceID,
            relativeID: sourceID,
            primaryKey,
         })),
      })),
   );
   const { snapshot, outcome } = snapshotOfPlan(inForce, {
      entries,
      observed,
      readFailed: new Set(),
      named: tables,
      extracts: Object.values(extracts),
      mode: "local",
      widened: [],
   });
   const count = Object.keys(entries).length;
   const ofHost = from === undefined;
   return {
      plan: plan as BoundVersion["plan"],
      snapshot,
      admitted: entries,
      extracts,
      boundSources: new Set(),
      outcome: {
         ...outcome,
         declined: declined.map(({ sourceEntityId, reason }) => ({
            address: sourceEntityId,
            reason,
         })),
         notFound: [],
         leftOut: new Map(),
      },
      status: {
         manifestBindingStatus: ofHost || count > 0 ? "bound" : "unbound",
         manifestEntryCount: count,
         boundManifestUri: ofHost ? "/manifests/one.json" : null,
         boundManifestDigest: ofHost ? "d1" : null,
      },
   };
}

/** A version that `bound` binds, for `PackageMaterialization.adopt`. */
export const versionBoundAs = (
   bound: BoundVersion,
): VersionTables & { bound: BoundVersion } => ({
   bound,
   readable: () => true,
   declaredOnSurface: [],
   copies: [],
});
