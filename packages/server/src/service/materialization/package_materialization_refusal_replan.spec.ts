// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The plan a run contradicts (`PackageMaterialization.refusalsPlannedBy`,
 * `Package.replanWhereRunPlans`): a package's plan refused a source for what
 * it read of the warehouse (a `name=` schema that did not exist yet), the
 * schema was created, and a run's own plan planned and built the source. Its
 * bind matches against the package's plan, which still refuses it, so the
 * table is served only once the package is loaded again. These pin which
 * refusals a run's plan contradicts, and that such a package is loaded again;
 * the load-to-query path, through a run, is in
 * run/target_container_load.spec.ts.
 */

import { MalloyConfig } from "@malloydata/malloy";
import { recordDigestConnections } from "../connections/connection_digest_peers";
import { describe, expect, it } from "bun:test";
import type { Model } from "../package/model";
import { Package } from "../package/package";
import { PackageMaterialization } from "./package_materialization";
import type { BuildPlan, RefusedSource } from "./domain/types";
import { boundOverPlan } from "../../test_helpers/bound_over_plan";
import {
   makeBuildPlan,
   makePlanOutcome,
   okWorkerPlan,
} from "../../test_helpers/materialization_test_fixtures";

const X = "orders@m.malloy";
const ADDRESS = "build-orders";

function refusal(reason: RefusedSource["reason"]): RefusedSource {
   return {
      sourceID: X,
      name: "orders",
      reason,
      tier: "database",
      message: "refused",
   } as RefusedSource;
}

/** The plan as the load derived it: `orders` refused for `reason`. */
function refusingPlan(reason: RefusedSource["reason"]): BuildPlan {
   return makeBuildPlan({
      graphs: [],
      sources: {},
      refusedSources: { [X]: refusal(reason) },
   });
}

/** The plan derived again once the schema exists: `orders` planned. */
function plannedOutcome() {
   return makePlanOutcome({
      plan: makeBuildPlan(),
      databaseSourceEligibility: {
         eligibleEntityIds: new Set([ADDRESS]),
         refused: {},
      },
   });
}

async function facade(plan: BuildPlan) {
   const model = {
      persistedViewBuilds: () => [],
      getModelDef: () => undefined,
      setStringCapabilityReader: () => {},
      setScopeFactsRecorder: () => {},
      setServedCopyContext: () => {},
      prepareServedCopy: async () => {},
      prepareServedCopyOver: async () => {},
      refreshStringCapabilities: async () => {},
      servedCopyStale: () => false,
      recordScopeFactsOver: async () => {},
   } as unknown as Model;
   const m = new PackageMaterialization({
      packageName: () => "pkg",
      versionId: () => undefined,
      metadata: () => ({}) as never,
      models: () => new Map([["m.malloy", model]]),
      modelPolicy: () => ({ setServingResolvers: () => {} }) as never,
      packagePath: () => "/pkg",
      malloyConfig: () => NO_CONNECTIONS,
      connection: async () => {
         throw new Error("no connection");
      },
      buildPlanPackage: {
         getModelPaths: () => [],
         getPackagePath: () => "/pkg",
         getMalloyConfig: () => ({}) as never,
         getMalloyConnection: async () => {
            throw new Error("no connection");
         },
         getMaterializationConfig: () => null,
         getPackageMetadata: () => ({}),
         getVersionId: () => undefined,
      },
      publishedSurface: () => undefined,
   });
   await m.plan.load(
      okWorkerPlan(
         makePlanOutcome({
            plan,
            databaseSourceEligibility: {
               eligibleEntityIds: new Set(),
               refused: { [ADDRESS]: "container_not_found" },
            },
         }),
      ),
   );
   return m;
}

/** A config that holds no connections, so none can share a digest. */
const NO_CONNECTIONS = new MalloyConfig({ connections: {} });
recordDigestConnections(NO_CONNECTIONS, []);

const RUN_ENTRY = { [ADDRESS]: { tableName: "analytics.orders_tbl" } };

describe("a run's plan that plans what the package's plan refused", () => {
   it("names a container_not_found or upstream_unread refusal the run planned", async () => {
      for (const reason of [
         "container_not_found",
         "upstream_unread",
      ] as const) {
         const m = await facade(refusingPlan(reason));
         expect(m.refusalsPlannedBy(new Set([X]))).toEqual([X]);
      }
   });

   it("names a source the plan left out as upstream_check_incomplete that the run planned", async () => {
      const m = await facade(
         makeBuildPlan({
            graphs: [],
            sources: {},
            omittedSources: [
               { sourceID: X, reason: "upstream_check_incomplete" },
            ],
         }),
      );
      expect(m.refusalsPlannedBy(new Set([X]))).toEqual([X]);
      expect(m.refusalsPlannedBy(new Set())).toEqual([]);
   });

   it("names nothing when the run's plan refuses it too, or the refusal is not a warehouse reading", async () => {
      const m = await facade(refusingPlan("container_not_found"));
      expect(m.refusalsPlannedBy(new Set())).toEqual([]);
      expect(m.refusalsPlannedBy(new Set(["other@m.malloy"]))).toEqual([]);
      for (const reason of [
         "materialization_off",
         "incremental_unsupported",
      ] as const) {
         const other = await facade(refusingPlan(reason));
         expect(other.refusalsPlannedBy(new Set([X]))).toEqual([]);
      }
   });

   it("declines the run's table under the refusing plan, and binds it under one that plans it", () => {
      const refusing = makePlanOutcome({
         plan: refusingPlan("container_not_found"),
         databaseSourceEligibility: {
            eligibleEntityIds: new Set(),
            refused: { [ADDRESS]: "container_not_found" },
         },
      });
      const bound = (plan: typeof refusing) =>
         boundOverPlan(plan, { tables: RUN_ENTRY }).admitted[ADDRESS];
      expect(bound(refusing)).toBeUndefined();
      // Quoted for its dialect at bind.
      expect(bound(plannedOutcome())?.tableName).toBe(
         '"analytics"."orders_tbl"',
      );
   });

   it("loads the package again for it, once, and for nothing that both refuse", async () => {
      let loads = 0;
      const replan = (m: PackageMaterialization, planned: string[]) =>
         Package.prototype.replanWhereRunPlans.call(
            {
               mz: m,
               environmentName: "e",
               packageName: "pkg",
               getVersionId: () => undefined,
               loadAgainForRun: async () => void loads++,
            } as unknown as Package,
            new Set(planned),
         );
      const m = await facade(refusingPlan("container_not_found"));
      expect(await replan(m, [X])).toBe(true);
      expect(loads).toBe(1);
      expect(await replan(m, [])).toBe(false);
      // Nothing left to contradict: the next run loads nothing.
      expect(await replan(await facade(makeBuildPlan()), [X])).toBe(false);
      expect(loads).toBe(1);
   });
});
