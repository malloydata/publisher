// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The plan a run contradicts (`PackageMaterialization.refusalsPlannedBy`,
 * `Package.replanWhereRunPlans`): a package's plan refused a source for what
 * it read of the warehouse (a `name=` schema that did not exist yet), the
 * schema was created, and a run's own plan, derived for it, planned and
 * built the source. Its bind matches against the package's plan, which
 * still refuses it, so the table is served only once that plan is derived
 * again. These pin which refusals a run's plan contradicts, that the plan
 * derived again binds the run's table under every usual check, and that a
 * failed re-derivation, or one of files the package does not serve, leaves
 * the plan in force. Driven through the real `Package.replanWhereRunPlans`
 * over a facade with fake models; the load-to-query path, through a run, is
 * in run/target_container_load.spec.ts.
 */

import { MalloyConfig } from "@malloydata/malloy";
import { recordDigestConnections } from "../connections/connection_digest_peers";
import { describe, expect, it } from "bun:test";
import type { Model } from "../package/model";
import { Package } from "../package/package";
import { PackageMaterialization } from "./package_materialization";
import type { BuildPlan, RefusedSource } from "./domain/types";
import {
   failedWorkerPlan,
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

/**
 * The real `Package.replanWhereRunPlans` over the facade `m`, its load-pool
 * derivation replaced by `derive`, counted.
 */
async function replan(
   m: PackageMaterialization,
   planned: ReadonlySet<string>,
   derive: () => Promise<ReturnType<typeof okWorkerPlan>>,
   options: { isStale?: () => boolean } = {},
): Promise<{ derived: number; result: boolean }> {
   let derived = 0;
   const host = {
      mz: m,
      environmentName: "e",
      packageName: "pkg",
      getVersionId: () => undefined,
      refreshBuildPlan: (opts: Parameters<Package["refreshBuildPlan"]>[0]) =>
         m.plan.refresh(async () => {
            derived++;
            return derive();
         }, opts),
   };
   const result = await Package.prototype.replanWhereRunPlans.call(
      host as unknown as Package,
      planned,
      options,
   );
   return { derived, result };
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

   it("declines the run's table under the refusing plan, and binds it once the plan is derived again", async () => {
      const m = await facade(refusingPlan("container_not_found"));
      await m.bindCompiled({ database: RUN_ENTRY });
      expect(m.binding.getBuildManifestEntries()?.[ADDRESS]).toBeUndefined();

      const { derived, result } = await replan(m, new Set([X]), async () =>
         okWorkerPlan(plannedOutcome()),
      );
      expect([derived, result]).toEqual([1, true]);
      expect(m.plan.isStale()).toBe(false);
      expect(m.getBuildPlan()?.refusedSources ?? {}).toEqual({});

      await m.bindCompiled({ database: RUN_ENTRY });
      // Quoted for its dialect at bind.
      expect(m.binding.getBuildManifestEntries()?.[ADDRESS]?.tableName).toBe(
         '"analytics"."orders_tbl"',
      );
      // Nothing left to contradict: the next run derives nothing.
      expect(
         (await replan(m, new Set([X]), async () => okWorkerPlan())).derived,
      ).toBe(0);
   });

   it("still declines the table when the plan derived again refuses it too", async () => {
      const m = await facade(refusingPlan("container_not_found"));
      // The schema went again before the re-derivation read it.
      await replan(m, new Set([X]), async () =>
         okWorkerPlan(
            makePlanOutcome({
               plan: refusingPlan("container_not_found"),
               databaseSourceEligibility: {
                  eligibleEntityIds: new Set(),
                  refused: { [ADDRESS]: "container_not_found" },
               },
            }),
         ),
      );
      await m.bindCompiled({ database: RUN_ENTRY });
      expect(m.binding.getBuildManifestEntries()?.[ADDRESS]).toBeUndefined();
   });

   it("keeps the plan in force when the package serves an older model than its files", async () => {
      const plan = refusingPlan("container_not_found");
      const m = await facade(plan);
      const { derived, result } = await replan(
         m,
         new Set([X]),
         async () => okWorkerPlan(plannedOutcome()),
         { isStale: () => true },
      );
      // Derived, but not this package's plan: refused, and the plan stays.
      expect([derived, result]).toEqual([1, false]);
      expect(m.plan.failed).toBe(false);
      expect(m.getBuildPlan({ mechanism: "stored" })).toBe(plan);
   });

   it("keeps the plan in force when the re-derivation fails", async () => {
      const plan = refusingPlan("container_not_found");
      const m = await facade(plan);
      const { derived, result } = await replan(m, new Set([X]), async () =>
         failedWorkerPlan(),
      );
      expect([derived, result]).toEqual([1, false]);
      expect(m.plan.failed).toBe(false);
      expect(m.plan.isStale()).toBe(false);
      expect(m.getBuildPlan({ mechanism: "stored" })).toBe(plan);
   });
});
