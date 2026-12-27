// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Two sources that share one stored table (one content address) and declare
 * different freshness. One stored table has one freshness (freshness v1):
 * the load warns `freshness-shared-table-mismatch`, and the bind holds the
 * table to one declaration, the first sourceID's, the rule a standalone run
 * stamps by (`declaredFreshnessIndex`). Nothing folds them together any more.
 */

import { describe, expect, it } from "bun:test";
import {
   makeBuildPlan,
   makePlanOutcome,
   okWorkerPlan,
} from "../../test_helpers/materialization_test_fixtures";
import { contractFor } from "../../test_helpers/contract_fixture";
import type { Model } from "../package/model";
import type {
   BuildPlan,
   FreshnessManifest,
   ObservedColumns,
} from "./domain/types";
import { PackageMaterialization } from "./package_materialization";

const ADDRESS = "build-orders";
const COLUMNS = [{ name: "id", type: "INTEGER" }];

/** One source on the shared table, with its own declaration. */
type Sharer = Partial<
   Pick<BuildPlan["sources"][string], "freshness" | "freshnessMaxSeconds">
>;

/** A facade whose plan puts `sharers` on one table, in that order. */
async function facade(sharers: readonly Sharer[]) {
   const base = makeBuildPlan();
   const template = base.sources["orders@m.malloy"];
   const sources: BuildPlan["sources"] = {};
   sharers.forEach((sharer, i) => {
      const sourceID = `orders${i}@m${i}.malloy`;
      sources[sourceID] = {
         ...template,
         name: `orders${i}`,
         sourceID,
         ...sharer,
      };
   });
   const m = new PackageMaterialization({
      packageName: () => "pkg",
      versionId: () => undefined,
      metadata: () => ({}) as never,
      models: () => new Map<string, Model>(),
      modelPolicy: () => ({ setServingResolvers: () => {} }) as never,
      packagePath: () => "/pkg",
      malloyConfig: () => ({}) as never,
      connection: async () =>
         ({
            dialectName: "duckdb",
            runSQL: async () => {
               throw new Error("no reads");
            },
         }) as never,
      buildPlanPackage: {} as never,
      publishedSurface: () => undefined,
   });
   await m.plan.load(
      okWorkerPlan(
         makePlanOutcome({
            plan: {
               ...base,
               graphs: [
                  {
                     connectionName: "duckdb",
                     nodes: [
                        Object.keys(sources).map((sourceID) => ({
                           sourceID,
                           dependsOn: [],
                        })),
                     ],
                  },
               ],
               sources,
            },
            materializePlans: Object.fromEntries(
               Object.keys(sources).map((sourceID) => [
                  sourceID,
                  {
                     sourceName: sources[sourceID].name,
                     sourceID,
                     buildSourceName: `${sources[sourceID].name}__build`,
                     columns: [],
                     storedColumns: COLUMNS,
                     persist: {},
                  } as never,
               ]),
            ),
            databaseSourceEligibility: {
               eligibleEntityIds: new Set([ADDRESS]),
               refused: {},
            },
         }),
      ),
   );
   return m;
}

/** The table, bound by a host's manifest that declares no bound or fallback of its own. */
const hosted = (): FreshnessManifest =>
   ({
      [ADDRESS]: {
         tableName: "orders_t",
         connectionName: "duckdb",
         contract: contractFor(),
         schema: COLUMNS,
         dataAsOf: new Date(Date.now() - 60_000).toISOString(),
      },
   }) as unknown as FreshnessManifest;

const observed = (): ReadonlyMap<string, ObservedColumns> =>
   new Map([[ADDRESS, { columns: COLUMNS }]]);

async function boundSnapshot(sharers: readonly Sharer[]) {
   const m = await facade(sharers);
   await m.bindCompiled({
      database: hosted(),
      databaseAsGiven: true,
      observed: observed(),
   });
   return m.binding.snapshot();
}

describe("a stored table two sources share, declaring different freshness", () => {
   it("is held to the first sourceID's max, whichever is smaller", async () => {
      for (const [first, second] of [
         [7200, 86_400],
         [86_400, 7200],
      ]) {
         const snapshot = await boundSnapshot([
            { freshness: { window: "1h" }, freshnessMaxSeconds: first },
            { freshness: { window: "1h" }, freshnessMaxSeconds: second },
         ]);
         expect(snapshot.entries[ADDRESS]?.freshnessMaxSeconds).toBe(first);
         expect(snapshot.bindings.length).toBeGreaterThan(0);
         for (const b of snapshot.bindings) {
            expect(b.freshnessMaxSeconds).toBe(first);
         }
      }
   });

   it("takes the first sourceID's fallback, never folding to the strictest", async () => {
      for (const order of [
         ["refuse", "live"],
         ["live", "refuse"],
      ] as const) {
         const snapshot = await boundSnapshot(
            order.map((fallback) => ({
               freshness: { window: "1h", fallback },
            })),
         );
         // `live` is the default, which an entry may leave unstated.
         expect(snapshot.entries[ADDRESS]?.freshnessFallback ?? "live").toBe(
            order[0],
         );
         for (const b of snapshot.bindings) {
            expect(b.freshnessFallback ?? "live").toBe(order[0]);
         }
      }
   });
});
