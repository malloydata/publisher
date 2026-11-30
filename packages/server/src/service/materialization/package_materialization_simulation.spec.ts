// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The facade's seam for simulated materialization: once a simulated build
 * is applied, the bind's reads of its tables' columns answer the
 * prediction, for every caller, and never reach a warehouse or a
 * destination; the package's mode, on its summary and on the snapshot every
 * query pins, is `simulated`.
 */

import { describe, expect, it } from "bun:test";
import {
   makeBuildPlan,
   makePlanOutcome,
   okWorkerPlan,
} from "../../test_helpers/materialization_test_fixtures";
import type { FreshnessManifest, ManifestEntry } from "./domain/types";
import { PackageMaterialization } from "./package_materialization";

const ADDRESS = "build-orders";

const OBSERVED = {
   dialect: "duckdb",
   columns: [{ name: "id", type: "BIGINT", nativeType: "BIGINT" }],
};

async function facade() {
   const reads: string[] = [];
   const m = new PackageMaterialization({
      packageName: () => "pkg",
      versionId: () => undefined,
      metadata: () => ({}) as never,
      models: () => new Map(),
      modelPolicy: () => ({ setServingResolvers: () => {} }) as never,
      packagePath: () => "/pkg",
      malloyConfig: () => ({}) as never,
      connection: async () =>
         ({
            dialectName: "duckdb",
            runSQL: async (sql: string) => {
               reads.push(sql);
               throw new Error("no table: it was never built");
            },
         }) as never,
      buildPlanPackage: {} as never,
      publishedSurface: () => undefined,
   });
   await m.applyLoadBuildPlan(
      okWorkerPlan(makePlanOutcome({ plan: makeBuildPlan() })),
   );
   return { m, reads };
}

/** A simulated build of the plan's one table. */
const build = () =>
   ({
      builtAt: "2026-11-29T00:00:00.000Z",
      entries: {},
      notes: [],
      reads: { read: 0, failed: 0, timedOut: 0, budgetSpent: 0 },
      tables: new Map([[ADDRESS, { observed: OBSERVED, facts: [] } as never]]),
   }) as Parameters<PackageMaterialization["applySimulation"]>[0];

const database = (): FreshnessManifest => ({
   [ADDRESS]: { tableName: "orders_t", connectionName: "duckdb" },
   other: { tableName: "other_t", connectionName: "duckdb" },
});

describe("the bind's reads under simulation", () => {
   it("answer each simulated table's prediction, and read nothing", async () => {
      const { m, reads } = await facade();
      m.applySimulation(build());
      const observed = await m.readDatabaseColumns(database());
      expect(observed.get(ADDRESS)).toBe(OBSERVED);
      // An address the simulated build did not predict answers live.
      expect(observed.get("other")).toEqual({ unread: "not_found" });
      const stored = await m.readStorageColumns({
         [ADDRESS]: {
            sourceEntityId: ADDRESS,
            physicalTableName: "orders_t",
            storageDestinationName: "lake",
         } as ManifestEntry,
      });
      expect(stored.get(ADDRESS)).toBe(OBSERVED);
      expect(reads).toEqual([]);
   });

   it("read the warehouse as before when simulation does not serve the package", async () => {
      const { m, reads } = await facade();
      const observed = await m.readDatabaseColumns(database());
      expect(observed.get(ADDRESS)).toMatchObject({
         unread: expect.any(String),
      });
      expect(reads.length).toBeGreaterThan(0);
   });
});

describe("the package's mode", () => {
   it("is simulated on the snapshot every query pins, once applied", async () => {
      const { m } = await facade();
      expect(m.snapshot().mode).toBe("local");
      m.applySimulation(build());
      expect(m.snapshot().mode).toBe("simulated");
      expect(m.materializationMode()).toBe("simulated");
      expect(m.simulatedBuild()?.builtAt).toBe("2026-11-29T00:00:00.000Z");
   });
});
