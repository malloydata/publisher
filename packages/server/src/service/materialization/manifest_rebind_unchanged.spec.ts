// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * When a rebind of a manifest may skip its reads and its commit
 * (`BindingLifecycle.manifestRebindUnchanged`): the manifest bound last,
 * bound again, with nothing moved since. Each way something can have moved
 * makes the rebind a full one, and the unread retry keeps running whatever
 * a rebind skips. `Environment.bindManifest`'s key, and the skip end to end
 * through a version's manifest PUT, are in `manifest_rebind_unchanged.spec.ts`
 * beside environment.ts.
 */

import { afterEach, beforeEach, describe, expect, it, jest } from "bun:test";
import { contractFor } from "../../test_helpers/contract_fixture";
import {
   makeBuildPlan,
   makePlanOutcome,
   okWorkerPlan,
} from "../../test_helpers/materialization_test_fixtures";
import {
   BindingLifecycle,
   type ObservedColumnsSource,
} from "./binding_lifecycle";
import type {
   FreshnessManifest,
   ManifestEntry,
   ObservedColumns,
} from "./domain/types";
import { PlanLifecycle } from "./plan_lifecycle";

const ADDRESS = "build-orders";
const COLUMNS = [{ name: "id", type: "INTEGER" }];
const READ: ObservedColumns = { dialect: "duckdb", columns: COLUMNS };
const UNREAD: ObservedColumns = { unread: "catalog_query_failed" };
const KEY = "manifest-key";

const database = (): FreshnessManifest =>
   ({
      [ADDRESS]: {
         tableName: "orders_t",
         connectionName: "duckdb",
         contract: contractFor(),
         schema: COLUMNS,
      },
   }) as unknown as FreshnessManifest;

const stored = (): Record<string, ManifestEntry> => ({
   [ADDRESS]: {
      sourceEntityId: ADDRESS,
      sourceName: "orders",
      physicalTableName: "orders_s",
      storageDestinationName: "lake",
      contract: contractFor(),
   } as unknown as ManifestEntry,
});

/** A lifecycle over the one-source plan, reading `answer` for every table. */
async function lifecycle(answer: () => ObservedColumns = () => READ) {
   const held: { binding?: BindingLifecycle } = {};
   const owner = {
      packageName: () => "pkg",
      versionId: () => undefined,
      metadata: () => ({}) as never,
      buildPlanPackage: {} as never,
   };
   const plan = new PlanLifecycle(owner, () => held.binding?.publish());
   await plan.load(okWorkerPlan(makePlanOutcome({ plan: makeBuildPlan() })));
   const models = { current: new Map() };
   const columns: ObservedColumnsSource = {
      readDatabase: async (entries) =>
         new Map(Object.keys(entries).map((id) => [id, answer()])),
      readStorage: async (entries) =>
         new Map(Object.keys(entries).map((id) => [id, answer()])),
   };
   const binding = new BindingLifecycle({
      owner: {
         packageName: () => "pkg",
         versionId: () => undefined,
         models: () => models.current,
         packagePath: () => "/pkg",
         malloyConfig: () => ({}) as never,
      },
      plan,
      mode: () => "local",
      destinationSchema: () => undefined,
      columns,
   });
   held.binding = binding;
   return { binding, plan, models };
}

/** A manifest bind as `Environment.bindManifest` makes one, both tiers. */
async function bindManifest(
   b: BindingLifecycle,
   observed: ObservedColumns = READ,
   storageObserved: ObservedColumns = observed,
): Promise<void> {
   await b.bindCompiled({
      database: database(),
      databaseAsGiven: true,
      observed: new Map([[ADDRESS, observed]]),
      storage: stored(),
      storageObserved: new Map([[ADDRESS, storageObserved]]),
   });
   b.markManifestBound("gs://bucket/manifest.json");
   b.recordManifestBound(KEY);
}

async function settle(): Promise<void> {
   for (let i = 0; i < 200; i++) await Promise.resolve();
}

beforeEach(() => {
   jest.useFakeTimers();
});
afterEach(() => {
   jest.useRealTimers();
});

describe("a rebind of the manifest bound last, with nothing moved since", () => {
   it("is unchanged", async () => {
      const { binding } = await lifecycle();
      await bindManifest(binding);
      expect(binding.manifestRebindUnchanged(KEY)).toBe(true);
      // Asking moves nothing: asked again, it is still unchanged.
      expect(binding.manifestRebindUnchanged(KEY)).toBe(true);
   });
});

describe("each way it can differ binds in full", () => {
   it("no manifest bound yet", async () => {
      const { binding } = await lifecycle();
      expect(binding.manifestRebindUnchanged(KEY)).toBe(false);
   });

   it("another manifest (another location, version or entries: another key)", async () => {
      const { binding } = await lifecycle();
      await bindManifest(binding);
      expect(binding.manifestRebindUnchanged("another-key")).toBe(false);
   });

   it("a commit since (a bind of other entries, a retry's, a rebind after drift)", async () => {
      const { binding } = await lifecycle();
      await bindManifest(binding);
      await binding.bindCompiled({ storage: stored() });
      expect(binding.manifestRebindUnchanged(KEY)).toBe(false);
   });

   it("a direct bind since", async () => {
      const { binding } = await lifecycle();
      await bindManifest(binding);
      binding.bind({ storage: {} });
      expect(binding.manifestRebindUnchanged(KEY)).toBe(false);
   });

   it("key checks forgotten since (a run about to write the tables)", async () => {
      const { binding } = await lifecycle();
      await bindManifest(binding);
      binding.forgetKeyUniqueness([ADDRESS]);
      expect(binding.manifestRebindUnchanged(KEY)).toBe(false);
   });

   it("marked serving live, or failed to bind, since", async () => {
      const live = (await lifecycle()).binding;
      await bindManifest(live);
      live.markServingLive();
      expect(live.manifestRebindUnchanged(KEY)).toBe(false);
      const failed = (await lifecycle()).binding;
      await bindManifest(failed);
      failed.markManifestBindFailed();
      expect(failed.manifestRebindUnchanged(KEY)).toBe(false);
   });

   it("the models replaced since (a reload)", async () => {
      const { binding, models } = await lifecycle();
      await bindManifest(binding);
      models.current = new Map();
      expect(binding.manifestRebindUnchanged(KEY)).toBe(false);
   });

   it("the plan derived again since", async () => {
      const { binding, plan } = await lifecycle();
      await bindManifest(binding);
      await plan.load(okWorkerPlan(makePlanOutcome({ plan: makeBuildPlan() })));
      expect(binding.manifestRebindUnchanged(KEY)).toBe(false);
   });

   it("a database table the bind read is unread (its retry pending)", async () => {
      const { binding } = await lifecycle(() => UNREAD);
      await bindManifest(binding, UNREAD, READ);
      expect(binding.hasUnreadDatabaseTables()).toBe(true);
      expect(binding.manifestRebindUnchanged(KEY)).toBe(false);
   });

   it("a storage= table the bind read is unread (its retry pending)", async () => {
      const { binding } = await lifecycle(() => UNREAD);
      await bindManifest(binding, READ, UNREAD);
      expect(binding.hasUnreadDatabaseTables()).toBe(false);
      expect(binding.manifestRebindUnchanged(KEY)).toBe(false);
   });

   it("a bound table reported incompatible since", async () => {
      const { binding } = await lifecycle();
      await bindManifest(binding);
      binding.reportIncompatible([ADDRESS]);
      expect(binding.manifestRebindUnchanged(KEY)).toBe(false);
   });

   it("an upstream withdrawn as unread since", async () => {
      const { binding, plan } = await lifecycle();
      await bindManifest(binding);
      const sourceID = Object.keys(plan.servingPlan()?.sources ?? {})[0];
      expect(sourceID).toBeString();
      plan.withdraw([], [sourceID]);
      expect(plan.withdrawnUnread.size).toBe(1);
      expect(binding.manifestRebindUnchanged(KEY)).toBe(false);
   });
});

describe("the unread retry runs whatever a rebind skips", () => {
   it("reads the unread tables again, and the rebind is unchanged once they read", async () => {
      let answer: ObservedColumns = UNREAD;
      const { binding } = await lifecycle(() => answer);
      await bindManifest(binding, UNREAD);
      expect(binding.manifestRebindUnchanged(KEY)).toBe(false);
      answer = READ;
      jest.advanceTimersByTime(120_000);
      await settle();
      // The retry's commit is a move of its own: the next rebind is a full
      // one, and the one after it, with nothing moved, is unchanged.
      expect(binding.hasUnreadDatabaseTables()).toBe(false);
      expect(binding.manifestRebindUnchanged(KEY)).toBe(false);
      await bindManifest(binding);
      expect(binding.manifestRebindUnchanged(KEY)).toBe(true);
   });
});
