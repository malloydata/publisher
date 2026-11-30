// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The binding's lifecycle, through the facade, on a fake clock: the commit at
 * a freshness edge, the `storage=` tier's unread retry, the order commits
 * run in, a released package's timers, and simulation answering every read
 * the lifecycle makes on its own (a retry, the rebind after a failed stored
 * read), not only the bind's.
 */

import { afterEach, beforeEach, describe, expect, it, jest } from "bun:test";
import {
   makeBuildPlan,
   makePlanOutcome,
   okWorkerPlan,
} from "../../test_helpers/materialization_test_fixtures";
import { contractFor } from "../../test_helpers/contract_fixture";
import type { Model } from "../model";
import type {
   FreshnessManifest,
   ManifestEntry,
   ObservedColumns,
} from "./domain/types";
import { PackageMaterialization } from "./package_materialization";

const ADDRESS = "build-orders";
const SOURCE_ID = "orders@m.malloy";
const COLUMNS = [{ name: "id", type: "INTEGER" }];

/** A model that counts its served-copy compiles, and can hold one open. */
function fakeModel() {
   const calls = { prepare: 0, prepareOver: [] as number[] };
   let gate: Promise<void> | undefined;
   let bindNo = 0;
   const model = {
      setStringCapabilityReader: () => {},
      setScopeFactsRecorder: () => {},
      setServedCopyContext: () => {},
      setServeDestinationConfig: () => {},
      refreshStringCapabilities: async () => {},
      recordScopeFactsOver: async () => {},
      persistedViewBuilds: () => [],
      getModelDef: () => undefined,
      prepareServedCopy: async () => {
         calls.prepare++;
      },
      prepareServedCopyOver: async () => {
         const n = ++bindNo;
         calls.prepareOver.push(n);
         if (gate) await gate;
         calls.prepareOver.push(-n);
      },
   };
   return {
      model: model as unknown as Model,
      calls,
      hold(): () => void {
         let release!: () => void;
         gate = new Promise((r) => (release = r));
         return () => {
            gate = undefined;
            release();
         };
      },
   };
}

/**
 * A facade over the one-source plan, the source planned as a database
 * `#(materialize)` table and eligible, whose warehouse read counts and fails.
 */
async function facade(models: Map<string, Model> = new Map()) {
   const state = { warehouseReads: 0, storageReads: 0 };
   const failing = (count: () => void) => ({
      dialectName: "duckdb",
      runSQL: async () => {
         count();
         throw new Error("the read failed");
      },
   });
   const m = new PackageMaterialization({
      packageName: () => "pkg",
      versionId: () => undefined,
      metadata: () => ({}) as never,
      models: () => models,
      modelPolicy: () => ({ setServingResolvers: () => {} }) as never,
      packagePath: () => "/pkg",
      malloyConfig: () => ({}) as never,
      connection: async () => failing(() => state.warehouseReads++) as never,
      buildPlanPackage: {} as never,
      publishedSurface: () => undefined,
   });
   await m.applyLoadBuildPlan(
      okWorkerPlan(
         makePlanOutcome({
            plan: makeBuildPlan(),
            materializePlans: {
               [SOURCE_ID]: {
                  sourceName: "orders",
                  sourceID: SOURCE_ID,
                  buildSourceName: "orders__build",
                  columns: [],
                  storedColumns: COLUMNS,
                  persist: {},
               } as never,
            },
            databaseSourceEligibility: {
               eligibleEntityIds: new Set([ADDRESS]),
               refused: {},
            },
         }),
      ),
   );
   m.setServeDestinationConfig(
      () =>
         ({
            connections: {
               lookupConnection: async () =>
                  failing(() => state.storageReads++),
            },
         }) as never,
   );
   return { m, state };
}

/** The plan's one database table, bound with a window from now. */
const database = (windowSeconds?: number): FreshnessManifest =>
   ({
      [ADDRESS]: {
         tableName: "orders_t",
         connectionName: "duckdb",
         contract: contractFor(),
         schema: COLUMNS,
         ...(windowSeconds !== undefined
            ? {
                 dataAsOf: new Date(Date.now()).toISOString(),
                 freshnessWindowSeconds: windowSeconds,
                 freshnessFallback: "live",
              }
            : {}),
      },
   }) as unknown as FreshnessManifest;

const readAs = (o: ObservedColumns): ReadonlyMap<string, ObservedColumns> =>
   new Map([[ADDRESS, o]]);

const storageEntries = (): Record<string, ManifestEntry> => ({
   "stored-orders": {
      sourceEntityId: "stored-orders",
      sourceName: "orders",
      physicalTableName: "orders_s",
      storageDestinationName: "lake",
      contract: contractFor(),
   } as unknown as ManifestEntry,
});

async function settle(): Promise<void> {
   for (let i = 0; i < 200; i++) await Promise.resolve();
}

async function advance(ms: number): Promise<void> {
   jest.advanceTimersByTime(ms);
   await settle();
}

beforeEach(() => {
   jest.useFakeTimers();
});
afterEach(() => {
   jest.useRealTimers();
});

describe("the commit at a freshness edge", () => {
   it("compiles every model's served copy again once a bound table's window lapses", async () => {
      const { model, calls } = fakeModel();
      const { m } = await facade(new Map([["m.malloy", model]]));
      m.bind({
         database: database(60),
         databaseAsGiven: true,
         observed: readAs({ columns: COLUMNS }),
      });
      await settle();
      expect(m.snapshot().bindings).toHaveLength(1);
      const compiled = calls.prepare;
      expect(compiled).toBeGreaterThan(0);
      await advance(59_000);
      expect(calls.prepare).toBe(compiled);
      await advance(2_000);
      expect(calls.prepare).toBe(compiled + 1);
   });

   it("fires nothing once the package is released", async () => {
      const { model, calls } = fakeModel();
      const { m } = await facade(new Map([["m.malloy", model]]));
      m.bind({
         database: database(60),
         databaseAsGiven: true,
         observed: readAs({ columns: COLUMNS }),
      });
      await settle();
      const compiled = calls.prepare;
      m.dispose();
      await advance(120_000);
      expect(calls.prepare).toBe(compiled);
   });
});

describe("the storage= tier's unread retry", () => {
   it("reads again with the database tier's backoff while the read fails", async () => {
      const { m, state } = await facade();
      m.bind({
         storage: storageEntries(),
         storageObserved: new Map([
            ["stored-orders", { unread: "catalog_query_failed" as const }],
         ]),
      });
      const at: number[] = [];
      let elapsed = 0;
      for (let step = 0; step < 40; step++) {
         const before = state.storageReads;
         await advance(1_000);
         elapsed += 1_000;
         if (state.storageReads > before) {
            at.push(elapsed);
            elapsed = 0;
         }
      }
      expect(at.slice(0, 4)).toEqual([1_000, 2_000, 4_000, 8_000]);
      expect(state.warehouseReads).toBe(0);
   });

   it("schedules nothing once the package is released", async () => {
      const { m, state } = await facade();
      m.bind({
         storage: storageEntries(),
         storageObserved: new Map([
            ["stored-orders", { unread: "catalog_query_failed" as const }],
         ]),
      });
      m.dispose();
      await advance(120_000);
      expect(state.storageReads).toBe(0);
   });
});

describe("the order commits run in", () => {
   it("starts a commit only after the one before it has compiled", async () => {
      const { model, calls, hold } = fakeModel();
      const { m } = await facade(new Map([["m.malloy", model]]));
      const release = hold();
      const first = m.bindCompiled({
         database: database(),
         databaseAsGiven: true,
         observed: readAs({ columns: COLUMNS }),
      });
      await settle();
      const second = m.bindCompiled({
         database: {},
         databaseAsGiven: true,
         observed: new Map(),
      });
      await settle();
      // The first is still compiling: the second has not begun.
      expect(calls.prepareOver).toEqual([1]);
      // While it compiles, the models read the snapshot from before it.
      expect(m.hasUnreadDatabaseTables()).toBe(true);
      release();
      await Promise.all([first, second]);
      expect(calls.prepareOver).toEqual([1, -1, 2, -2]);
      expect(m.snapshot().bindings).toHaveLength(0);
   });
});

describe("simulation answers the lifecycle's own reads", () => {
   const build = () =>
      ({
         builtAt: "2026-11-29T00:00:00.000Z",
         entries: {},
         notes: [],
         reads: { read: 0, failed: 0, timedOut: 0, budgetSpent: 0 },
         tables: new Map([
            [
               ADDRESS,
               {
                  observed: { dialect: "duckdb", columns: COLUMNS },
                  facts: [],
               } as never,
            ],
         ]),
      }) as Parameters<PackageMaterialization["applySimulation"]>[0];

   it("a retry of a table the bind left unread reads the prediction", async () => {
      const { m, state } = await facade();
      m.applySimulation(build());
      m.bind({
         database: database(),
         databaseAsGiven: true,
         observed: readAs({ unread: "catalog_query_failed" }),
      });
      expect(m.hasUnreadDatabaseTables()).toBe(true);
      await advance(1_000);
      expect(m.hasUnreadDatabaseTables()).toBe(false);
      expect(state.warehouseReads).toBe(0);
   });

   it("the rebind after a failed stored read reads the prediction", async () => {
      const { m, state } = await facade();
      m.applySimulation(build());
      m.bind({
         database: database(),
         databaseAsGiven: true,
         observed: readAs({ dialect: "duckdb", columns: COLUMNS }),
      });
      expect(m.snapshot().bindings).toHaveLength(1);
      m.reportIncompatible([ADDRESS]);
      // Failed closed at once, until the rebind reads it back.
      expect(m.snapshot().bindings).toHaveLength(0);
      await advance(0);
      expect(m.snapshot().bindings).toHaveLength(1);
      expect(m.hasUnreadDatabaseTables()).toBe(false);
      expect(state.warehouseReads).toBe(0);
   });
});
