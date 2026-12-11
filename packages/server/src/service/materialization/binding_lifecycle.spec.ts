// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The binding lifecycle on its own, on a fake clock, reading through a fake
 * observed-columns source: every read it makes (the bind's caller's, a
 * retry's, the rebind's, a run's hold) goes through the one source it holds,
 * with its trigger; swapping in a simulated build's prediction moves every
 * later read; and a released lifecycle reads nothing more.
 */

import { afterEach, beforeEach, describe, expect, it, jest } from "bun:test";
import {
   makeBuildPlan,
   makePlanOutcome,
   okWorkerPlan,
} from "../../test_helpers/materialization_test_fixtures";
import { contractFor } from "../../test_helpers/contract_fixture";
import type { TableReadTrigger } from "../../materialization_metrics";
import {
   BindingLifecycle,
   type ObservedColumnsSource,
   simulatedColumns,
} from "./binding_lifecycle";
import type {
   FreshnessManifest,
   ManifestEntry,
   ObservedColumns,
} from "./domain/types";
import { PlanLifecycle } from "./plan_lifecycle";
import { testFilePath, testSourceID } from "../../test_helpers/test_file_url";
import type { SimulatedBuild } from "./simulated_build";

const ADDRESS = "build-orders";
const COLUMNS = [{ name: "id", type: "INTEGER" }];
const READ: ObservedColumns = { dialect: "duckdb", columns: COLUMNS };
const UNREAD: ObservedColumns = { unread: "catalog_query_failed" };

/**
 * A source that records each read as `database:trigger:ids` and answers
 * `answer` for every table.
 */
function recordingSource(answer: () => ObservedColumns) {
   const reads: string[] = [];
   const source: ObservedColumnsSource = {
      readDatabase: async (entries, trigger: TableReadTrigger) => {
         reads.push(`database:${trigger}:${Object.keys(entries).join(",")}`);
         return new Map(Object.keys(entries).map((id) => [id, answer()]));
      },
   };
   return { source, reads };
}

/** A lifecycle over the one-source plan, reading through `columns`. */
async function lifecycle(columns: ObservedColumnsSource) {
   const held: { binding?: BindingLifecycle } = {};
   const plan = new PlanLifecycle(
      {
         packageName: () => "pkg",
         versionId: () => undefined,
         metadata: () => ({}) as never,
         buildPlanPackage: {} as never,
      },
      () => held.binding?.publish(),
   );
   await plan.load(okWorkerPlan(makePlanOutcome({ plan: makeBuildPlan() })));
   const binding = new BindingLifecycle({
      owner: {
         packageName: () => "pkg",
         versionId: () => undefined,
         models: () => new Map(),
         packagePath: () => "/pkg",
         malloyConfig: () => ({}) as never,
      },
      plan,
      mode: () => "local",
      columns,
   });
   held.binding = binding;
   return binding;
}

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
   "stored-orders": {
      sourceEntityId: "stored-orders",
      sourceName: "orders",
      physicalTableName: "orders_s",
      storageDestinationName: "lake",
      contract: contractFor(),
   } as unknown as ManifestEntry,
});

const build = (): SimulatedBuild =>
   ({
      builtAt: "2026-11-29T00:00:00.000Z",
      entries: {},
      notes: [],
      reads: { read: 0, failed: 0, timedOut: 0, budgetSpent: 0 },
      tables: new Map([[ADDRESS, { observed: READ, facts: [] } as never]]),
   }) as unknown as SimulatedBuild;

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

describe("simulatedColumns", () => {
   it("answers each predicted table's columns, and not_found for the rest", async () => {
      const source = simulatedColumns(build());
      const entries = {
         [ADDRESS]: {},
         other: {},
      } as unknown as FreshnessManifest;
      const db = await source.readDatabase(entries, "bind");
      expect(db.get(ADDRESS)).toBe(READ);
      expect(db.get("other")).toEqual({ unread: "not_found" });
   });
});

describe("every read goes through the one source, with its trigger", () => {
   it("the caller's read, then the unread retry's", async () => {
      let answer: ObservedColumns = UNREAD;
      const { source, reads } = recordingSource(() => answer);
      const b = await lifecycle(source);
      const observed = await b.readDatabaseColumns(database());
      await b.bindCompiled({
         database: database(),
         databaseAsGiven: true,
         observed,
      });
      expect(b.hasUnreadDatabaseTables()).toBe(true);
      answer = READ;
      await advance(1_000);
      expect(reads).toEqual([
         `database:bind:${ADDRESS}`,
         `database:retry:${ADDRESS}`,
      ]);
      expect(b.hasUnreadDatabaseTables()).toBe(false);
   });

   it("the rebind after a failed stored read", async () => {
      const { source, reads } = recordingSource(() => READ);
      const b = await lifecycle(source);
      await b.bindCompiled({
         database: database(),
         databaseAsGiven: true,
         observed: new Map([[ADDRESS, READ]]),
      });
      b.reportIncompatible([ADDRESS]);
      await advance(0);
      expect(reads).toEqual([`database:bind:${ADDRESS}`]);
      expect(b.hasUnreadDatabaseTables()).toBe(false);
   });

   it("a run's hold of the tables it would carry, never a storage destination's entry", async () => {
      const { source, reads } = recordingSource(() => READ);
      const b = await lifecycle(source);
      const held = await b.holdCarriedToContracts({
         ...stored(),
         [ADDRESS]: {
            sourceEntityId: ADDRESS,
            sourceName: "orders",
            physicalTableName: "orders_t",
            connectionName: "duckdb",
            contract: contractFor(),
         } as unknown as ManifestEntry,
      });
      expect(reads).toEqual([`database:run:${ADDRESS}`]);
      expect(held.unread.size).toBe(0);
   });
});

describe("readColumnsFrom", () => {
   it("moves every later read, a retry's included, to the new source", async () => {
      const warehouse = recordingSource(() => UNREAD);
      const b = await lifecycle(warehouse.source);
      b.readColumnsFrom(simulatedColumns(build()));
      await b.bindCompiled({
         database: database(),
         databaseAsGiven: true,
         observed: new Map([[ADDRESS, UNREAD]]),
      });
      await advance(1_000);
      expect(b.hasUnreadDatabaseTables()).toBe(false);
      expect(warehouse.reads).toEqual([]);
   });
});

describe("a released lifecycle", () => {
   it("reads nothing more: no retry, no rebind", async () => {
      const { source, reads } = recordingSource(() => UNREAD);
      const b = await lifecycle(source);
      await b.bindCompiled({
         database: database(),
         databaseAsGiven: true,
         observed: new Map([[ADDRESS, UNREAD]]),
      });
      b.dispose();
      b.reportIncompatible([ADDRESS]);
      await advance(120_000);
      expect(reads).toEqual([]);
   });

   it("drops a retry whose read was in flight when it was released", async () => {
      let release!: () => void;
      const gate = new Promise<void>((r) => (release = r));
      const reads: string[] = [];
      const source: ObservedColumnsSource = {
         readDatabase: async (entries, trigger) => {
            reads.push(trigger);
            await gate;
            return new Map(Object.keys(entries).map((id) => [id, READ]));
         },
      };
      const b = await lifecycle(source);
      await b.bindCompiled({
         database: database(),
         databaseAsGiven: true,
         observed: new Map([[ADDRESS, UNREAD]]),
      });
      await advance(1_000);
      expect(reads).toEqual(["retry"]);
      b.dispose();
      release();
      await advance(120_000);
      // Its read landed after the release: nothing committed, nothing more read.
      expect(b.hasUnreadDatabaseTables()).toBe(true);
      expect(reads).toEqual(["retry"]);
   });
});

describe("declaringModelLookup", () => {
   const def = (ids: Record<string, string>) => ({
      contents: Object.fromEntries(
         Object.entries(ids).map(([name, sourceID]) => [
            name,
            { type: "table", name, sourceID, fields: [] },
         ]),
      ),
   });
   const ORDERS = testSourceID("orders", "pkg", "a.malloy");
   const ELSEWHERE = testSourceID("trips", "pkg", "gone.malloy");

   async function over(models: () => Map<string, unknown>) {
      const plan = new PlanLifecycle(
         {
            packageName: () => "pkg",
            versionId: () => undefined,
            metadata: () => ({}) as never,
            buildPlanPackage: {} as never,
         },
         () => {},
      );
      await plan.load(okWorkerPlan(makePlanOutcome({ plan: makeBuildPlan() })));
      return new BindingLifecycle({
         owner: {
            packageName: () => "pkg",
            versionId: () => undefined,
            models: models as never,
            packagePath: () => testFilePath("pkg"),
            malloyConfig: () => ({}) as never,
         },
         plan,
         mode: () => "local",
         columns: recordingSource(() => READ).source,
      });
   }

   it("answers the declaring file's model, reading each model once per model set", async () => {
      // m.malloy imports orders and is listed first; a.malloy declares it.
      const importer = def({ orders: ORDERS, trips: ELSEWHERE });
      const declaring = def({ orders: ORDERS });
      let reads = 0;
      const model = (d: unknown) => ({
         getModelDef: () => {
            reads += 1;
            return d;
         },
      });
      let models = new Map<string, unknown>([
         ["m.malloy", model(importer)],
         ["a.malloy", model(declaring)],
      ]);
      const binding = await over(() => models);
      expect(binding.declaringModelLookup(ORDERS)).toBe(declaring);
      const afterFirst = reads;
      for (let i = 0; i < 10; i++) {
         expect(binding.declaringModelLookup(ORDERS)).toBe(declaring);
      }
      expect(reads).toBe(afterFirst);
      // A declaring file no model is: the first model that holds it.
      expect(binding.declaringModelLookup(ELSEWHERE)).toBe(importer);
      expect(
         binding.declaringModelLookup(testSourceID("nope", "pkg", "a.malloy")),
      ).toBe(undefined);
      // A reload replaces the set, and the index with it.
      const reloaded = def({ orders: ORDERS });
      models = new Map([["a.malloy", model(reloaded)]]);
      expect(binding.declaringModelLookup(ORDERS)).toBe(reloaded);
      binding.dispose();
   });
});
