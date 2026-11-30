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
import type { SimulatedBuild } from "./simulated_build";

const ADDRESS = "build-orders";
const COLUMNS = [{ name: "id", type: "INTEGER" }];
const READ: ObservedColumns = { dialect: "duckdb", columns: COLUMNS };
const UNREAD: ObservedColumns = { unread: "catalog_query_failed" };

/**
 * A source that records each read as `tier:trigger:ids` and answers
 * `answer` for every table.
 */
function recordingSource(answer: () => ObservedColumns) {
   const reads: string[] = [];
   const source: ObservedColumnsSource = {
      readDatabase: async (entries, trigger: TableReadTrigger) => {
         reads.push(`database:${trigger}:${Object.keys(entries).join(",")}`);
         return new Map(Object.keys(entries).map((id) => [id, answer()]));
      },
      readStorage: async (entries, _site, trigger: TableReadTrigger) => {
         reads.push(`storage:${trigger}:${Object.keys(entries).join(",")}`);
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
      destinationSchema: () => undefined,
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
   it("answers each predicted table's columns, and not_found for the rest, on both tiers", async () => {
      const source = simulatedColumns(build());
      const entries = {
         [ADDRESS]: {},
         other: {},
      } as unknown as FreshnessManifest;
      const db = await source.readDatabase(entries, "bind");
      expect(db.get(ADDRESS)).toBe(READ);
      expect(db.get("other")).toEqual({ unread: "not_found" });
      const st = await source.readStorage(
         entries as unknown as Record<string, ManifestEntry>,
         undefined,
         "retry",
      );
      expect(st.get(ADDRESS)).toBe(READ);
   });
});

describe("every read goes through the one source, with its trigger", () => {
   it("the caller's read, then the unread retry's", async () => {
      let answer: ObservedColumns = UNREAD;
      const { source, reads } = recordingSource(() => answer);
      const b = await lifecycle(source);
      const observed = await b.readDatabaseColumns(database());
      b.bind({ database: database(), databaseAsGiven: true, observed });
      expect(b.hasUnreadDatabaseTables()).toBe(true);
      answer = READ;
      await advance(1_000);
      expect(reads).toEqual([
         `database:bind:${ADDRESS}`,
         `database:retry:${ADDRESS}`,
      ]);
      expect(b.hasUnreadDatabaseTables()).toBe(false);
   });

   it("the storage= tier's retry", async () => {
      let answer: ObservedColumns = UNREAD;
      const { source, reads } = recordingSource(() => answer);
      const b = await lifecycle(source);
      b.bind({
         storage: stored(),
         storageObserved: new Map([["stored-orders", UNREAD]]),
      });
      await advance(1_000);
      answer = READ;
      await advance(2_000);
      await advance(60_000);
      expect(reads).toEqual([
         "storage:retry:stored-orders",
         "storage:retry:stored-orders",
      ]);
   });

   it("the rebind after a failed stored read, on both tiers", async () => {
      const { source, reads } = recordingSource(() => READ);
      const b = await lifecycle(source);
      b.bind({
         database: database(),
         databaseAsGiven: true,
         observed: new Map([[ADDRESS, READ]]),
         storage: stored(),
         storageObserved: new Map([["stored-orders", READ]]),
      });
      b.reportIncompatible([ADDRESS]);
      await advance(0);
      expect(reads).toEqual([
         `database:bind:${ADDRESS}`,
         "storage:bind:stored-orders",
      ]);
      expect(b.hasUnreadDatabaseTables()).toBe(false);
   });

   it("a run's hold of the tables it would carry", async () => {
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
      expect(reads.sort()).toEqual([
         `database:run:${ADDRESS}`,
         "storage:run:stored-orders",
      ]);
      expect(held.unread.size).toBe(0);
   });
});

describe("readColumnsFrom", () => {
   it("moves every later read, a retry's included, to the new source", async () => {
      const warehouse = recordingSource(() => UNREAD);
      const b = await lifecycle(warehouse.source);
      b.readColumnsFrom(simulatedColumns(build()));
      b.bind({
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
   it("reads nothing more: no retry on either tier, no rebind", async () => {
      const { source, reads } = recordingSource(() => UNREAD);
      const b = await lifecycle(source);
      b.bind({
         database: database(),
         databaseAsGiven: true,
         observed: new Map([[ADDRESS, UNREAD]]),
         storage: stored(),
         storageObserved: new Map([["stored-orders", UNREAD]]),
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
         readStorage: async () => new Map(),
      };
      const b = await lifecycle(source);
      b.bind({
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
