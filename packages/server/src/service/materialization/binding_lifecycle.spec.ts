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
import type { BuildPlan } from "./domain/types";
import { pin } from "./domain/binding";
import { unaddressedHandle } from "./binding_lifecycle";
import type { SimulatedBuild } from "./simulated_build";
import { resetDeprecatedUsageMetricsForTest } from "../../deprecations/deprecated_usage_metrics";
import {
   startMetricsHarness,
   type MetricsHarness,
} from "../../test_helpers/metrics_harness";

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

/** A lifecycle over the one-source plan (or `planned`), reading through `columns`. */
async function lifecycle(
   columns: ObservedColumnsSource,
   planned: BuildPlan = makeBuildPlan(),
) {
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
   await plan.load(okWorkerPlan(makePlanOutcome({ plan: planned })));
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

   it("a bind that reads a table a query's read failed on judges it: no longer withdrawn, unless the broker turned the read away", async () => {
      const refused: ObservedColumns = {
         unread: "catalog_query_failed",
         transient: true,
         brokerRefused: true,
      };
      const { source } = recordingSource(() => READ);
      const b = await lifecycle(source);
      const withdrawn = () =>
         (b as unknown as { readFailed: Set<string> }).readFailed;
      const bind = (observed: ObservedColumns) =>
         b.bindCompiled({
            database: database(),
            databaseAsGiven: true,
            observed: new Map([[ADDRESS, observed]]),
         });
      (b as unknown as { readFailed: Set<string> }).readFailed = new Set([
         ADDRESS,
      ]);
      await bind(refused);
      expect(withdrawn().has(ADDRESS)).toBe(true);
      await bind(READ);
      expect(withdrawn().has(ADDRESS)).toBe(false);
   });

   it("never abandons a table whose reads the broker keeps turning away", async () => {
      const refused: ObservedColumns = {
         unread: "catalog_query_failed",
         transient: true,
         brokerRefused: true,
      };
      const { source, reads } = recordingSource(() => refused);
      const b = await lifecycle(source);
      await b.bindCompiled({
         database: database(),
         databaseAsGiven: true,
         observed: new Map([[ADDRESS, refused]]),
      });
      // Ten retries back off to a minute; then it keeps reading, a minute
      // apart, rather than give up.
      for (let i = 0; i < 20; i++) await advance(60_000);
      const retries = reads.filter((r) => r.startsWith("database:retry:"));
      expect(retries.length).toBeGreaterThan(12);
      b.dispose();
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

describe("a host's bind counts the deprecated entry fields it sends", () => {
   let harness: MetricsHarness;
   beforeEach(async () => {
      harness = await startMetricsHarness();
      resetDeprecatedUsageMetricsForTest();
   });
   afterEach(async () => {
      resetDeprecatedUsageMetricsForTest();
      await harness.shutdown();
   });
   const used = (feature: string) =>
      harness.collectCounter("publisher_deprecated_usage_total", { feature });

   it("counts an ignored freshness field and origin: preaggregate on a bind as given, once per entry per bind", async () => {
      const { source } = recordingSource(() => READ);
      const b = await lifecycle(source);
      const sent = {
         [ADDRESS]: {
            ...database()[ADDRESS],
            freshnessWindowSeconds: 3600,
            origin: "preaggregate",
         },
         other: { ...database()[ADDRESS], freshnessFallback: "stale_ok" },
         plain: database()[ADDRESS],
      } as unknown as FreshnessManifest;
      for (let i = 0; i < 2; i++) {
         await b.bindCompiled({
            database: sent,
            databaseAsGiven: true,
            observed: new Map([[ADDRESS, READ]]),
         });
      }
      expect(await used("entry_freshness_fields")).toBe(4);
      expect(await used("entry_origin_preaggregate")).toBe(2);
   });

   it("counts a stored entry a build wrote that names no generation, once per entry per bind", async () => {
      const { source } = recordingSource(() => READ);
      const b = await lifecycle(source);
      const built = {
         ...database()[ADDRESS],
         builtAt: "2026-12-01T00:00:00.000Z",
      };
      const sent = {
         [ADDRESS]: built,
         current: { ...built, builtAddress: "current", generation: 3 },
         tableOnly: { tableName: "t_only" },
      } as unknown as FreshnessManifest;
      for (let i = 0; i < 2; i++) {
         await b.bindCompiled({
            database: sent,
            databaseAsGiven: true,
            observed: new Map([[ADDRESS, READ]]),
         });
      }
      expect(await used("stored_entry_without_generation")).toBe(2);
   });

   it("counts nothing for entries that send neither", async () => {
      const { source } = recordingSource(() => READ);
      const b = await lifecycle(source);
      await b.bindCompiled({
         database: database(),
         databaseAsGiven: true,
         observed: new Map([[ADDRESS, READ]]),
      });
      expect(await used("entry_freshness_fields")).toBe(0);
      expect(await used("entry_origin_preaggregate")).toBe(0);
   });
});

describe("a refused source declared refuse, with no address", () => {
   const refused = (fallback: "refuse" | "live", tier = "database") => ({
      name: "unkeyed",
      sourceID: "unkeyed@m.malloy",
      tier,
      reason: "address_unresolved",
      message: "its text address could not be computed",
      freshness: { fallback },
   });

   it("is refused before any build, load-table-unbuilt, never answered live", async () => {
      const { source } = recordingSource(() => READ);
      const b = await lifecycle(
         source,
         makeBuildPlan({
            refusedSources: { "unkeyed@m.malloy": refused("refuse") } as never,
         }),
      );
      await b.bindCompiled({ database: {}, databaseAsGiven: true });
      const pinned = pin(b.snapshot(), new Date());
      const held = pinned.store.refused.find((t) =>
         t.sourceIDs.includes("unkeyed@m.malloy"),
      );
      expect(held).toMatchObject({
         address: unaddressedHandle("unkeyed@m.malloy"),
         sourceName: "unkeyed",
         built: false,
         code: "load-table-unbuilt",
      });
   });

   it("is left live when its fallback is live, when its refusal is terminal, and to the extract binder when it is an extract", async () => {
      const { source } = recordingSource(() => READ);
      const b = await lifecycle(
         source,
         makeBuildPlan({
            refusedSources: {
               "unkeyed@m.malloy": refused("live"),
               "ex@m.malloy": {
                  ...refused("refuse", "extract"),
                  sourceID: "ex@m.malloy",
               },
               "gated@m.malloy": {
                  ...refused("refuse"),
                  sourceID: "gated@m.malloy",
                  reason: "access_filter",
               },
            } as never,
         }),
      );
      await b.bindCompiled({ database: {}, databaseAsGiven: true });
      expect(pin(b.snapshot(), new Date()).store.refused).toEqual([]);
   });
});
