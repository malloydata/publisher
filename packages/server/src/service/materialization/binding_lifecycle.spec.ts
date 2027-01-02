// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What the binding lifecycle reads of the bound tables: a run's hold goes through
 * the one source it has, with its trigger, and a simulated build's prediction
 * answers as one. And what a bind says of a source that no table can serve.
 */

import { describe, expect, it } from "bun:test";
import {
   makeBuildPlan,
   makePlanOutcome,
   okWorkerPlan,
} from "../../test_helpers/materialization_test_fixtures";
import { boundOverPlan } from "../../test_helpers/bound_over_plan";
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
import { storedHandle, unaddressedHandle } from "./domain/binding";
import { storedTablesReached } from "./serve/whole_query";
import type { SimulatedBuild } from "./simulated_build";

const ADDRESS = "build-orders";
const COLUMNS = [{ name: "id", type: "INTEGER" }];
const READ: ObservedColumns = { dialect: "duckdb", columns: COLUMNS };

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
   more: Partial<Parameters<typeof makePlanOutcome>[0]> = {},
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
   await plan.load(okWorkerPlan(makePlanOutcome({ plan: planned, ...more })));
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

describe("a run's own read of the tables it would carry", () => {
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

describe("a package that is not a saved version, whose plan left a source out", () => {
   it("holds it where it declares refuse, until a plan has it", async () => {
      const sourceID = "held@m.malloy";
      const omitted = makeBuildPlan({
         omittedSources: [{ sourceID, reason: "upstream_check_incomplete" }],
      });
      const heldBy = async (
         more: Partial<Parameters<typeof makePlanOutcome>[0]>,
      ) => {
         const { source } = recordingSource(() => READ);
         const b = await lifecycle(source, omitted, more);
         return pin(b.snapshot(), new Date()).store.refused.filter((t) =>
            t.sourceIDs.includes(sourceID),
         );
      };
      expect(
         await heldBy({
            unplanned: {
               files: ["m.malloy"],
               readAgain: ["m.malloy"],
               refusing: [{ sourceID, name: "held" }],
            },
         }),
      ).toMatchObject([
         {
            address: unaddressedHandle(sourceID),
            sourceName: "held",
            built: false,
            code: "load-table-unbuilt",
         },
      ]);
      expect(await heldBy({})).toEqual([]);
   });

   it("holds a stored source for its view under that source's own table", async () => {
      const planned = makeBuildPlan();
      const [{ sourceID, sourceEntityId }] = Object.values(planned.sources!);
      const { source } = recordingSource(() => READ);
      const b = await lifecycle(source, planned, {
         unplanned: {
            files: ["m.malloy"],
            refusing: [{ sourceID, name: "orders" }],
         },
      });
      const pinned = pin(b.snapshot(), new Date());
      expect(
         storedTablesReached(pinned, new Set([sourceID]), {
            leftOut: new Map(),
            notFound: new Set(),
         }),
      ).toMatchObject([
         { sourceName: "orders", state: "absent", ownRefusal: null },
      ]);
      expect(pinned.store.refused).toMatchObject([{ over: sourceEntityId }]);
   });

   it("counts that table as built, bound or withdrawn", () => {
      const planned = makeBuildPlan();
      const [{ sourceID }] = Object.values(planned.sources!);
      const { snapshot } = boundOverPlan(
         makePlanOutcome({
            plan: planned,
            unplanned: {
               files: ["m.malloy"],
               refusing: [{ sourceID, name: "orders", heldFor: ["v"] }],
            },
         }),
         { tables: { [ADDRESS]: { tableName: "orders_t" } } },
      );
      const handle = snapshot.handles.get(
         storedHandle(unaddressedHandle(sourceID)),
      );
      // Named by the manifest, and not read here, so the bind left it out.
      expect(handle).toMatchObject({
         refusing: {
            over: ADDRESS,
            built: true,
            withdrawn: true,
            heldFor: ["v"],
         },
      });
      expect(pin(snapshot, new Date()).store.refused).toMatchObject([
         { code: "load-table-withdrawn", heldFor: ["v"] },
      ]);
   });

   it("holds a stored source that refuses itself once, as that", async () => {
      const planned = makeBuildPlan();
      const [orders] = Object.values(planned.sources!);
      orders.freshness = { fallback: "refuse" } as never;
      const { source } = recordingSource(() => READ);
      const b = await lifecycle(source, planned, {
         unplanned: {
            files: ["m.malloy"],
            refusing: [
               { sourceID: orders.sourceID, name: "orders", heldFor: ["v"] },
            ],
         },
      });
      const { refused } = pin(b.snapshot(), new Date()).store;
      expect(refused.map(({ address }) => address)).toEqual([ADDRESS]);
      expect(refused[0]).not.toHaveProperty("heldFor");
   });

   it("keeps the reason of one that is refused itself", async () => {
      const { source } = recordingSource(() => READ);
      const b = await lifecycle(
         source,
         makeBuildPlan({
            refusedSources: {
               "gated@m.malloy": {
                  name: "gated",
                  sourceID: "gated@m.malloy",
                  tier: "database",
                  reason: "access_filter",
                  message: "a row filter stands on it",
                  freshness: { fallback: "refuse" },
               },
            } as never,
         }),
         {
            unplanned: {
               files: ["m.malloy"],
               refusing: [{ sourceID: "gated@m.malloy", name: "gated" }],
            },
         },
      );
      expect(pin(b.snapshot(), new Date()).store.refused).toMatchObject([
         { sourceName: "gated", unplanned: "access_filter" },
      ]);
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

   it("is refused before any build, load-table-unbuilt, never answered live", () => {
      const { snapshot } = boundOverPlan(
         makePlanOutcome({
            plan: makeBuildPlan({
               refusedSources: {
                  "unkeyed@m.malloy": refused("refuse"),
               } as never,
            }),
         }),
         {},
      );
      const pinned = pin(snapshot, new Date());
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

   it("is held when its refusal is terminal too, and is left live when its fallback is live, and to the extract binder when it is an extract", () => {
      const { snapshot } = boundOverPlan(
         makePlanOutcome({
            plan: makeBuildPlan({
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
         }),
         {},
      );
      expect(pin(snapshot, new Date()).store.refused).toMatchObject([
         {
            address: unaddressedHandle("gated@m.malloy"),
            sourceIDs: ["gated@m.malloy"],
            built: false,
            code: "load-table-unbuilt",
            unplanned: "access_filter",
         },
      ]);
   });
});
