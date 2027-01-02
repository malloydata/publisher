// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The plan lifecycle's extract plan joins each extract to its stored
 * upstreams exactly as the join itself does (extract_stored_upstreams.ts),
 * over the build plan in force and the plan's records by sourceID, never by
 * parsing a name: a view whose names hold `__` is found by its record, and
 * one the plan holds no record for is refused.
 */

import { describe, expect, it } from "bun:test";
import {
   makeBuildPlan,
   makePlanOutcome,
   okWorkerPlan,
} from "../../test_helpers/materialization_test_fixtures";
import { withStoredUpstreams } from "../extracts/extract_stored_upstreams";
import type { PlannedExtract } from "./domain/extract_generation";
import type { BuildPlan } from "./domain/types";
import { PlanLifecycle } from "./plan_lifecycle";

type Source = NonNullable<BuildPlan["sources"]>[string];

// Source v, view by__id: its build source is v__by__id__view, which a split
// of the name would read as source v__by, view id.
const VIEW: Source = {
   name: "v__by__id__view",
   sourceID: "v__by__id__view@m.malloy",
   connectionName: "pg",
   sourceEntityId: "v__by__id__view_address",
   sql: "SELECT 1",
   columns: [],
   modelPath: "m.malloy",
   origin: "view",
} as Source;

const EXTRACT = {
   target: "credible.e",
   address: "e__x0123456789abcdef",
   queryExpression: "v -> by__id",
   reads: [
      {
         name: "v",
         modelPath: "m.malloy",
         text: "source: v is pg.table('public.orders') extend {}",
      },
   ],
} as unknown as PlannedExtract;

async function lifecycle(
   persistedViews: Record<string, { sourceName: string; viewName: string }>,
   buildPlan: Partial<BuildPlan> = { sources: { [VIEW.sourceID]: VIEW } },
   extract: PlannedExtract = EXTRACT,
   refusedRollups: Record<string, { baseSourceName: string }> = {},
): Promise<PlanLifecycle> {
   const plan = new PlanLifecycle(
      {
         packageName: () => "pkg",
         versionId: () => undefined,
         metadata: () => ({}) as never,
         buildPlanPackage: {} as never,
      },
      () => undefined,
   );
   await plan.load(
      okWorkerPlan(
         makePlanOutcome({
            plan: makeBuildPlan(buildPlan),
            persistedViews,
            refusedRollups: refusedRollups as never,
         }),
      ),
   );
   await plan.refreshExtractPlan(async () => [extract]);
   return plan;
}

const labels = (p: readonly PlannedExtract[]) =>
   p.map((e) => (e.storedUpstreams ?? []).map((u) => [u.label, u.origin]));

describe("the plan lifecycle's extract plan", () => {
   it("joins a view whose names hold __ by the plan's record, as the join does", async () => {
      const views = {
         [VIEW.sourceID]: { sourceName: "v", viewName: "by__id" },
      };
      const plan = await lifecycle(views);
      expect(labels(plan.extractPlan)).toEqual([[["v.by__id", "view"]]]);
      expect(plan.extractPlan[0].refusal).toBeUndefined();
      expect(plan.extractPlan).toEqual(
         withStoredUpstreams([EXTRACT], plan.buildPlan, {
            persistedViews: views,
            refusedRollups: {},
         }),
      );
   });

   it("refuses the extract when the plan holds no record of that view, as the join does", async () => {
      const plan = await lifecycle({});
      expect(plan.extractPlan[0].refusal?.message).toContain("v__by__id__view");
      expect(plan.extractPlan).toEqual(
         withStoredUpstreams([EXTRACT], plan.buildPlan, {
            persistedViews: {},
            refusedRollups: {},
         }),
      );
   });

   it("refuses the extract when two views collide on one build name, so the plan names neither, as the join does", async () => {
      // View a__b -> c beside view a -> b__c: both build as a__b__c__view,
      // refused under one record, which the plan leaves unnamed.
      const collided = {
         name: "a__b__c__view",
         sourceID: "a__b__c__view@m.malloy",
         modelPath: "m.malloy",
         tier: "database",
         reason: "build_name_collision",
         message: "refused",
         origin: "view",
      } as unknown as NonNullable<BuildPlan["refusedSources"]>[string];
      const callsOther = {
         ...EXTRACT,
         queryExpression: "a -> b__c",
         reads: [
            {
               name: "a",
               modelPath: "m.malloy",
               text: "source: a is pg.table('public.orders') extend {}",
            },
         ],
      } as unknown as PlannedExtract;
      const buildPlan = {
         sources: {},
         refusedSources: { [collided.sourceID]: collided },
      };
      const plan = await lifecycle({}, buildPlan, callsOther);
      expect(plan.extractPlan[0].refusal?.code).toBe(
         "extract-upstream-refused",
      );
      expect(plan.extractPlan).toEqual(
         withStoredUpstreams([callsOther], plan.buildPlan, {
            persistedViews: {},
            refusedRollups: {},
         }),
      );
   });

   it("refuses an extract that reads a stored view through a nest or a join, as the join does", async () => {
      const views = {
         [VIEW.sourceID]: { sourceName: "v", viewName: "by__id" },
      };
      const viewText =
         "v is pg.table('t') extend { view: by__id is { group_by: id } }";
      const joinText =
         "s2 is pg.table('t') extend { join_one: j is v -> by__id on id = j.id }";
      for (const queryExpression of [
         // A nest, then a regroup.
         "v -> { nest: by__id } -> { group_by: id is by__id.id }",
         // A join to the view.
         "s2 -> { group_by: id, jid is j.id }",
      ]) {
         const reading = {
            ...EXTRACT,
            queryExpression,
            reads: [
               { name: "v", modelPath: "m.malloy", text: viewText },
               { name: "s2", modelPath: "m.malloy", text: joinText },
            ],
            // The compiled query reaches the view, but not as a call at its
            // head (model/ir/extract_view_reads.ts).
            viewReads: [
               {
                  modelPath: "m.malloy",
                  source: "v",
                  view: "by__id",
                  head: false,
                  other: true,
               },
            ],
         } as unknown as PlannedExtract;
         const plan = await lifecycle(
            views,
            { sources: { [VIEW.sourceID]: VIEW } },
            reading,
         );
         expect({
            queryExpression,
            code: plan.extractPlan[0].refusal?.code,
         }).toEqual({ queryExpression, code: "extract-upstream-refused" });
         expect(plan.extractPlan).toEqual(
            withStoredUpstreams([reading], plan.buildPlan, {
               persistedViews: views,
               refusedRollups: {},
            }),
         );
      }
   });

   it("names a refused rollup's base by the plan's record, as the join does", async () => {
      // The rollup r.s.total, refused: from its name alone its base could be
      // r or r.s, both of which the extract reads; the record says r.
      const refusedRollup = {
         name: "r.s.total",
         sourceID: "r.s.total[id]@m.malloy.preaggregate.malloy",
         modelPath: "m.malloy",
         tier: "database",
         reason: "reads_given",
         message: "refused",
         origin: "rollup",
      } as unknown as NonNullable<BuildPlan["refusedSources"]>[string];
      const rollups = {
         [refusedRollup.sourceID]: { baseSourceName: "r" },
      };
      const readsBoth = {
         ...EXTRACT,
         queryExpression: "r -> { group_by: id }",
         reads: [
            { name: "r", modelPath: "m.malloy", text: "" },
            { name: "r.s", modelPath: "m.malloy", text: "" },
         ],
      } as unknown as PlannedExtract;
      const plan = await lifecycle(
         {},
         {
            sources: {},
            refusedSources: { [refusedRollup.sourceID]: refusedRollup },
         },
         readsBoth,
         rollups,
      );
      expect(plan.extractPlan[0].refusal?.message).toContain(
         "reads the rollups of r, a stored rollup",
      );
      expect(plan.extractPlan).toEqual(
         withStoredUpstreams([readsBoth], plan.buildPlan, {
            persistedViews: {},
            refusedRollups: rollups,
         }),
      );
   });

   it("keeps no credential in why a source is refused", async () => {
      const plan = await lifecycle(
         {},
         {
            sources: {},
            refusedSources: {
               [VIEW.sourceID]: {
                  name: VIEW.name,
                  message: "no such table: postgres://u:FAKEPW9@h/db",
               } as never,
            },
         },
      );
      expect(plan.buildPlan?.refusedSources?.[VIEW.sourceID].message).toBe(
         "no such table: postgres://u:***@h/db",
      );
   });
});
