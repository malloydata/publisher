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
            plan: makeBuildPlan({ sources: { [VIEW.sourceID]: VIEW } }),
            persistedViews,
         }),
      ),
   );
   await plan.refreshExtractPlan(async () => [EXTRACT]);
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
});
