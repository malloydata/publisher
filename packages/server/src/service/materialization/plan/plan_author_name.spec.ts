// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A build plan entry that is a persisted view's or named query's generated
// build source (`tq__v1__view`, `q1__query`) carries `authorName`, the name
// its author wrote: `tq -> v1` for a view, `q1` for a query, whichever
// spelling declared it (`#(materialize)` or `#(materialize)`), as its refusal
// names it. A plain source's entry, whose `name` is the author's, has none.
import { afterEach, describe, expect, it } from "bun:test";
import { tempBuildPlanPackages } from "../../../test_helpers/incremental_test_harness";
import { installSettings } from "../../../test_helpers/settings_env";
import { derivePackagePlan } from "./build_plan";
import { compilePackageBuildPlan } from "./build_plan_compile";

const packages = tempBuildPlanPackages();
let restore: (() => void) | undefined;
afterEach(async () => {
   restore?.();
   restore = undefined;
   await packages.cleanup();
});

const ROWS = `duckdb.sql("SELECT 1 AS id, 'a' AS cat")`;

describe("a build plan entry's authorName", () => {
   for (const sigil of ["#(materialize)", "#(materialize)"]) {
      it(`names a ${sigil} view as <source> -> <view> and a query by its name, and a plain source not at all`, async () => {
         restore = installSettings({ env: {} }).restore;
         const pkg = await packages.create({
            "m.malloy": `##! experimental.persistence
source: base is ${ROWS}
source: tq is base extend {
  ${sigil}
  view: v1 is { group_by: cat }
}
${sigil}
query: q1 is base -> { aggregate: n is count() }
${sigil}
source: plain is base -> { group_by: id }
`,
         });
         const outcome = derivePackagePlan(
            await compilePackageBuildPlan(pkg),
            null,
         );
         const byName = Object.fromEntries(
            Object.values(outcome.plan!.sources).map((s) => [
               s.name,
               s.authorName,
            ]),
         );
         expect(byName).toEqual({
            tq__v1__view: "tq -> v1",
            q1__query: "q1",
            plain: undefined,
         });
         expect(
            Object.values(outcome.plan!.sources).find(
               (s) => s.name === "plain",
            ),
         ).not.toHaveProperty("authorName");
      });
   }
});

describe("a build plan entry's authorTableName", () => {
   it("is a rollup's name= as written, and absent for a rollup without one and for any other entry", async () => {
      restore = installSettings({ env: {} }).restore;
      const pkg = await packages.create({
         "m.malloy": `##! experimental.persistence
source: base is ${ROWS}
source: named is base extend {
  #(rollup) grain=["cat"] name="analytics.orders_by_day"
  measure: n is count()
}
source: unnamed is base extend {
  #(rollup) grain=["cat"]
  measure: m is count()
}
#(materialize)
source: plain is base -> { group_by: id }
`,
      });
      const sources = Object.values(
         derivePackagePlan(await compilePackageBuildPlan(pkg), null).plan!
            .sources,
      );
      const rollups = sources
         .filter((s) => s.origin === "rollup")
         .map((s) => [s.preaggregate?.baseSourceName, s.authorTableName]);
      expect(rollups.sort()).toEqual([
         ["named", "analytics.orders_by_day"],
         ["unnamed", undefined],
      ]);
      // The plan's own name is unchanged: the container and Publisher's name.
      const named = sources.find(
         (s) => s.preaggregate?.baseSourceName === "named",
      )!;
      expect(named.name).not.toBe("analytics.orders_by_day");
      for (const s of sources) {
         if (s.authorTableName === undefined) {
            expect(s).not.toHaveProperty("authorTableName");
         }
      }
      expect(sources.find((s) => s.name === "plain")).not.toHaveProperty(
         "authorTableName",
      );
   });
});
