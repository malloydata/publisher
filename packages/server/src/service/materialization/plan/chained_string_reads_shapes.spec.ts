// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which `storage=` persisted sources record the strings their build compares
 * over stored upstreams in their own destination (`TablePlan.stringReads`,
 * read at plan by `chainedStringReads`), by the source's shape.
 */

import { afterAll, describe, expect, it } from "bun:test";
import { tempBuildPlanPackages } from "../../../test_helpers/incremental_test_harness";
import { compilePackageBuildPlan } from "./build_plan_compile";

const MODEL = `##! experimental.persistence
source: raw is duckdb.sql("""SELECT 1 AS id, 'A' AS c""")
#@ persist name="pa" storage="lake"
source: pa is raw -> { group_by: id, c }
#@ persist name="pq" storage="lake"
source: pq is pa -> { group_by: c; aggregate: n is count() }
#@ persist name="ps" storage="lake"
source: ps is duckdb.sql("""SELECT c, count(*) AS n FROM %{ pa } GROUP BY c""")
`;

describe("the string reads a storage= source over a stored upstream records", () => {
   const packages = tempBuildPlanPackages();
   afterAll(() => packages.cleanup());

   it("a query source records what it compares; a .sql() source records why it cannot", async () => {
      const pkg = await packages.create(MODEL);
      const plan = await compilePackageBuildPlan(pkg);
      const byName = Object.fromEntries(
         Object.entries(plan.tables).map(([id, t]) => [
            id.split("@")[0],
            t.stringReads,
         ]),
      );
      const pa = Object.keys(plan.tables).find((id) => id.startsWith("pa@"));
      expect(byName.pa).toBeUndefined();
      expect(byName.pq).toEqual({
         reads: [{ upstream: pa, names: ["c"], held: ["c"], need: "equality" }],
      });
      // The reader follows a query's base; a `.sql()` source has none, so
      // it records the refusal a build stacking on `pa` would be refused
      // with. This one's build reads `pa`'s SQL, not its table, so nothing
      // refuses it.
      expect(byName.ps).toEqual({
         refused:
            "the base its strings are read on is not named (its query runs on an inline `extend` or an unnamed query); declare that base as a source of its own and build this one over it by name",
      });
      expect(plan.annotationFindings ?? []).toEqual([]);
   });
});
