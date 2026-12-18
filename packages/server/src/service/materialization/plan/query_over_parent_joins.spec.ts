// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A query-shaped `#(materialize)` source over a stored `#(materialize)`
 * parent that joins another stored source (`rollup is daily -> { …
 * c.order_count … }`, `daily … extend { join_one: c is counts … }`) reads
 * that joined source's table, in every arrangement of the three across
 * files: its build depends on both, and it is addressed by that read, the
 * same address wherever the files put them. The parent's build source is
 * its columns' query, so it carries no join of its own; the query's copy of
 * the parent's file re-roots the joined source instead, in that file or
 * through a copy of the file that declares it.
 */

import { describe, expect, it } from "bun:test";
import { planPackages } from "../../../test_helpers/materialization_fixture";
import { derivePackagePlan } from "./build_plan";

const HEAD = "##! experimental { persistence }\n";
const ORDERS = `source: orders is duckdb.sql("SELECT 1 AS order_id, DATE '2026-01-01' AS order_date, 100 AS amount")\n`;
const COUNTS = `#(materialize) name="qj_counts"
source: counts is orders -> { group_by: order_date; aggregate: order_count is count() }
`;
const DAILY = `#(materialize) name="qj_daily"
source: daily is orders -> { group_by: order_date; aggregate: total_amount is amount.sum() } extend {
  join_one: c is counts on order_date = c.order_date
}
`;
const ROLLUP = `#(materialize) name="qj_rollup"
source: rollup is daily -> { aggregate: grand_total is total_amount.sum(), orders is c.order_count.sum() }
`;

const SHAPES: Record<string, Record<string, string>> = {
   "all in one file": {
      "model.malloy": `${HEAD}${ORDERS}${COUNTS}${DAILY}${ROLLUP}`,
   },
   "the parent and its joined source in an imported file": {
      "base.malloy": `${HEAD}${ORDERS}${COUNTS}${DAILY}`,
      "model.malloy": `${HEAD}import "base.malloy"\n${ROLLUP}`,
   },
   "the parent in an imported file, its joined source in a third": {
      "counts.malloy": `${HEAD}${ORDERS}${COUNTS}`,
      "daily.malloy": `${HEAD}import "counts.malloy"\n${DAILY}`,
      "model.malloy": `${HEAD}import "daily.malloy"\n${ROLLUP}`,
   },
   "the parent beside the query, its joined source in an imported file": {
      "counts.malloy": `${HEAD}${ORDERS}${COUNTS}`,
      "model.malloy": `${HEAD}import "counts.malloy"\n${DAILY}${ROLLUP}`,
   },
};

describe("a query over a stored parent, through the parent's join", () => {
   const packages = planPackages();
   for (const [label, files] of Object.entries(SHAPES)) {
      it(`reads the joined source's table: ${label}`, async () => {
         const { c } = await packages.plan(files);
         const dependsOn = Object.fromEntries(
            (c.builds ?? []).flatMap((b) =>
               Object.entries(b.dependsOn).map(([id, reads]) => [
                  id.split("@")[0],
                  reads.map((r) => r.split("@")[0]).sort(),
               ]),
            ),
         );
         expect(dependsOn.rollup).toEqual(["counts", "daily"]);
         const plan = derivePackagePlan(c, null).plan;
         expect(
            Object.values(plan?.sources ?? {})
               .map((s) => [s.name, s.sourceEntityId.slice(0, 12)])
               .sort(),
         ).toEqual([
            ["counts", "db765e053b57"],
            ["daily", "bc90b94ab1b2"],
            ["rollup", "f4176a3a7bb6"],
         ]);
      });
   }
});
