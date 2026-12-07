// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Characterization of the build plan's edges over chained `#@ persist`
 * builds (`finishBuildPlan`): each row plans a package and reads what the
 * plan kept, the edges it recorded, and every refusal's reason and message,
 * as they are today. The rows include a persisted source joined in by a
 * stage's SQL source: the edge is recorded whether the stage's build reads
 * the join or prunes it.
 */

import { describe, expect, it } from "bun:test";
import { planPackages } from "../../../test_helpers/materialization_fixture";
import { derivePackagePlan } from "./build_plan";

const packages = planPackages();

const RAW = `##! experimental { persistence }
source: raw is duckdb.sql("""
  select * from (values ('a', 'x', 1.5), ('b', 'y', 2.5)) as t(cat, region, amt)
""")

#@ persist
source: a is raw -> { select: cat, region, amt }
`;

const B = `${RAW}
#@ persist
source: b is a -> { group_by: cat; aggregate: total is amt.sum() }
`;

/** A stored upstream joined in by a SQL source a `->` stage reads. */
const CRM = (placement: string) => `##! experimental { persistence }
source: crm_raw is duckdb.sql("""
  select * from (values ('a', 'east', 1.5)) as t(category, region, amount)
""")

#@ persist ${placement}
source: crm_current is crm_raw -> {
  group_by: category, region
  aggregate: amt is amount.sum()
}

source: d_raw is duckdb.sql("""
  select * from (values ('a', 'east', 3.0)) as t(category, region, amount)
""") extend {
  join_one: cur is crm_current on category = cur.category and region = cur.region
}
`;
const STAGE_USES_JOIN = `
source: d11_incl is d_raw -> {
  group_by: category, region, cur_amt is cur.amt
  aggregate: amt is amount.sum()
}
`;
const STAGE_PRUNES_JOIN = `
source: d11_incl is d_raw -> {
  group_by: category, region
  aggregate: amt is amount.sum()
}
`;
const DEALS = (placement: string) => `
#@ persist ${placement}
source: deals11 is d11_incl extend { where: amt > 0 }
`;

interface Row {
   label: string;
   model: string;
   planned: string[];
   edges: Record<string, string[]>;
   refused: { name: string; reason: string; message: string }[];
}

const ROWS: Row[] = [
   {
      label: "a chained build is planned over its upstream, with an edge to it",
      model: B,
      planned: ["a", "b"],
      edges: { a: [], b: ["a"] },
      refused: [],
   },
   {
      label: "a database stage that reads a stored join through a SQL source keeps its edge and is planned",
      model: `${CRM('name="rp_crm"')}${STAGE_USES_JOIN}${DEALS('name="rp_deals"')}`,
      planned: ["crm_current", "deals11"],
      edges: { crm_current: [], deals11: ["crm_current"] },
      refused: [],
   },
   {
      // The edge is structural: it is recorded though the build prunes the
      // join.
      label: "a database stage whose join to a stored source the build prunes keeps the edge and is planned",
      model: `${CRM('name="rp_crm"')}${STAGE_PRUNES_JOIN}${DEALS('name="rp_deals"')}`,
      planned: ["crm_current", "deals11"],
      edges: { crm_current: [], deals11: ["crm_current"] },
      refused: [],
   },
];

describe("the build plan's edges over chained builds", () => {
   for (const row of ROWS) {
      it(row.label, async () => {
         const { c } = await packages.plan({ "m.malloy": row.model });
         const plan = derivePackagePlan(c, null).plan!;
         const nameOf = (id: string) =>
            c.tables[id]?.source.name ?? id.slice(0, id.indexOf("@"));
         const edges: Record<string, string[]> = {};
         for (const build of c.builds) {
            for (const [id, reads] of Object.entries(build.dependsOn)) {
               edges[nameOf(id)] = reads.map(nameOf).sort();
            }
         }
         expect(Object.values(c.tables).map((t) => t.source.name)).toEqual(
            row.planned,
         );
         expect(edges).toEqual(row.edges);
         expect(
            Object.values(plan.refusedSources ?? {}).map((r) => ({
               name: r.name,
               reason: r.reason as string,
               message: r.message,
            })),
         ).toEqual(row.refused);
      });
   }
});
