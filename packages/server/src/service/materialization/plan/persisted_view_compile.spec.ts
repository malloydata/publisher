// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The persisted-view leg's compile (persisted_view_compile.ts), through the
 * planner: the reasons a persisted view or named query is refused at plan
 * that no other spec pins. A refused one is answered live, so each case also
 * checks that no table is planned for it. The gated-view reasons are pinned
 * in gate_refusal_wording.spec.ts, and the build over an upstream's table in
 * persisted_view_over_stored.spec.ts.
 */

import { describe, expect, it } from "bun:test";
import { planPackages } from "../../../test_helpers/materialization_fixture";
import { derivePackagePlan } from "./build_plan";

const RAW = `##! experimental { persistence givens }
source: raw is duckdb.sql("""
  select * from (values ('a', 'x', 1.5), ('b', 'y', 2.5)) as t(cat, region, amt)
""")
`;

const packages = planPackages();

async function planOf(model: string) {
   const { c } = await packages.plan({ "m.malloy": model });
   const plan = derivePackagePlan(c, null).plan!;
   return {
      refused: Object.values(plan.refusedSources ?? {}) as {
         name: string;
         reason: string;
         message: string;
      }[],
      planned: Object.values(c.tables).map((t) => t.source.name),
   };
}

describe("a persisted view or named query refused at plan", () => {
   it("refuses a view whose source inherits a row filter through ->", async () => {
      const { refused, planned } = await planOf(`${RAW}
given: C :: string is 'a'

#(access_filter) cat = $C
source: gated is raw extend {}

source: derived is gated -> { select: cat, amt } extend {
  measure: total is amt.sum()
  #(materialize)
  view: by_cat is { group_by: cat; aggregate: total }
}
`);
      expect(planned).not.toContain("derived__by_cat__view");
      const ours = refused.find((r) => r.name === "derived__by_cat__view");
      expect(ours?.message).toContain(
         "its source inherits a row filter through `->`, which filters the derivation's base, not the rows a stored result holds",
      );
   });

   it("refuses a named query whose result nests", async () => {
      const { refused, planned } = await planOf(`${RAW}
source: s is raw extend { measure: total is amt.sum() }

#(materialize)
query: nested is s -> {
  group_by: cat
  nest: by_region is { group_by: region; aggregate: total }
}
`);
      const ours = refused.filter((r) => r.name.startsWith("nested"));
      expect(planned.filter((n) => n.startsWith("nested"))).toEqual([]);
      expect(ours.map((r) => r.message).join("\n")).toContain(
         "its result nests, which a persisted query cannot answer from its table yet",
      );
   });

   it("plans the same view shape unrefused when nothing above applies", async () => {
      const { refused, planned } = await planOf(`${RAW}
source: s is raw extend {
  measure: total is amt.sum()
  #(materialize)
  view: by_cat is { group_by: cat; aggregate: total }
}

#(materialize)
query: flat is s -> { group_by: cat; aggregate: total }
`);
      expect(refused).toEqual([]);
      expect(planned).toContain("s__by_cat__view");
      expect(planned.some((n) => n.startsWith("flat"))).toBe(true);
   });
});
