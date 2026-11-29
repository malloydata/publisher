// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A gated base's `storage=` rollup: the plan and the build ask one question.
 *
 * A rollup's table derives from its base, so its own gate outcome reads the
 * base's gate as inherited whatever the base declares. The build's
 * inherited-row-filter check (assertTierEligible) used to read that outcome
 * and refuse every gated base's `storage=` rollup the plan listed, so none was
 * ever built. A rollup is now admitted on its base's proven gates alone
 * (`rollupGateEnforcedAtRead`), the plan's question, and `govern()` grafts and
 * re-proves them on the variant at read. A `#(materialize)` or `#@ persist`
 * source inheriting a row filter is still refused, as before.
 */

import { describe, expect, it } from "bun:test";
import { planPackages } from "../../../test_helpers/materialization_fixture";
import { tierGateInputs } from "./eligibility_collect";
import { assertTierEligible } from "./materialization_eligibility";
import type { CompiledPlan } from "../../../test_helpers/materialization_fixture";

const HEAD = `##! experimental.givens
##! experimental.persistence
given: REGION :: string
#(secure)
given: TENANTS :: string[]
source: tenants is duckdb.sql("""select 'acme' as tid, 'gold' as tier""") extend { primary_key: tid }
source: items is duckdb.sql("""select 1 as order_id, 'A' as sku""")
source: raw is duckdb.sql("""select 1 as id, 'acme' as tenant, 'east' as region, 'A' as category, 10.0 as amount""") extend { primary_key: id }
`;

/** The build's storage gate on the plan's one rollup: its refusal, if any. */
function buildRefusal(c: CompiledPlan, base: string): Error | undefined {
   const rollups = Object.values(c.tables).filter(
      (t) => t.kind === "rollup" && t.rollup?.baseSourceName === base,
   );
   expect(rollups).toHaveLength(1);
   try {
      assertTierEligible(rollups[0].source, true, tierGateInputs(c));
      return undefined;
   } catch (err) {
      return err as Error;
   }
}

/** Whether the plan reports `base`'s rollup not built. */
const notBuilt = (c: CompiledPlan, base: string) =>
   (c.annotationFindings ?? []).some(
      (f) => f.code === "rollup-not-built" && f.message.includes(`"${base}"`),
   );

const BUILT: [label: string, model: string][] = [
   [
      "a scalar given compared with = (the r4 P3/P4 shape)",
      `#(access_filter) region = $REGION
source: k is raw extend {
  #(rollup) grain=["category", "region"] storage="lake"
  measure: total is amount.sum()
}`,
   ],
   [
      "a secure array given read by in",
      `#(access_filter) tenant in $TENANTS
source: k is raw extend {
  #(rollup) grain=["tenant"] storage="lake"
  measure: total is amount.sum()
}`,
   ],
   [
      "a grain through a join",
      `#(access_filter) tenant in $TENANTS
source: k is raw extend {
  join_one: t is tenants on tenant = t.tid
  #@ preaggregate grain="tenant, t.tier" storage="lake"
  measure: total is amount.sum()
}`,
   ],
   [
      "two measures at one grain",
      `#(access_filter) tenant in $TENANTS
source: k is raw extend {
  #@ preaggregate grain="tenant" storage="lake"
  measure: total is amount.sum()
  #@ preaggregate grain="tenant" storage="lake"
  measure: n is count()
}`,
   ],
];

describe("a gated base's storage= rollup the plan lists, the build builds", () => {
   const packages = planPackages({ PERSIST_STORAGE_MODE: "on" });
   for (const [label, model] of BUILT) {
      it(label, async () => {
         const { c } = await packages.plan(`${HEAD}${model}\n`);
         expect(notBuilt(c, "k")).toBe(false);
         expect(buildRefusal(c, "k")).toBeUndefined();
      });
   }
});

describe("a gated base's storage= rollup the plan refuses, the build refuses", () => {
   const packages = planPackages({ PERSIST_STORAGE_MODE: "on" });

   it("a gate column off the grain", async () => {
      const { c } = await packages.plan(
         `${HEAD}#(access_filter) region = $REGION
source: k is raw extend {
  #(rollup) grain=["category"] storage="lake"
  measure: total is amount.sum()
}
`,
      );
      expect(notBuilt(c, "k")).toBe(true);
      expect(Object.values(c.tables).some((t) => t.kind === "rollup")).toBe(
         false,
      );
   });

   it("an inherited gate, the gated-sources switch off", async () => {
      const { c } = await packages.plan(
         `${HEAD}#(access_filter) region = $REGION
source: gated is raw
source: k is gated extend {
  #(rollup) grain=["category", "region"] storage="lake"
  measure: total is amount.sum()
}
`,
      );
      expect(notBuilt(c, "k")).toBe(true);
      expect(Object.values(c.tables).some((t) => t.kind === "rollup")).toBe(
         false,
      );
   });
});
