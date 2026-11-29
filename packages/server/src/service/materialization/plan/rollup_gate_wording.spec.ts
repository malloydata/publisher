// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Why a rollup of a gated source is not built, worded by the gate's case: a
 * gate the source inherits, and a gate the source declares itself that
 * reads through a join, are told apart, so neither is described as the
 * other.
 */

import { describe, expect, it } from "bun:test";
import { planPackages } from "../../../test_helpers/materialization_fixture";
import { tierGateInputs } from "./eligibility_collect";
import { assertTierEligible } from "./materialization_eligibility";

const HEAD = `##! experimental.givens
##! experimental.persistence
given: SEG :: string
source: cust is duckdb.sql("""select 1 as cid, 'a' as segment""") extend { primary_key: cid }
source: raw is duckdb.sql("""select 1 as cid, 'x' as region, 10.0 as amount""")
`;

/** The `rollup-not-built` messages a package's plan raises. */
const notBuilt = (findings: { code: string; message: string }[] | undefined) =>
   (findings ?? [])
      .filter((f) => f.code === "rollup-not-built")
      .map((f) => f.message);

describe("a gated source's rollup, refused in the words of its gate's case", () => {
   const packages = planPackages({ PERSIST_STORAGE_MODE: "on" });

   it("a gate the source declares itself, reading through a join", async () => {
      const { c } = await packages.plan(
         `${HEAD}#(access_filter) cust.segment = $SEG
source: orders is raw extend {
  join_one: cust with cid
  #(rollup) grain=["region"]
  measure: total is amount.sum()
}
`,
      );
      const messages = notBuilt(c.annotationFindings);
      expect(messages).toHaveLength(1);
      expect(messages[0]).toContain(
         "is the source's own but reads `cust`, through a join",
      );
      expect(messages[0]).not.toContain("inherited");
   });

   it("a gate the source inherits from a source it extends", async () => {
      const { c } = await packages.plan(
         `${HEAD}#(access_filter) region = $SEG
source: gated is raw extend { dimension: r is region }
source: orders is gated extend {
  #(rollup) grain=["region"]
  measure: total is amount.sum()
}
`,
      );
      const messages = notBuilt(c.annotationFindings);
      expect(messages).toHaveLength(1);
      expect(messages[0]).toContain("is inherited from a source it extends");
   });
});

describe("a storage= rollup the build refuses for its base's row filter names that base", () => {
   const packages = planPackages({ PERSIST_STORAGE_MODE: "on" });
   const GATED = `##! experimental.givens
##! experimental.persistence
#(secure)
given: TENANTS :: string[]
source: tenants is duckdb.sql("""select 'acme' as tid, 'gold' as tier""")
source: items is duckdb.sql("""select 1 as order_id, 'A' as sku""")
source: orders_raw is duckdb.sql("""select 1 as id, 'acme' as tenant, 10.0 as amount""")
`;
   const shapes: [label: string, body: string][] = [
      [
         "a grain through a join",
         `join_one: t is tenants on tenant = t.tid
  #@ preaggregate grain="tenant, t.tier" storage="lake"
  measure: total is amount.sum()`,
      ],
      [
         "a fan-out join",
         `join_many: it is items on id = it.order_id
  #@ preaggregate grain="tenant, it.sku" storage="lake"
  measure: total is amount.sum()`,
      ],
      [
         "two measures at one grain",
         `#@ preaggregate grain="tenant" storage="lake"
  measure: total is amount.sum()
  #@ preaggregate grain="tenant" storage="lake"
  measure: n is count()`,
      ],
      [
         "a #(rollup) line",
         `#(rollup) grain=["tenant"] storage="lake"
  measure: total is amount.sum()`,
      ],
   ];
   for (const [label, body] of shapes) {
      it(label, async () => {
         const { c } = await packages.plan(
            `${GATED}#(access_filter) tenant in $TENANTS
source: k is orders_raw extend {
  ${body}
}
`,
         );
         const [table] = Object.values(c.tables).filter(
            (t) => t.kind === "rollup",
         );
         let built: unknown;
         try {
            assertTierEligible(table.source, true, tierGateInputs(c));
         } catch (err) {
            built = err;
         }
         expect((built as Error).message).toContain(
            "cannot be materialized (storage): it is built from 'k', whose #(access_filter) row-level gate it reads through that base",
         );
         expect((built as Error).message).not.toContain(
            "derives from or extends",
         );
      });
   }

   // Characterization, for the follow-up: the build's check refuses a
   // gated base's storage= rollup whatever the gate's shape, a scalar given
   // compared with `=` (the r4 P3/P4 shape) as much as a secure array read
   // by `in`, while the plan still lists it. The r4 suite builds from the
   // plan by hand, so it never meets this check.
   it("a scalar given compared with = (the r4 P3/P4 shape) is refused by the build too", async () => {
      const { c } = await packages.plan(
         `##! experimental.givens
##! experimental.persistence
given: REGION :: string
source: orders_raw is duckdb.sql("""select 1 as id, 'east' as region, 'A' as category, 10.0 as amount""")
#(access_filter) region = $REGION
source: k is orders_raw extend {
  #(rollup) grain=["category", "region"] storage="lake"
  measure: total is amount.sum()
}
`,
      );
      const [table] = Object.values(c.tables).filter(
         (t) => t.kind === "rollup",
      );
      expect(() =>
         assertTierEligible(table.source, true, tierGateInputs(c)),
      ).toThrow("it is built from 'k', whose #(access_filter) row-level gate");
   });
});
