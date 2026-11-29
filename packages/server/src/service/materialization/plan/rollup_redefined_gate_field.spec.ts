// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A rollup whose base inherits a row filter over a field the base's own
 * `extend` redefines (excepts and re-adds, or renames away and re-adds) is
 * refused at plan, on either tier: the filter reads another column on the
 * base than where it was written, which live refuses (`redefined_field`),
 * while on the rollup's variant the name is a plain stored column. The router
 * re-proves every grafted filter on the live entry point as well
 * (`QueryGovernor.graftsBindOnLive`); this is the plan's half.
 */

import { describe, expect, it } from "bun:test";
import {
   type CompiledPlan,
   planPackages,
} from "../../../test_helpers/materialization_fixture";

const HEAD = `##! experimental.givens
##! experimental.persistence
given: REGION :: string
source: raw is duckdb.sql("""select 1 as id, 'acme' as tenant, 'east' as region, 'A' as category, 10.0 as amount""") extend { primary_key: id }
#(access_filter) region = $REGION
source: gated is raw
`;

/** Whether the plan reports `base`'s rollup not built, and why. */
const notBuilt = (c: CompiledPlan, base: string) =>
   (c.annotationFindings ?? []).find(
      (f) => f.code === "rollup-not-built" && f.message.includes(`"${base}"`),
   )?.message;

const rollupPlanned = (c: CompiledPlan) =>
   Object.values(c.tables).some((t) => t.kind === "rollup");

describe("a rollup over a redefined gate field", () => {
   const packages = planPackages({
      PERSIST_STORAGE_MODE: "on",
      PUBLISHER_MATERIALIZE_GATED_SOURCES: "true",
   });
   const shapes: [label: string, extension: string][] = [
      [
         "except: and a new definition",
         "except: region\n  dimension: region is tenant",
      ],
      [
         "rename: away and a new definition",
         "rename: region_orig is region\n  dimension: region is tenant",
      ],
   ];
   for (const [label, extension] of shapes) {
      for (const [where, placement] of [
         ["storage=", ' storage="lake"'],
         ["in the database", ""],
      ]) {
         it(`${label}, ${where}`, async () => {
            const { c } = await packages.plan(
               `${HEAD}source: k is gated extend {
  ${extension}
  #(rollup) grain=["category", "region"]${placement}
  measure: total is amount.sum()
}
`,
            );
            expect(notBuilt(c, "k")).toContain("which the source redefines");
            expect(rollupPlanned(c)).toBe(false);
         });
      }
   }

   it("an inherited row filter over a field the base keeps is still planned", async () => {
      const { c } = await packages.plan(
         `${HEAD}source: k is gated extend {
  dimension: other is tenant
  #(rollup) grain=["category", "region"] storage="lake"
  measure: total is amount.sum()
}
`,
      );
      expect(notBuilt(c, "k")).toBeUndefined();
      expect(rollupPlanned(c)).toBe(true);
   });

   it("a source's own row filter over a field it defines itself is still planned", async () => {
      const { c } = await packages.plan(
         `${HEAD}#(access_filter) region = $REGION
source: k is raw extend {
  except: region
  dimension: region is tenant
  #(rollup) grain=["category", "region"] storage="lake"
  measure: total is amount.sum()
}
`,
      );
      expect(notBuilt(c, "k")).toBeUndefined();
      expect(rollupPlanned(c)).toBe(true);
   });
});
