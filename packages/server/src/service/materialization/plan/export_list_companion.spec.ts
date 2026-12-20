// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored source must be exported by its file: a generated build imports
 * it from there. One its file's `export { … }` lists leave out is refused
 * (`generated_build_failed`, naming the list) and answered live, and so is
 * an extension built over it; a file with no list exports everything.
 */

import { describe, expect, it } from "bun:test";
import { planPackages } from "../../../test_helpers/materialization_fixture";
import { derivePackagePlan } from "./build_plan";

const packages = planPackages();

const plannedAndRefused = (
   c: Parameters<typeof derivePackagePlan>[0],
): { planned: string[]; refused: string[][] } => {
   const plan = derivePackagePlan(c, null).plan;
   return {
      planned: Object.values(plan?.sources ?? {})
         .map((s) => s.name)
         .sort(),
      refused: Object.values(plan?.refusedSources ?? {})
         .map((r) => [r.name, r.reason, r.message])
         .sort(),
   };
};

describe("a non-selective importer of a model with an export list", () => {
   it("declares its own source named like one the model keeps unexported, and builds as on main", async () => {
      const { c } = await packages.plan({
         "a.malloy": `##! experimental { persistence }
source: helper is duckdb.sql("SELECT 1 AS k")
#(materialize) name="ex_a"
source: a is duckdb.sql("SELECT 1 AS k, 2 AS v") -> { select: k, v }
export { a }
`,
         "m.malloy": `##! experimental { persistence }
import "a.malloy"
source: helper is duckdb.sql("SELECT 2 AS k")
#(materialize) name="ex_b"
source: b is a extend { where: v > 0 }
#(materialize) name="ex_q"
source: q is a -> { group_by: k }
`,
      });
      expect(plannedAndRefused(c)).toEqual({
         planned: ["a", "b", "q"],
         refused: [],
      });
   });

   it("refuses a stored source the model keeps unexported, and builds the rest", async () => {
      const { c } = await packages.plan({
         "a.malloy": `##! experimental { persistence }
#(materialize) name="ex_hidden"
source: hidden is duckdb.sql("SELECT 1 AS k") -> { select: k }
#(materialize) name="ex_a"
source: a is duckdb.sql("SELECT 1 AS k, 2 AS v") -> { select: k, v }
export { a }
`,
         "m.malloy": `##! experimental { persistence }
import "a.malloy"
source: hidden is duckdb.sql("SELECT 2 AS k")
#(materialize) name="ex_b"
source: b is a extend { where: v > 0 }
#(materialize) name="ex_q"
source: q is a -> { group_by: k }
`,
      });
      const { planned, refused } = plannedAndRefused(c);
      expect(planned).toEqual(["a", "b", "q"]);
      expect(refused).toEqual([
         [
            "hidden",
            "generated_build_failed",
            "#(materialize) on source \"hidden\" is not built, so the source is served live: its file's `export { … }` list leaves it out, so its build cannot import it: a stored source must be exported by its file; add 'hidden' to the list.",
         ],
      ]);
   });
});

describe("a model whose export list spells a stored source's name with an escape", () => {
   it("plans the source: the escaped name is the same name, exported once", async () => {
      const { c } = await packages.plan({
         "a.malloy": `##! experimental { persistence }
#(materialize) name="ex_orders"
source: orders is duckdb.sql("SELECT 1 AS k") -> { select: k }
export { \`\\u006frders\` }
`,
      });
      expect(plannedAndRefused(c)).toEqual({
         planned: ["orders"],
         refused: [],
      });
   });
});

describe("a refused stored source a model keeps unexported", () => {
   it("is not exported to the companion, so an importer that redefines its name builds", async () => {
      const { c } = await packages.plan({
         "a.malloy": `##! experimental { persistence }
source: unlike is duckdb.sql("SELECT 1 AS id, 'x' AS region") extend {
  dimension: LOUD is upper(region)
  dimension: loud is lower(region)
}
#(materialize) name="ex_hidden"
source: hidden is unlike extend { primary_key: id }
#(materialize) name="ex_a"
source: a is duckdb.sql("SELECT 1 AS k, 2 AS v") -> { select: k, v }
export { a }
`,
         "m.malloy": `##! experimental { persistence }
import "a.malloy"
source: hidden is duckdb.sql("SELECT 2 AS k")
#(materialize) name="ex_b"
source: b is a extend { where: v > 0 }
#(materialize) name="ex_q"
source: q is a -> { group_by: k }
`,
      });
      const { planned, refused } = plannedAndRefused(c);
      expect(planned).toEqual(["a", "b", "q"]);
      expect(refused.map(([name, reason]) => [name, reason])).toEqual([
         ["hidden", "column_name_case_collision"],
      ]);
   });
});

describe("an unexported stored source with an invalid incremental declaration", () => {
   it("is malformed, materialize-bad-value, not merely refused", async () => {
      const { c } = await packages.plan({
         "a.malloy": `##! experimental { persistence }
#(materialize) name="ex_inc" refresh="incremental"
source: inc is duckdb.sql("SELECT 1 AS k") -> { select: k }
#(materialize) name="ex_a"
source: a is duckdb.sql("SELECT 1 AS k, 2 AS v") -> { select: k, v }
export { a }
`,
      });
      expect(
         c.annotationFindings
            .filter((f) => f.subject === "inc")
            .map((f) => [f.code, f.outcome]),
      ).toEqual([["materialize-bad-value", "malformed"]]);
   });
});

describe("an extension in another file over a stored parent its file keeps unexported", () => {
   it("is refused upstream_table_unusable, never built by recomputing the parent", async () => {
      const { c } = await packages.plan({
         "a.malloy": `##! experimental { persistence }
#(materialize) name="ex_hidden"
source: hidden is duckdb.sql("SELECT 1 AS id") -> { select: id }
source: b is hidden extend { dimension: r2 is id + 1 }
export { b }
`,
         "m.malloy": `##! experimental { persistence }
import { b } from "a.malloy"
#(materialize) name="ex_ext"
source: ext is b extend { where: id > 0 }
`,
      });
      const { planned, refused } = plannedAndRefused(c);
      expect(planned).toEqual([]);
      expect(refused.map(([name, reason]) => [name, reason])).toEqual([
         ["ext", "upstream_table_unusable"],
         ["hidden", "generated_build_failed"],
      ]);
      expect(refused.find(([name]) => name === "ext")?.[2]).toContain(
         "export { … }",
      );
   });
});
