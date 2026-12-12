// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A model file's companion must import every source the file plans, even
 * one its `export { … }` list leaves out. Only those names are added to
 * the export list, so a file that imports the model without a name list
 * binds what it always did, and may declare a name the model keeps
 * unexported.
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

   it("fails safe when it redefines a stored source the model keeps unexported", async () => {
      // `hidden` must be importable by a.malloy's companion, so it is added
      // to a.malloy's export list there; m.malloy's own `hidden` then
      // collides where m's companion reads a.malloy through its cross-file
      // parent. The source whose build meets the collision is refused and
      // answered live, never built wrong; the others are contained.
      const { c } = await packages.plan({
         "a.malloy": `##! experimental { persistence }
#@ persist name="ex_hidden"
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
      expect(planned).toEqual(["a", "b", "hidden"]);
      expect(refused.map(([name, reason]) => [name, reason])).toEqual([
         ["q", "generated_build_failed"],
      ]);
      for (const [, , message] of refused) {
         expect(message).toContain("is served live");
         expect(message).toContain(
            "the model's export list hides 'hidden', which an importing model redefines; select the names you import, or rename one",
         );
         expect(message).not.toContain("Publisher bug");
      }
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
