// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import {
   applyMutant,
   mutationSummaryLine,
   mutantsOf,
   outcomeOf,
   sampleMutants,
} from "./mutation";

// The mutants a model allows, how each is applied, and how a mutant's check
// is read. A run against a real package is shown by check_tests.e2e.spec.ts.

const MODEL = `// orders, with a filter
#(doc) "a < b" in a doc is not code
#(authorize) 'analyst' = $ROLE
#(access_filter) region in $REGIONS
#|(test)
  where="x > 1"
|#
source: orders is shop.table('orders') extend {
  dimension: region_code is lower(region)
  dimension: label is 'a > b'  // not a comparison either: a < b
  measure: revenue is total.sum()
  view: big is { where: total > 100 and region = 'emea' }
  join_one: c is customers on customer_id = c.id
  view: arrow is { group_by: region } -> { select: * }
}
`;

describe("mutantsOf", () => {
   const mutants = mutantsOf("m.malloy", MODEL);
   const at = (line: number) =>
      mutants
         .filter((m) => m.line === line)
         .map((m) => `${m.kind} ${m.before} -> ${m.after}`);

   it("deletes each access line, and touches no other annotation, comment or string", () => {
      expect(at(3)).toEqual(["drop-access #(authorize) 'analyst' = $ROLE -> "]);
      expect(at(4)).toEqual([
         "drop-access #(access_filter) region in $REGIONS -> ",
      ]);
      for (const line of [1, 2, 5, 6, 7, 10]) expect(at(line)).toEqual([]);
   });

   it("flips comparisons and logic, swaps aggregates and case, drops a where", () => {
      expect(at(9)).toEqual(["case lower( -> upper("]);
      expect(at(11)).toEqual(["aggregate .sum() -> .max()"]);
      expect(at(12)).toEqual([
         "comparison > -> >=",
         "comparison = -> !=",
         "logic and -> or",
      ]);
      expect(at(13)).toEqual(["comparison = -> !="]);
   });

   it("leaves an arrow alone", () => {
      expect(at(14)).toEqual([]);
   });
});

describe("applyMutant", () => {
   const mutants = mutantsOf("m.malloy", MODEL);

   it("changes exactly the one place", () => {
      const flip = mutants.find((m) => m.line === 12 && m.before === ">")!;
      const out = applyMutant(MODEL, flip).split("\n");
      expect(out[11]).toBe(
         "  view: big is { where: total >= 100 and region = 'emea' }",
      );
      expect(out.filter((l, i) => l !== MODEL.split("\n")[i])).toHaveLength(1);
   });

   it("deletes an access line, and comments out a dropped where", () => {
      const access = mutants.find((m) => m.kind === "drop-access")!;
      expect(applyMutant(MODEL, access).split("\n")[2]).toBe("");
      const [dropped] = mutantsOf(
         "m.malloy",
         "view: v is {\n  where: x > 1\n}",
      );
      expect(dropped.kind).toBe("drop-where");
      expect(
         applyMutant("view: v is {\n  where: x > 1\n}", dropped).split("\n")[1],
      ).toBe("  // mutant: where: x > 1");
   });
});

describe("outcomeOf", () => {
   it("reads a passing check as survived, a failing test as caught, a load error as not compiled", () => {
      expect(outcomeOf(0, "", "").outcome).toBe("survived");
      expect(
         outcomeOf(
            1,
            "m.malloy:3:1: error: test orders.unique failed: 1 value …\n",
            "PUBLISHER_TESTS failed …\nPUBLISHER_CHECK_OK environments=1 packages=1 load_errors=0 errors=0 warnings=0\n",
         ),
      ).toEqual({ outcome: "caught", caughtBy: ["orders.unique"] });
      expect(
         outcomeOf(
            1,
            "",
            "PUBLISHER_CHECK_FAILED environments=1 packages=1 load_errors=1 errors=3 warnings=0\n",
         ).outcome,
      ).toBe("not_compiled");
      expect(outcomeOf(2, "", "").outcome).toBe("error");
      // A check that failed with no test failing did not judge the mutant.
      expect(
         outcomeOf(
            1,
            "m.malloy:3:1: error: test orders.rows not run: it did not load\n",
            "PUBLISHER_CHECK_OK environments=1 packages=1 load_errors=0 errors=0 warnings=0\n",
         ).outcome,
      ).toBe("error");
   });
});

describe("outcomeOf, from the child's results", () => {
   it("credits a warn test that fails only on the mutant, and a name with spaces", () => {
      const results = [
         { name: "order total", status: "failed", severity: "error" },
         { name: "old warn", status: "failed", severity: "warn" },
         { name: "new warn", status: "failed", severity: "warn" },
      ];
      expect(
         outcomeOf(1, "", "", results.slice(0, 1), new Set()).caughtBy,
      ).toEqual(["order total"]);
      expect(
         outcomeOf(0, "", "", results.slice(1), new Set(["old warn"])),
      ).toEqual({ outcome: "caught", caughtBy: ["new warn"] });
      expect(
         outcomeOf(0, "", "", results.slice(1, 2), new Set(["old warn"]))
            .outcome,
      ).toBe("survived");
   });
});

describe("mutantsOf, in a triple-quoted string", () => {
   it("plants nothing in SQL that spans lines", () => {
      const text = [
         'source: s is shop.sql("""',
         "  SELECT * FROM t",
         "  WHERE amount > 10",
         '""") extend {',
         "  dimension: big is amount > 10",
         "}",
      ].join("\n");
      expect(mutantsOf("m.malloy", text).map((m) => m.line)).toEqual([5]);
   });
});

describe("mutantsOf, around comments", () => {
   it("a delimiter in a comment changes nothing, and no comment form is mutated", () => {
      const text = [
         '// SQL example: """',
         "source: s is t extend {",
         "  measure: a is total.sum() -- total.sum()",
         "  /* total.sum() */ measure: b is total.sum()",
         "  dimension: big is amount > 10",
         "}",
      ].join("\n");
      const lines = mutantsOf("m.malloy", text)
         .filter((m) => m.kind === "aggregate" || m.kind === "comparison")
         .map((m) => `${m.line}:${m.column}`);
      expect(lines).toEqual(["3:22", "4:40", "5:28"]);
   });
});

describe("sampleMutants", () => {
   it("never takes a symlinked model as a target", () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "mutants-"));
      try {
         fs.writeFileSync(
            path.join(dir, "base.malloy"),
            "source: s is duckdb.table('t') extend {\n  where: x > 1\n}\n",
         );
         fs.symlinkSync(
            path.join(dir, "base.malloy"),
            path.join(dir, "alias.malloy"),
         );
         const { chosen } = sampleMutants(dir, 100, 1);
         expect(chosen.length).toBeGreaterThan(0);
         expect(chosen.every((m) => m.file === "base.malloy")).toBe(true);
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });
});

describe("mutationSummaryLine", () => {
   it("gives no score when no mutant was judged", () => {
      expect(
         mutationSummaryLine([{ seed: 1, possible: 1, results: [] }]),
      ).toContain("score=none");
   });
});
