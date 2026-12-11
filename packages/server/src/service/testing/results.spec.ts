// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   failsRun,
   junitXml,
   resultLines,
   resultsDocument,
   runPassed,
   testsSummaryLine,
   type RunSummary,
   type TestResult,
   type TestStatus,
} from "./results";

function result(over: Partial<TestResult> = {}): TestResult {
   return {
      name: "orders.order_id.unique",
      subject: "orders.order_id",
      kind: "unique",
      status: "passed",
      severity: "error",
      failures: 0,
      maxFailures: 0,
      audience: "readers",
      runAs: "system",
      on: "fixtures",
      tags: [],
      environment: "shop",
      package: "tested-shop",
      model: "models/orders.malloy",
      file: "models/orders.malloy",
      line: 12,
      column: 3,
      durationMs: 4,
      details: [],
      affects: [],
      ...over,
   };
}

function summary(
   results: TestResult[],
   over: Partial<RunSummary> = {},
): RunSummary {
   return {
      seed: 7,
      on: "fixtures",
      durationMs: 1234,
      results,
      problems: [],
      ...over,
   };
}

describe("failsRun", () => {
   const matrix: [TestStatus, "error" | "warn", boolean][] = [
      ["passed", "error", false],
      ["passed", "warn", false],
      ["failed", "error", true],
      ["failed", "warn", false],
      ["not_run", "error", true],
      ["not_run", "warn", false],
      ["invalid", "error", true],
      ["invalid", "warn", true],
      ["xpassed", "error", true],
      ["xpassed", "warn", true],
      ["xfailed", "error", false],
      ["skipped", "error", false],
      ["not_applicable", "error", false],
   ];
   for (const [status, severity, fails] of matrix) {
      it(`${status} at severity ${severity} ${fails ? "fails" : "does not fail"} the run`, () => {
         expect(failsRun(result({ status, severity }))).toBe(fails);
      });
   }
});

describe("runPassed and the summary line", () => {
   it("passes with no failing result and no error problem", () => {
      const s = summary([
         result(),
         result({ name: "b", status: "xfailed" }),
         result({ name: "c", status: "failed", severity: "warn" }),
      ]);
      expect(runPassed(s)).toBe(true);
      expect(testsSummaryLine(s)).toBe(
         "PUBLISHER_TESTS ok on=fixtures seed=7 tests=3 passed=1 failed=1 xfailed=1 xpassed=0 " +
            "skipped=0 not_run=0 not_applicable=0 invalid=0 problems=0 duration_ms=1234",
      );
   });

   it("fails on an error problem, though every test passed", () => {
      const s = summary([result()], {
         problems: [
            { severity: "error", code: "test-golden-orphan", message: "x" },
         ],
      });
      expect(runPassed(s)).toBe(false);
      expect(testsSummaryLine(s)).toStartWith("PUBLISHER_TESTS failed ");
   });

   it("a warning problem does not fail it", () => {
      const s = summary([result()], {
         problems: [
            {
               severity: "warning",
               code: "test-override-unmatched",
               message: "x",
            },
         ],
      });
      expect(runPassed(s)).toBe(true);
   });
});

describe("resultLines", () => {
   it("prints a finding per result that did not pass, with its details", () => {
      const lines = resultLines(
         summary([
            result(),
            result({ status: "not_applicable", name: "na" }),
            result({
               name: "orders.unique",
               status: "failed",
               failures: 1,
               message: "1 value of (order_id) appears more than once",
               details: ["row: order_id=1"],
               reproduce: "run: x",
               affects: ["orders.by_region"],
            }),
         ]),
         false,
      );
      expect(lines).toEqual([
         "models/orders.malloy:12:3: error: test orders.unique failed: 1 value of (order_id) appears more than once (test-failed) [shop/tested-shop]",
         "    row: order_id=1",
         "    reproduce: run: x",
         "    affects: orders.by_region",
      ]);
   });

   it("a failed warn test prints as a warning; under GitHub it adds a workflow command", () => {
      const lines = resultLines(
         summary([
            result({ status: "failed", severity: "warn", message: "a: b, c" }),
         ]),
         true,
      );
      expect(lines[0]).toContain(": warning: test ");
      expect(lines[1]).toStartWith(
         "::warning file=models/orders.malloy,line=12,col=3,title=Malloy test::",
      );
   });
});

describe("junitXml", () => {
   const s = summary([
      result({ name: "ok" }),
      result({
         name: 'bad <&> "one"',
         status: "failed",
         message: "1 < 2",
         details: ["d & e"],
      }),
      result({ name: "skip", status: "skipped", message: "later" }),
      result({
         name: "warned",
         status: "failed",
         severity: "warn",
         message: "w",
      }),
      result({ name: "other", package: "other-pkg", status: "xpassed" }),
   ]);
   const text = junitXml(s);

   it("is an XML document with a suite per package and a case per test", () => {
      expect(text).toStartWith(
         '<?xml version="1.0" encoding="UTF-8"?>\n<testsuites ',
      );
      expect(text.trimEnd()).toEndWith("</testsuites>");
      expect(text.match(/<testsuite /g)).toHaveLength(2);
      expect(text.match(/<\/testsuite>/g)).toHaveLength(2);
      expect(text.match(/<testcase /g)).toHaveLength(5);
      expect(text).toContain(
         '<testsuites name="malloy" tests="5" failures="2" errors="0" time="1.234">',
      );
      expect(text).toContain(
         '<testsuite name="shop/tested-shop" tests="4" failures="1" errors="0" skipped="1"',
      );
   });

   it("escapes names, messages and bodies", () => {
      expect(text).toContain('name="bad &lt;&amp;&gt; &quot;one&quot;"');
      expect(text).toContain('message="1 &lt; 2"');
      expect(text).toContain("d &amp; e");
      // Every `<` that opens a tag is followed by a tag name, `/`, `?` or `!`.
      expect(text).not.toMatch(/<[^a-zA-Z/?!]/);
   });

   it("a warn failure is reported in system-out, not as a failure", () => {
      expect(text).toMatch(
         /name="warned"[^\n]*><system-out>failed \(severity warn\)/,
      );
      expect(text).toMatch(/name="other"[^\n]*><failure type="test-xpassed"/);
   });

   it("an error-level problem outside any test is an error case", () => {
      const withOrphan = junitXml(
         summary([result({ name: "ok" })], {
            problems: [
               {
                  severity: "error",
                  code: "test-golden-orphan",
                  message: "x.csv is named by no test",
                  environment: "shop",
                  package: "tested-shop",
                  file: "tests/expected/x.csv",
               },
               { severity: "warning", code: "w", message: "only a warning" },
            ],
         }),
      );
      expect(withOrphan).toContain('tests="2" failures="0" errors="1"');
      expect(withOrphan).toMatch(
         /<testcase name="test-golden-orphan"[^\n]*><error type="test-golden-orphan" message="x.csv is named by no test"\/>/,
      );
      expect(withOrphan).not.toContain("only a warning");
   });
});

describe("resultsDocument", () => {
   it("holds one record per test, and never a row value", () => {
      const s = summary(
         [
            result({
               status: "failed",
               failures: 2,
               on: "data",
               message: "2 rows differ from expect.rows",
               details: ['~ region="secret_value": revenue expected 1, got 2'],
               reproduce: 'run: orders -> { where: region = "secret_value" }',
            }),
         ],
         { on: "data" },
      );
      const doc = resultsDocument(s, "run-1");
      expect(doc.run).toMatchObject({
         id: "run-1",
         on: "data",
         seed: 7,
         passed: false,
      });
      expect(doc.results).toHaveLength(1);
      expect(doc.results[0]).toMatchObject({
         name: "orders.order_id.unique",
         status: "failed",
         code: "test-failed",
         failures: 2,
         runId: "run-1",
      });
      expect(Object.keys(doc.results[0])).not.toContain("details");
      expect(Object.keys(doc.results[0])).not.toContain("reproduce");
      expect(JSON.stringify(doc)).not.toContain("secret_value");
   });
});
