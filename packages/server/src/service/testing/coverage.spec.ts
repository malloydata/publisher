// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { coverageLines, coverageOf, type CoverageModel } from "./coverage";
import { readTestNote, type TestDeclaration } from "./test_note";
import type { TestPlacement } from "./test_keys";

const t = (note: string, placement: TestPlacement, subject: string) =>
   readTestNote(note, placement, subject).tests[0] as TestDeclaration;

describe("coverageOf", () => {
   it("counts a source covered by a test on it, a field, or a query over it; a query by a test on it", () => {
      const model: CoverageModel = {
         inTestFile: false,
         tests: [t("#(test) unique", "dimension", "orders.order_id")],
         querySource: () => undefined,
         exported: {
            sources: ["orders", "customers", "regions"],
            queries: ["by_region", "top_customers"],
         },
      };
      const testFile: CoverageModel = {
         inTestFile: true,
         tests: [t("#(test) expect.empty", "query", "top_customers")],
         querySource: (q) => (q === "top_customers" ? "customers" : undefined),
         // A test file's own sources are not the package's.
         exported: { sources: ["scratch"], queries: ["top_customers"] },
      };
      const c = coverageOf("e", "p", [model, testFile]);
      expect(c.sources).toEqual({
         covered: 2,
         total: 3,
         untested: ["regions"],
      });
      expect(c.queries).toEqual({
         covered: 1,
         total: 2,
         untested: ["by_region"],
      });
      expect(coverageLines([c])).toEqual([
         "  coverage  e/p: sources 2/3, named queries 1/2; no test on regions, by_region",
      ]);
   });
});
