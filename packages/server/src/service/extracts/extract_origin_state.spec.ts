// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { components } from "../../api";
import {
   type ExtractFindingCode,
   ORIGIN_STATE_CODES,
   originStateVerdict,
} from "./extract_origin_state";

type ExtractFinding = components["schemas"]["ExtractFinding"];

const finding = (code: ExtractFindingCode): ExtractFinding => ({
   code,
   severity: "error",
   location: { queryName: "q", column: "c" },
   message: `q.c: ${code}`,
   why: "why",
   fix: [],
});

describe("originStateVerdict (settled 29)", () => {
   it("names exactly the contract's six load-time origin-state codes", () => {
      expect([...ORIGIN_STATE_CODES].sort()).toEqual([
         "extract-collation-unacknowledged",
         "extract-collation-unsupported",
         "extract-numeric-unconstrained",
         "extract-origin-incompatible",
         "extract-origin-unreachable",
         "extract-type-unmapped",
      ]);
   });

   it("keeps an extract with a bound generation serving it, with a warning naming the finding", () => {
      for (const code of ORIGIN_STATE_CODES) {
         expect(originStateVerdict(finding(code), true)).toEqual({
            state: "bound",
            finding: finding(code),
            warning: `[${code}] q.c: ${code}: it keeps serving the generation it has, and its next build fails until this is fixed`,
         });
         expect(originStateVerdict(finding(code), false).state).toBe("refused");
      }
   });

   it("refuses on any other finding, whatever is bound", () => {
      expect(
         originStateVerdict(finding("extract-origin-unsupported"), true),
      ).toEqual({
         state: "refused",
         finding: finding("extract-origin-unsupported"),
      });
      // A build failure is never a load finding.
      expect(ORIGIN_STATE_CODES.has("extract-precision-lost")).toBe(false);
   });
});
