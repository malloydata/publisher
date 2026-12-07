// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { components } from "../../api";
import {
   type ExtractFindingCode,
   ORIGIN_STATE_CODES,
   loadOutcome,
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
   it("names exactly the contract's seven load-time origin-state codes", () => {
      expect([...ORIGIN_STATE_CODES].sort()).toEqual([
         "extract-collation-unacknowledged",
         "extract-collation-unsupported",
         "extract-numeric-unconstrained",
         "extract-origin-incompatible",
         "extract-origin-unreachable",
         "extract-type-unmapped",
         "extract-watermark-unsupported",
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

describe("loadOutcome: the extract outcome rule, decided at load", () => {
   const AUTHOR: ExtractFindingCode[] = [
      "extract-caller-dependent",
      "extract-key-not-output",
      "extract-table-unqualified",
      "extract-file-outside-package",
      "extract-connection-identity-incomplete",
      "extract-origin-unsupported",
   ];
   const ORIGIN: ExtractFindingCode[] = [
      "extract-type-unmapped",
      "extract-numeric-unconstrained",
      "extract-collation-unacknowledged",
      "extract-collation-unsupported",
      "extract-watermark-unsupported",
      "extract-origin-incompatible",
   ];

   it("fails the load for an author or configuration finding, whatever is bound", () => {
      for (const code of AUTHOR) {
         expect([code, loadOutcome(finding(code), false)]).toEqual([
            code,
            "fails_load",
         ]);
         expect([code, loadOutcome(finding(code), true)]).toEqual([
            code,
            "fails_load",
         ]);
      }
   });

   it("fails the load for an origin-state finding with no generation bound, and holds with one", () => {
      for (const code of ORIGIN) {
         expect([code, loadOutcome(finding(code), false)]).toEqual([
            code,
            "fails_load",
         ]);
         expect([code, loadOutcome(finding(code), true)]).toEqual([
            code,
            "holds",
         ]);
      }
   });

   it("never fails the load for an origin that cannot be reached: refused alone, or held", () => {
      const f = finding("extract-origin-unreachable");
      expect(loadOutcome(f, false)).toBe("refused");
      expect(loadOutcome(f, true)).toBe("holds");
   });

   it("fails the load for a code it does not know", () => {
      expect(
         loadOutcome({ code: "extract-new-thing", message: "m" }, true),
      ).toBe("fails_load");
   });
});
