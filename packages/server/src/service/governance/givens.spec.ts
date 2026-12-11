// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { BadRequestError } from "../../errors";
import { assertFilterGivensParse } from "../given";
import {
   GivenBinder,
   isGivenBindingFailure,
   isRuntimeGivenError,
   isUnboundGivenError,
} from "./givens";

/** The classifiers each site carried before they moved here, verbatim. */
const before = {
   runtime: (err: unknown): boolean => {
      const givenCode = (err as { code?: string })?.code;
      return (
         typeof givenCode === "string" && givenCode.startsWith("runtime-given-")
      );
   },
   leg: (err: unknown): boolean =>
      String((err as { code?: string })?.code ?? "").startsWith(
         "runtime-given-",
      ),
   unbound: (err: unknown): boolean =>
      (err as { code?: unknown })?.code === "compiler-given-no-value",
};

const ERRORS: [string, unknown][] = [
   ["no error", undefined],
   ["null", null],
   ["a plain Error", new Error("boom")],
   ["runtime-given-bad-value", { code: "runtime-given-bad-value" }],
   ["runtime-given-unknown", { code: "runtime-given-unknown" }],
   ["compiler-given-no-value", { code: "compiler-given-no-value" }],
   ["compiler-given-other", { code: "compiler-given-other" }],
   ["another code", { code: "compiler-filter-parse-error" }],
   ["a numeric code", { code: 400 }],
   [
      "problems carrying a compiler-given code",
      { problems: [{ code: "x" }, { code: "compiler-given-no-value" }] },
   ],
   ["problems carrying none", { problems: [{ code: "x" }] }],
];

describe("given failure classifiers", () => {
   for (const [label, err] of ERRORS) {
      it(`${label}: each classifier answers as its site did`, () => {
         expect(isRuntimeGivenError(err)).toBe(before.runtime(err));
         expect(isRuntimeGivenError(err)).toBe(before.leg(err));
         expect(isUnboundGivenError(err)).toBe(before.unbound(err));
      });
   }

   it("a binding failure is either code, on the error or in its problems", () => {
      const answers = Object.fromEntries(
         ERRORS.map(([label, err]) => [label, isGivenBindingFailure(err)]),
      );
      expect(answers).toEqual({
         "no error": false,
         null: false,
         "a plain Error": false,
         "runtime-given-bad-value": true,
         "runtime-given-unknown": true,
         "compiler-given-no-value": true,
         "compiler-given-other": true,
         "another code": false,
         "a numeric code": false,
         "problems carrying a compiler-given code": true,
         "problems carrying none": false,
      });
   });
});

describe("GivenBinder", () => {
   const declared = [
      { name: "WHEN", type: "filter<date>" },
      { name: "REGION", type: "string" },
   ];

   it("binds values that pass, unchanged", () => {
      const supplied = { WHEN: "2024", REGION: "west" };
      expect(GivenBinder.of(declared).bindGivens(supplied)).toEqual({
         ok: true,
         bound: supplied,
      });
      expect(GivenBinder.of(undefined).bindGivens(supplied).ok).toBe(true);
      expect(GivenBinder.of(declared).bindGivens(undefined)).toEqual({
         ok: true,
         bound: undefined,
      });
   });

   it("refuses a filter value that does not parse, with the error the check threw before", () => {
      const supplied = { WHEN: "not a date ((" };
      let previous: unknown;
      try {
         assertFilterGivensParse(declared, supplied);
      } catch (err) {
         previous = err;
      }
      expect(previous).toBeInstanceOf(BadRequestError);
      const binding = GivenBinder.of(declared).bindGivens(supplied);
      expect(binding.ok).toBe(false);
      if (binding.ok) return;
      expect(binding.problems.map((p) => p.message)).toEqual([
         (previous as Error).message,
      ]);
      expect(() => GivenBinder.of(declared).assertBound(supplied)).toThrow(
         (previous as Error).message,
      );
   });
});
