// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * 0.29.0 renamed the annotation codes to `<route>-<problem>`. Through 0.29.x
 * (deprecation register `annotation-codes-renamed`), a load failure's
 * `loadErrors[].codes` carries each renamed finding's 0.28 code first, the new
 * code after it, then any other 0.28 code it replaces, and its message's
 * `[code]` is the 0.28 code; 0.30.0 swaps them. An unrenamed code is unchanged.
 */
import { describe, expect, it } from "bun:test";
import { codedLine } from "../core/annotations/annotation_reader";
import { formerCodes, wireCodes } from "../core/annotations/former_codes";
import { packageLoadProblems } from "./environment_store";

function entryFor(message: string) {
   const env = {
      getFailedPackages: () => new Map([["pkg", message]]),
      getFailedExtractFindings: () => new Map(),
      getStaleCompileErrors: () => new Map(),
      getExhaustedTransientFailures: () => [],
   } as unknown as Parameters<typeof packageLoadProblems>[1];
   const [entry] = packageLoadProblems("env", env);
   return entry;
}

describe("a renamed annotation code's former codes", () => {
   it("lead the new code in loadErrors codes, in order, each once", () => {
      const message = [
         codedLine("model.malloy line 3: a bad name=", "materialize-bad-value"),
         codedLine(
            "model.malloy line 5: a stray #(secure)",
            "secure-misplaced",
         ),
         codedLine(
            "model.malloy line 7: `#(materialise)`",
            "materialize-near-miss",
         ),
         codedLine("model.malloy line 9: a key", "persist-unknown-key"),
      ].join("\n");
      const entry = entryFor(message);
      expect(entry?.codes).toEqual([
         "materialize-invalid",
         "materialize-bad-value",
         "materialize-view-invalid",
         "materialize-query-invalid",
         "secure-invalid",
         "secure-misplaced",
         "materialization-near-miss",
         "materialize-near-miss",
         "persist-unknown-key",
      ]);
      // The message's [code]s are the 0.28 codes; an unrenamed one is kept.
      expect(entry?.message).toContain("bad name=. [materialize-invalid]");
      expect(entry?.message).toContain("#(secure). [secure-invalid]");
      expect(entry?.message).toContain("[materialization-near-miss]");
      expect(entry?.message).toContain("[persist-unknown-key]");
      expect(entry?.message).not.toContain("[materialize-bad-value]");
   });

   it("maps each split and collapsed family to its 0.28 codes", () => {
      expect(formerCodes("rollup-misplaced")).toContain("rollup-not-a-measure");
      expect(formerCodes("rollup-bad-value")).toEqual(
         expect.arrayContaining(["rollup-invalid", "rollup-unknown-grain"]),
      );
      expect(formerCodes("rollup-retired-key")).toContain("storage-retired");
      expect(formerCodes("annotation-retired-key")).toEqual([
         "freshness-key-unknown",
      ]);
      expect(formerCodes("annotation-unparseable")).toEqual([
         "annotation-malformed-route",
      ]);
      expect(formerCodes("filter-deprecated")).toEqual(["deprecated-filter"]);
      expect(formerCodes("classification-near-miss")).toEqual(
         expect.arrayContaining([
            "classification-invalid",
            "annotation-near-miss",
         ]),
      );
      expect(formerCodes("authorize-near-miss")).toContain(
         "annotation-gate-near-miss",
      );
      expect(formerCodes("persist-unknown-key")).toEqual([]);
   });

   it("leaves a code that was not renamed alone", () => {
      expect(wireCodes("package-load-timeout")).toEqual([
         "package-load-timeout",
      ]);
   });
});
