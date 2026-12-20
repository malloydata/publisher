// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * 0.29.0 renamed the annotation codes to `<route>-<problem>`. Until 0.30.0
 * (deprecation register `annotation-codes-renamed`), a load failure's
 * `loadErrors[].codes` carries each renamed code followed by the 0.28 codes
 * it replaces, so a client matching an old code still matches. The message
 * carries the new code alone.
 */
import { describe, expect, it } from "bun:test";
import { codedLine } from "../core/annotations/annotation_reader";
import { formerCodes, withFormerCodes } from "../core/annotations/former_codes";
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
   it("follow the new code in loadErrors codes, in order, each once", () => {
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
      expect(entry?.codes).toEqual(
         [
            "materialize-bad-value",
            "materialize-invalid",
            "materialize-view-invalid",
            "materialize-query-invalid",
            "secure-misplaced",
            "secure-invalid",
            "materialize-near-miss",
            "materialize-invalid",
            "materialization-near-miss",
            "persist-unknown-key",
         ].filter((c, i, all) => all.indexOf(c) === i),
      );
      // The message carries the new codes alone.
      expect(entry?.message).not.toContain("[materialize-invalid]");
      expect(entry?.message).not.toContain("[secure-invalid]");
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
      expect(withFormerCodes(["package-load-timeout"])).toEqual([
         "package-load-timeout",
      ]);
   });
});
