// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { annotationNearMisses } from "./annotation_near_miss";
import { ANNOTATION_OLD_KEY_FORM_CODE } from "./old_key_forms";

/**
 * Query metadata holds strings on every layer: a `## query_metadata` or
 * `#@ query_metadata` value written as a number or a boolean fails the load,
 * with its quoted rewrite, as one on `#(materialize)` or `#(extract)` does.
 */
describe("a model's or a source's query_metadata written as a number or a boolean", () => {
   const findings = (text: string, placement: "model" | "source") =>
      annotationNearMisses([{ text, placement, subject: "s" }])
         .filter((f) => f.code === ANNOTATION_OLD_KEY_FORM_CODE)
         .map((f) => [f.outcome, f.message, f.rewrite]);

   it("fails the load with the quoted rewrite", () => {
      expect(findings("## query_metadata.cost_center=42", "model")).toEqual([
         [
            "malformed",
            "`query_metadata.cost_center=42` is an old key form, which no longer loads",
            'write `query_metadata.cost_center="42"`',
         ],
      ]);
      expect(findings("#@ query_metadata.billable=@true", "source")).toEqual([
         [
            "malformed",
            "`query_metadata.billable=@true` is an old key form, which no longer loads",
            'write `query_metadata.billable="true"`',
         ],
      ]);
   });

   it("loads a quoted value or a bare word", () => {
      expect(
         findings(
            '## query_metadata.cost_center="42" query_metadata.tier=gold',
            "model",
         ),
      ).toEqual([]);
      expect(findings('#@ query_metadata.team="growth"', "source")).toEqual([]);
   });
});
