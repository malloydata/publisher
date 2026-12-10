// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A15: a Malloy filter literal (`f'US'`) is not MOTLY, so a line holding one
 * fails whole: `# givens { R=f'US' } x=1` parses to a tag without `x`, with
 * "Expected an identifier".
 *
 * Malloy issue: none filed yet.
 * Delete Publisher's quoting rescue (`motly.ts quoteFilterLiterals`,
 * `endOfDelimited`) and the SDK's copy in `ReportBuilder/tagParse.ts` only
 * when the filter value itself survives the parse: the first test below
 * fails because `givens.R` reads back with its filter text. Recovery of the
 * sibling `x` alone (the second test) is not enough, since the rescue exists
 * to keep `R`. `unwrapFilterLiteral` stays either way: `motly.ts` and
 * `report_manifest.ts` use it to turn a filter value into a query-input body.
 */

import { parseAnnotation } from "@malloydata/malloy-tag";
import { describe, expect, it } from "bun:test";

describe("A15: a filter literal inside MOTLY", () => {
   it("loses the filter value", () => {
      const { tag, log } = parseAnnotation(["# givens { R=f'US' } x=1\n"]);
      expect(tag.has("givens", "R")).toBe(false);
      expect(tag.text("givens", "R")).toBeUndefined();
      expect(log.map((l) => l.message)).toEqual(["Expected an identifier"]);
   });

   it("loses the rest of the line with it", () => {
      const { tag } = parseAnnotation(["# givens { R=f'US' } x=1\n"]);
      expect(tag.has("x")).toBe(false);
   });
});
