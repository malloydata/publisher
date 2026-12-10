// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A15: a Malloy filter literal (`f'US'`) is not MOTLY, so a line holding one
 * fails whole: `# givens { R=f'US' } x=1` parses to a tag without `x`, with
 * "Expected an identifier".
 *
 * Malloy issue: none filed yet.
 * When this fails (MOTLY accepts a filter literal as a scalar, or recovers
 * per property), delete Publisher's quoting rescue (`motly.ts
 * quoteFilterLiterals`, `endOfDelimited`, `unwrapFilterLiteral`) and the
 * SDK's copy in `ReportBuilder/tagParse.ts`.
 */

import { parseAnnotation } from "@malloydata/malloy-tag";
import { describe, expect, it } from "bun:test";

describe("A15: a filter literal inside MOTLY", () => {
   it("loses the whole line", () => {
      const { tag, log } = parseAnnotation(["# givens { R=f'US' } x=1\n"]);
      expect(tag.has("x")).toBe(false);
      expect(log.map((l) => l.message)).toEqual(["Expected an identifier"]);
   });
});
