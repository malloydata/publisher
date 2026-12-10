// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A14: MOTLY value faults. An invalid date literal parses, and reading it
 * throws; `numeric` reads `100px` as 100; an unresolved `$ref` vanishes with
 * no log.
 *
 * Malloy issue: malloydata/malloy#3326.
 * When these fail (located errors for invalid dates, a strict `numeric`, a
 * reported unresolved reference), delete Publisher's rescues in `motly.ts`:
 * `tagText`'s catch, `tagNumeric`'s strictness check, and the
 * unresolved-reference handling.
 */

import { parseAnnotation } from "@malloydata/malloy-tag";
import { describe, expect, it } from "bun:test";

describe("A14: MOTLY values", () => {
   it("throws on reading an invalid date literal", () => {
      const { tag } = parseAnnotation(["# d=@2024-13-01\n"]);
      expect(() => tag.text("d")).toThrow("Invalid Date");
   });

   it("reads a number with a unit as the number", () => {
      expect(parseAnnotation(["# w=100px\n"]).tag.numeric("w")).toBe(100);
   });

   it("drops an unresolved reference silently", () => {
      const { tag, log } = parseAnnotation(["# a=$missing b=1\n"]);
      expect(tag.has("a")).toBe(false);
      expect(log).toEqual([]);
   });

   // The parse-cost finding in A14 is pinned once its private advisory is
   // published (pending_advisories.spec.ts).
});
