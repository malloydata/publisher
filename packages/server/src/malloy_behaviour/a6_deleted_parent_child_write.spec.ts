// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A6: a deleted key with a later write under it. After `# -drill` then
 * `# drill.to=x`, `has("drill")` is false and `tag("drill")` undefined, while
 * `has("drill", "to")` is true and reads `"x"`: `Tag.find` checks deletion
 * only on the final node, so it walks through a deleted parent.
 *
 * Malloy issue: none filed yet.
 * When this fails (MOTLY decides whether a child write revives its parent and
 * `find` agrees), delete the internals of `annotation_reader.ts routeGroup`
 * (`writesPath`, `nodeAt`) and its SDK port; `routeGroup` becomes `tag.tag`.
 */

import { parseAnnotation } from "@malloydata/malloy-tag";
import { describe, expect, it } from "bun:test";

describe("A6: a write under a deleted key", () => {
   it("is reachable by path while its parent reads as absent", () => {
      const { tag } = parseAnnotation(["# -drill\n", "# drill.to=x\n"]);
      expect(tag.has("drill")).toBe(false);
      expect(tag.tag("drill")).toBeUndefined();
      expect(tag.has("drill", "to")).toBe(true);
      expect(tag.text("drill", "to")).toBe("x");
   });
});
