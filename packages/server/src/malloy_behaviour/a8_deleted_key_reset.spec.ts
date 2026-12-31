// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A8: `-k` then `k=1` leaves `k` deleted; only `k:=1` restores it. MOTLY does
 * not specify this, and nothing warns.
 *
 * Malloy issue: none filed yet.
 * When this fails (MOTLY specifies the reset, or `parseAsTag` warns on it),
 * delete Publisher's `annotation-deleted-key-reset` warning.
 */

import { parseAnnotation } from "@malloydata/malloy-tag";
import { describe, expect, it } from "bun:test";

describe("A8: a deleted key written again", () => {
   it("stays deleted after k=, and is restored by k:=", () => {
      expect(parseAnnotation(["# -k\n", "# k=1\n"]).tag.has("k")).toBe(false);
      const restored = parseAnnotation(["# -k\n", "# k:=1\n"]).tag;
      expect(restored.has("k")).toBe(true);
      expect(restored.text("k")).toBe("1");
   });
});
