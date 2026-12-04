// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { gatedLine } from "./preview.mjs";

const plan = { sha: "aaaaaaa1111111111111111111111111111111111", releases: [] };

describe("the preview's gated line", () => {
  it("says so when main's head has passed the gates", () => {
    expect(gatedLine(plan, plan.sha)).toContain("Every change below");
  });

  it("names the newest gated commit when it is behind main's head", () => {
    expect(gatedLine(plan, "bbbbbbb2222")).toContain("bbbbbbb:");
  });

  it("says when nothing since the last release has passed", () => {
    expect(gatedLine(plan, null)).toContain("No commit since the last release");
  });
});
