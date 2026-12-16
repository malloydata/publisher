// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { sortPrs } from "./canary.mjs";

describe("sortPrs", () => {
  it("queues the PRs whose own changes ship, and not the others", () => {
    const commits = [
      { subject: "fix(server): a (#1)", files: ["packages/server/src/a.ts"] },
      { subject: "docs: b (#2)", files: ["docs/b.md"] },
      { subject: "chore: no PR", files: ["packages/sdk/src/c.ts"] },
    ];
    expect(sortPrs(commits)).toEqual({ queued: [1], notShipped: [2] });
  });
});
