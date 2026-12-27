// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { newerCommit, sortPrs } from "./canary.mjs";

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

describe("newerCommit", () => {
  const isAncestor = (older: string, newer: string) =>
    (older === "old" && newer === "new") || older === newer;

  it("takes the canary when it is newer than the release", () => {
    expect(newerCommit("new", "old", isAncestor)).toBe("new");
  });

  it("takes the release when it is newer than the canary", () => {
    expect(newerCommit("old", "new", isAncestor)).toBe("new");
  });

  it("takes the one there is", () => {
    expect(newerCommit(null, "x", isAncestor)).toBe("x");
    expect(newerCommit("x", null, isAncestor)).toBe("x");
    expect(newerCommit(null, null, isAncestor)).toBeNull();
  });
});
