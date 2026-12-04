// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { canaryText, withCanary, withReleased } from "./status-comment.mjs";

describe("the release-status comment", () => {
  it("names the exact canary and how to install it", () => {
    const text = canaryText("published", {
      version: "0.18.9-canary.20261130090000.gaaaaaaa",
    });
    expect(text).toContain(
      "npm i @malloy-publisher/server@0.18.9-canary.20261130090000.gaaaaaaa",
    );
  });

  it("names a skills-only canary by its own package, with no Docker line", () => {
    const text = canaryText("published", {
      name: "@malloy-publisher/skills",
      version: "0.1.66-canary.20261130090000.gaaaaaaa",
    });
    expect(text).toContain(
      "npm i @malloy-publisher/skills@0.1.66-canary.20261130090000.gaaaaaaa",
    );
    expect(text).not.toContain("Docker");
  });

  it("tells a failed canary's reader that later canaries contain the change", () => {
    expect(canaryText("failed", { runUrl: "u" })).toContain(
      "Every canary built after this merge",
    );
  });

  it("adds the released line once, and a canary rewrite keeps it", () => {
    const released = withReleased("canary text", "v0.18.9", "https://r");
    expect(withReleased(released, "v0.18.9", "https://r")).toBe(released);
    expect(withCanary(released, "new canary text")).toBe(
      "new canary text\n\n🚀 Released in [v0.18.9](https://r).",
    );
  });
});
