// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { readFileSync } from "node:fs";

// Read the repository policy as YAML so comment and formatting edits do not
// affect these checks. CodeRabbit itself applies the policy on GitHub.
const config = Bun.YAML.parse(
  readFileSync(new URL("../.coderabbit.yaml", import.meta.url), "utf8"),
) as {
  reviews: {
    auto_review: {
      enabled?: boolean;
      auto_incremental_review?: boolean;
      drafts?: boolean;
      auto_pause_after_reviewed_commits?: number;
    };
  };
  chat: { allow_non_org_members?: boolean };
};

describe("CodeRabbit review policy", () => {
  const automatic = config.reviews.auto_review;

  it("enables automatic reviews for ready pull requests", () => {
    expect(automatic.enabled).toBe(true);
  });

  it("reviews subsequent pushes", () => {
    expect(automatic.auto_incremental_review).toBe(true);
  });

  it("excludes drafts from automatic reviews", () => {
    expect(automatic.drafts).toBe(false);
  });

  it("disables the commit limit that pauses automatic reviews", () => {
    expect(automatic.auto_pause_after_reviewed_commits).toBe(0);
  });

  it("lets repository collaborators outside the organization request reviews", () => {
    expect(config.chat.allow_non_org_members).toBe(true);
  });
});
