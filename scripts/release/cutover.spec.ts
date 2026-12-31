// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { splitUnreleased } from "./cutover.mjs";

describe("splitUnreleased", () => {
  const notes = `# Release Notes

Intro.

## [Unreleased] — a fix

Fixed.

## [Unreleased] — (BREAKING) Malloy 0.0.441: Node.js 24 is required

Upgrade Node.

## [Unreleased] — breaking: skill sets replace package agents

Migrate.

## [0.18.8] — shipped

Old.
`;

  it("takes every unreleased section and keeps the rest", () => {
    const { sections, rest } = splitUnreleased(notes);
    expect(sections.map((s) => s.title)).toEqual([
      "A fix",
      "Malloy 0.0.441: Node.js 24 is required",
      "Skill sets replace package agents",
    ]);
    expect(rest).toContain("## [0.18.8] — shipped");
    expect(rest).not.toContain("[Unreleased]");
  });

  it("keeps each section's heading, to find the PR that added it", () => {
    expect(splitUnreleased(notes).sections[0].heading).toBe(
      "## [Unreleased] — a fix",
    );
  });

  it("keeps a breaking section breaking", () => {
    expect(splitUnreleased(notes).sections.map((s) => s.level)).toEqual([
      "patch",
      "minor",
      "minor",
    ]);
  });
});
