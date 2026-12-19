// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { groupOf, levelOf, parseTitle, prNumberOf } from "./titles.mjs";

describe("parseTitle", () => {
  it("reads a squash-commit subject", () => {
    expect(parseTitle("fix(server): answer 400, not 502 (#1403)")).toEqual({
      type: "fix",
      scope: "server",
      breaking: false,
      subject: "answer 400, not 502",
      pr: 1403,
    });
  });

  it("reads a PR title, which has no number yet", () => {
    expect(parseTitle("feat: SQL Server connections")?.pr).toBeNull();
  });

  it("reads ! as breaking, with or without a scope", () => {
    expect(
      parseTitle("feat(server)!: a PATCH no longer installs in place (#2128)")
        ?.breaking,
    ).toBe(true);
    expect(parseTitle("refactor!: drop the projects key")?.breaking).toBe(true);
  });

  it("reads GitHub's Revert title as a revert: a patch, in Other changes", () => {
    const title = parseTitle(
      'Revert "feat(server)!: drop the projects key (#2128)" (#2140)',
    );
    expect(title).toMatchObject({ type: "revert", breaking: false, pr: 2140 });
    expect(title?.subject).toBe(
      'Revert "feat(server)!: drop the projects key (#2128)"',
    );
    expect(parseTitle('Revert "fix: x"')?.pr).toBeNull();
  });

  it("reads a type it does not know, into Other changes, and its !", () => {
    const title = parseTitle("skills(malloy-analysis): six answer habits");
    expect(title).toMatchObject({ type: "skills", scope: "malloy-analysis" });
    expect(groupOf(title!)).toBe("other");
    expect(parseTitle("skills!: drop a skill")?.breaking).toBe(true);
  });

  it.each([
    "Persist v2 phase 1: StoredParent (#2080)",
    "0.15.1: an incremental delta (#1899)",
    "docs, skills: two scopes as a list",
    "fix(server):missing space",
    "fix: ",
  ])("does not read %s", (title) => {
    expect(parseTitle(title)).toBeNull();
  });
});

describe("prNumberOf", () => {
  it("takes the number GitHub appends, not one quoted in the subject", () => {
    expect(prNumberOf("fix(server): three fixes (#1410, #1411) (#1981)")).toBe(
      1981,
    );
    expect(prNumberOf("fix: nothing appended")).toBeNull();
  });
});

describe("levels and groups", () => {
  it("makes only a breaking title a minor", () => {
    expect(levelOf(parseTitle("feat: new connection")!)).toBe("patch");
    expect(levelOf(parseTitle("fix!: change a default")!)).toBe("minor");
  });

  it("groups by type, breaking first", () => {
    expect(groupOf(parseTitle("feat: x")!)).toBe("features");
    expect(groupOf(parseTitle("perf: x")!)).toBe("fixes");
    expect(groupOf(parseTitle("chore(deps): x")!)).toBe("other");
    expect(groupOf(parseTitle("feat!: x")!)).toBe("breaking");
  });
});
