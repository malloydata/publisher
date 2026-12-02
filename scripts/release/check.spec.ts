// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { checkPullRequest } from "./check.mjs";

const PATCH = '---\n"@malloy-publisher/server": patch\n---\n\nTitle\n';
const MINOR =
  '---\n"@malloy-publisher/server": minor\n---\n\nTitle\n\nMigrate by doing X.\n';

const base = { baseBranch: "main", headBranch: "jde/thing" };

describe("checkPullRequest", () => {
  it("passes an ordinary PR with no changeset", () => {
    expect(
      checkPullRequest({ ...base, title: "fix(server): answer 400" }),
    ).toEqual([]);
  });

  it("refuses a title that is not conventional", () => {
    expect(
      checkPullRequest({ ...base, title: "Persist v2 phase 1" }),
    ).toHaveLength(1);
  });

  it("with windows on, holds a breaking title to a window branch", () => {
    const changesets = [{ path: ".changeset/a.md", text: MINOR }];
    expect(
      checkPullRequest({
        ...base,
        windows: true,
        title: "feat!: flip a default",
        changesets,
      }),
    ).toHaveLength(1);
    expect(
      checkPullRequest({
        ...base,
        windows: true,
        baseBranch: "window/0.20",
        title: "feat!: flip a default",
        changesets,
      }),
    ).toEqual([]);
  });

  it("with windows on, holds a minor changeset to a window branch, whatever the title says", () => {
    const changesets = [{ path: ".changeset/a.md", text: MINOR }];
    expect(
      checkPullRequest({
        ...base,
        windows: true,
        title: "fix: sneaky",
        changesets,
      }),
    ).toHaveLength(1);
  });

  it("with windows on, lets a window land on main with its breaks on the due date", () => {
    const changesets = [{ path: ".changeset/a.md", text: MINOR }];
    expect(
      checkPullRequest({
        windows: true,
        baseBranch: "main",
        headBranch: "window/0.20",
        title: "feat!: the 0.20 breaking release",
        changesets,
      }),
    ).toEqual([]);
  });

  it("with windows off, the default, lets a breaking change into main with its changeset", () => {
    const changesets = [{ path: ".changeset/a.md", text: MINOR }];
    expect(
      checkPullRequest({ ...base, title: "feat!: flip a default", changesets }),
    ).toEqual([]);
    expect(
      checkPullRequest({ ...base, title: "fix: honest", changesets }),
    ).toEqual([]);
    expect(
      checkPullRequest({ ...base, title: "feat!: flip a default" }).join(),
    ).toContain("migration step");
  });

  it("with windows off, still refuses a breaking backport", () => {
    const problems = checkPullRequest({
      ...base,
      baseBranch: "release/0.19.x",
      title: "fix!: x",
      changesets: [{ path: ".changeset/a.md", text: MINOR }],
    });
    expect(problems.join()).toContain("release branch");
  });

  it("requires a breaking change to carry a changeset", () => {
    const problems = checkPullRequest({
      ...base,
      baseBranch: "window/0.20",
      title: "feat!: flip",
    });
    expect(problems.join()).toContain("migration step");
  });

  it("refuses a breaking backport", () => {
    const problems = checkPullRequest({
      ...base,
      baseBranch: "release/0.19.x",
      title: "fix!: x",
      changesets: [{ path: ".changeset/a.md", text: MINOR }],
    });
    expect(problems.join()).toContain("release branch");
  });

  it("refuses major, unknown packages and unreadable changesets", () => {
    const changesets = [
      {
        path: ".changeset/a.md",
        text: '---\n"@malloy-publisher/server": major\n---\n\nT\n',
      },
      { path: ".changeset/b.md", text: '---\n"left-pad": patch\n---\n\nT\n' },
      { path: ".changeset/c.md", text: "no front matter" },
    ];
    expect(
      checkPullRequest({ ...base, title: "fix: x", changesets }),
    ).toHaveLength(3);
  });

  it("passes a patch changeset", () => {
    const changesets = [{ path: ".changeset/a.md", text: PATCH }];
    expect(checkPullRequest({ ...base, title: "feat: x", changesets })).toEqual(
      [],
    );
  });

  describe("a window's landing", () => {
    const landing = {
      baseBranch: "main",
      headBranch: "window/0.20",
      title: "feat!: the 0.20 breaking release",
      changesets: [{ path: ".changeset/a.md", text: MINOR }],
    };
    const entry = (breaksIn: string) => ({
      id: "include-all-default",
      breaksIn,
      summary: "s",
      adopt: "a",
      tracking: "t",
    });

    it("is refused while a break promised for its line is still pending", () => {
      const problems = checkPullRequest({
        ...landing,
        registry: [entry("0.20")],
      });
      expect(problems.join()).toContain("include-all-default");
    });

    it("lands with only later lines' breaks pending", () => {
      expect(
        checkPullRequest({ ...landing, registry: [entry("0.21")] }),
      ).toEqual([]);
    });
  });
});

describe("the cutover", () => {
  const files = [
    { status: "D", path: "RELEASE_NOTES.md" },
    { status: "A", path: ".changeset/unreleased-x.md" },
  ];
  const changesets = [{ path: ".changeset/unreleased-x.md", text: MINOR }];

  it("may carry the breaking notes merged before it, into main", () => {
    expect(
      checkPullRequest({
        ...base,
        windows: true,
        title: "feat(release): x",
        files,
        changesets,
      }),
    ).toEqual([]);
  });

  it("is the only PR that may: the exception needs RELEASE_NOTES.md deleted", () => {
    expect(
      checkPullRequest({
        ...base,
        windows: true,
        title: "feat(release): x",
        files: files.slice(1),
        changesets,
      }),
    ).toHaveLength(1);
  });
});
