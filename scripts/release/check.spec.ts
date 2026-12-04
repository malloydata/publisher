// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { checkPullRequest, titleWarning } from "./check.mjs";

const PATCH = '---\n"@malloy-publisher/server": patch\n---\n\nTitle\n';
const MINOR =
  '---\n"@malloy-publisher/server": minor\n---\n\nTitle\n\nMigrate by doing X.\n';

describe("checkPullRequest", () => {
  it("passes an ordinary PR with no changeset", () => {
    expect(checkPullRequest({ title: "fix(server): answer 400" })).toEqual([]);
  });

  it("passes a title that is not conventional, with a warning", () => {
    expect(checkPullRequest({ title: "Persist v2 phase 1" })).toEqual([]);
    expect(titleWarning("Persist v2 phase 1")).toContain("Other changes");
    expect(titleWarning("skills(analysis): a habit")).toBeNull();
  });

  it("still refuses a minor changeset on a title it cannot read", () => {
    const changesets = [{ path: ".changeset/a.md", text: MINOR }];
    expect(
      checkPullRequest({ title: "Persist v2 phase 1", changesets }),
    ).toHaveLength(1);
  });

  it("lets a breaking change into main with its changeset", () => {
    const changesets = [{ path: ".changeset/a.md", text: MINOR }];
    expect(
      checkPullRequest({ title: "feat!: flip a default", changesets }),
    ).toEqual([]);
  });

  it("refuses a minor changeset on a title that is not breaking", () => {
    const changesets = [{ path: ".changeset/a.md", text: MINOR }];
    expect(
      checkPullRequest({ title: "feat: add a flag", changesets }).join(),
    ).toContain('a feature or a fix is "patch"');
  });

  it("requires a breaking change to carry a changeset", () => {
    expect(
      checkPullRequest({ title: "feat!: flip a default" }).join(),
    ).toContain("migration step");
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
    expect(checkPullRequest({ title: "fix: x", changesets })).toHaveLength(3);
  });

  it("passes a patch changeset", () => {
    const changesets = [{ path: ".changeset/a.md", text: PATCH }];
    expect(checkPullRequest({ title: "feat: x", changesets })).toEqual([]);
  });
});
