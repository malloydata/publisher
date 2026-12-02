// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { checkPullRequest } from "./check.mjs";

const PATCH = '---\n"@malloy-publisher/server": patch\n---\n\nTitle\n';
const MINOR =
  '---\n"@malloy-publisher/server": minor\n---\n\nTitle\n\nMigrate by doing X.\n';

const base = { baseBranch: "main" };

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

  it("lets a breaking change into main with its changeset", () => {
    const changesets = [{ path: ".changeset/a.md", text: MINOR }];
    expect(
      checkPullRequest({ ...base, title: "feat!: flip a default", changesets }),
    ).toEqual([]);
    expect(
      checkPullRequest({ ...base, title: "fix: honest", changesets }),
    ).toEqual([]);
  });

  it("requires a breaking change to carry a changeset", () => {
    expect(
      checkPullRequest({ ...base, title: "feat!: flip a default" }).join(),
    ).toContain("migration step");
  });

  it("refuses a breaking backport, by its title or its changeset", () => {
    const changesets = [{ path: ".changeset/a.md", text: MINOR }];
    const into = { baseBranch: "release/0.19.x" };
    expect(
      checkPullRequest({ ...into, title: "fix!: x", changesets }).join(),
    ).toContain("release branch");
    expect(
      checkPullRequest({ ...into, title: "fix: x", changesets }).join(),
    ).toContain("release branch");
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
});
