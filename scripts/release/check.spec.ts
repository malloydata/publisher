// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { checkPullRequest, titleWarning, upgradeWarning } from "./check.mjs";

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

describe("upgrade guides", () => {
  const title = "feat(server)!: rename a route";
  const changesets = [{ path: ".changeset/a.md", text: MINOR }];

  it("refuses an added or edited guide the release builds, saying where the text goes", () => {
    for (const status of ["A", "M"]) {
      const problems = checkPullRequest({
        title,
        changesets,
        files: [{ status, path: "docs/upgrading-to-0.27.md" }],
      });
      expect(problems).toHaveLength(1);
      expect(problems[0]).toContain(
        "docs/upgrading-to-0.27.md is not edited by hand",
      );
      expect(problems[0]).toContain('under a final "## Upgrading" section');
    }
  });

  it("passes a deleted guide, a frozen one, and other docs", () => {
    expect(
      checkPullRequest({
        title,
        changesets,
        files: [
          { status: "D", path: "docs/upgrading-to-0.27.md" },
          { status: "M", path: "docs/upgrading-to-0.26.md" },
          { status: "M", path: "docs/configuration.md" },
        ],
      }),
    ).toEqual([]);
  });

  it("refuses a changeset whose Upgrading section is malformed", () => {
    const text = `${MINOR}\n## Upgrading\n\n### Hosts\n\n- x\n`;
    expect(
      checkPullRequest({
        title,
        changesets: [{ path: ".changeset/a.md", text }],
      })[0],
    ).toContain('.changeset/a.md: "## Upgrading" has the heading "### Hosts"');
  });

  it("warns a breaking change that adds no guide row, and nothing else", () => {
    expect(upgradeWarning({ title, changesets })).toContain(
      "adds no row to the upgrade guide",
    );
    const withGuide = [
      {
        path: ".changeset/a.md",
        text: `${MINOR}\n## Upgrading\n\n### Check before you upgrade\n\n- x\n`,
      },
    ];
    expect(upgradeWarning({ title, changesets: withGuide })).toBeNull();
    expect(
      upgradeWarning({ title: "fix(server): a fix", changesets }),
    ).toBeNull();
  });
});

describe("an edit to an earlier PR's changeset", () => {
  const edited = MINOR.replace("Migrate by doing X.", "Migrate by doing Y.");

  it("may keep a breaking changeset breaking without a ! title", () => {
    expect(
      checkPullRequest({
        title: "docs: reword a note",
        changesets: [
          { path: ".changeset/a.md", text: edited, baseText: MINOR },
        ],
      }),
    ).toEqual([]);
  });

  it("may not make a patch changeset breaking without a ! title", () => {
    expect(
      checkPullRequest({
        title: "docs: reword a note",
        changesets: [
          { path: ".changeset/a.md", text: edited, baseText: PATCH },
        ],
      }),
    ).toEqual([
      '.changeset/a.md is "minor", which here means breaking: a feature or a fix is "patch". If the change is breaking, add ! to the title.',
    ]);
  });
});
