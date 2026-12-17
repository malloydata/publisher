// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { formatChangeset, parseChangeset } from "./changesets.mjs";

const TEXT = `---
"@malloy-publisher/server": patch
"@malloy-publisher/sdk": patch
---

SQL Server connections

A connection of \`type: "sqlserver"\` reaches SQL Server.

See the docs.
`;

describe("parseChangeset", () => {
  it("reads releases, title and note", () => {
    expect(parseChangeset(TEXT)).toEqual({
      releases: [
        { name: "@malloy-publisher/server", level: "patch" },
        { name: "@malloy-publisher/sdk", level: "patch" },
      ],
      title: "SQL Server connections",
      note: 'A connection of `type: "sqlserver"` reaches SQL Server.\n\nSee the docs.',
      covers: null,
      upgrade: null,
    });
  });

  it("takes a final Covers line as the PR the note describes", () => {
    const parsed = parseChangeset(
      `---\n"@malloy-publisher/server": patch\n---\n\nTitle\n\nNote.\n\nCovers #1234\n`,
    );
    expect(parsed.covers).toBe(1234);
    expect(parsed.note).toBe("Note.");
  });

  it("keeps a final Upgrading section out of the note, before a Covers line", () => {
    const parsed = parseChangeset(
      `---\n"@malloy-publisher/server": minor\n---\n\nTitle\n\nNote.\n\n## Upgrading\n\n### Check before you upgrade\n\n- Look first.\n\nCovers #12\n`,
    );
    expect(parsed.note).toBe("Note.");
    expect(parsed.covers).toBe(12);
    expect(parsed.upgrade).toEqual({
      text: "### Check before you upgrade\n\n- Look first.",
      sections: { "Check before you upgrade": "- Look first." },
    });
  });

  it("names the file when its Upgrading section is malformed", () => {
    expect(() =>
      parseChangeset(
        `---\n"@malloy-publisher/server": minor\n---\n\nTitle\n\n## Upgrading\n\n### Hosts\n\n- x\n`,
        "x.md",
      ),
    ).toThrow(/^x\.md: "## Upgrading" has the heading "### Hosts"/);
  });

  it.each([
    ["no front matter", "Title only\n"],
    ["no package", "---\n---\n\nTitle\n"],
    ["no title", '---\n"@malloy-publisher/server": patch\n---\n\n'],
    ["an unreadable line", "---\nnot yaml at all\n---\n\nTitle\n"],
  ])("refuses a changeset with %s", (_, text) => {
    expect(() => parseChangeset(text, "x.md")).toThrow(/^x\.md: /);
  });
});

describe("formatChangeset", () => {
  it("round-trips through parseChangeset", () => {
    const changeset = {
      releases: [{ name: "@malloy-publisher/skills", level: "patch" }],
      title: "fix(skills): a title (#12)",
      note: "",
      covers: 7,
      upgrade: null,
    };
    expect(parseChangeset(formatChangeset(changeset))).toEqual(changeset);
  });

  it("round-trips an Upgrading section", () => {
    const text = `---\n"@malloy-publisher/server": minor\n---\n\nTitle\n\nNote.\n\n## Upgrading\n\n### Metrics\n\n| Metric | After | What to do |\n| --- | --- | --- |\n| \`m\` | gone | drop it |\n\nCovers #3\n`;
    expect(formatChangeset(parseChangeset(text))).toBe(text);
  });
});
