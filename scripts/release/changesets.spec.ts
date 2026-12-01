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
    });
  });

  it("takes a final Covers line as the PR the note describes", () => {
    const parsed = parseChangeset(
      `---\n"@malloy-publisher/server": patch\n---\n\nTitle\n\nNote.\n\nCovers #1234\n`,
    );
    expect(parsed.covers).toBe(1234);
    expect(parsed.note).toBe("Note.");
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
    };
    expect(parseChangeset(formatChangeset(changeset))).toEqual(changeset);
  });
});
