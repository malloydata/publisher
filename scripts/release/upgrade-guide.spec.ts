// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
  parseUpgrade,
  renderUpgradeGuide,
  versionLabels,
} from "./upgrade-guide.mjs";

const HEAD =
  "| Situation | Before | After | What to do |\n| --- | --- | --- | --- |";

describe("parseUpgrade", () => {
  it("reads table rows and prose by audience", () => {
    const text = [
      "### Operators",
      "",
      HEAD,
      "| `--x` | read | refused | drop it |",
      "| a `a \\| b` cell | 1 | 2 | 3 |",
      "",
      "### Check before you upgrade",
      "",
      "- **One.** Look.",
      "",
      "  Still one.",
      "- Two.",
    ].join("\n");
    expect(parseUpgrade(text)).toEqual({
      Operators: [
        "| `--x` | read | refused | drop it |",
        "| a `a \\| b` cell | 1 | 2 | 3 |",
      ],
      "Check before you upgrade": "- **One.** Look.\n\n  Still one.\n- Two.",
    });
  });

  it("accepts a header and separator prettier widened", () => {
    const text = `### Metrics\n\n| Metric   | After | What to do |\n| -------- | :---: | ---------- |\n| \`m\` | gone | drop |\n`;
    expect(parseUpgrade(text)).toEqual({ Metrics: ["| `m` | gone | drop |"] });
  });

  it.each([
    [
      "an unknown audience",
      "### Hosts\n\n- x",
      /"### Hosts"; use one of "### Package authors"/,
    ],
    [
      "a version in the header",
      `### Operators\n\n| Situation | 0.26.x | 0.27.0 | What to do |\n| --- | --- | --- | --- |\n| a | b | c | d |`,
      /expected `\| Situation \| Before \| After \| What to do \|`/,
    ],
    [
      "a row with too few cells",
      `### Operators\n\n${HEAD}\n| a | b | c |`,
      /has 3 cells; expected 4/,
    ],
    [
      "prose under a table audience",
      `### Operators\n\n${HEAD}\n| a | b | c | d |\nSome prose.`,
      /not a table row: "Some prose\."/,
    ],
    ["no table", "### Operators\n\nprose", /holds no table/],
    ["an empty prose section", "### Check before you upgrade\n\n", /is empty/],
    [
      "an audience twice",
      `### Operators\n\n${HEAD}\n| a | b | c | d |\n\n### Operators\n\n${HEAD}\n| a | b | c | d |`,
      /appears twice/,
    ],
    [
      "text before the first audience",
      "Intro.\n\n### Check before you upgrade\n\n- x",
      /before its first "### <audience>" heading: "Intro\."/,
    ],
    [
      "a later section",
      "### Check before you upgrade\n\n- x\n\n## More",
      /"## More" follows "## Upgrading"/,
    ],
    ["nothing", "", /has no "### <audience>" section/],
  ])("refuses %s, naming the file", (_, text, message) => {
    expect(() => parseUpgrade(text, "x.md")).toThrow(/^x\.md: /);
    expect(() => parseUpgrade(text, "x.md")).toThrow(message);
  });
});

describe("versionLabels", () => {
  it("names the line before a minor, and the exact version before a patch", () => {
    expect(versionLabels("0.26.3", "0.27.0")).toEqual({
      before: "0.26.x",
      after: "0.27.0",
    });
    expect(versionLabels("0.27.0", "0.27.1")).toEqual({
      before: "0.27.0",
      after: "0.27.1",
    });
  });
});

describe("renderUpgradeGuide", () => {
  const changeset = (sections: Record<string, unknown> | null) => ({
    upgrade: sections ? { text: "", sections } : null,
  });

  it("is empty when no changeset has an Upgrading section", () => {
    expect(
      renderUpgradeGuide({
        version: "0.27.0",
        previous: "0.26.3",
        changesets: [changeset(null)],
      }),
    ).toBe("");
  });

  it("merges each audience's rows under one table, in audience order, in changeset order", () => {
    const guide = renderUpgradeGuide({
      version: "0.27.0",
      previous: "0.26.3",
      changesets: [
        changeset({
          "Check before you upgrade": "- First check.",
          Operators: ["| o1 | a | b | c |"],
        }),
        changeset(null),
        changeset({
          "Package authors": ["| p1 | a | b | c |"],
          Operators: ["| o2 | a | b | c |"],
          Metrics: ["| `m` | gone | drop |"],
          "Check before you upgrade": "- Second check.",
        }),
      ],
    });
    expect(guide).toBe(
      [
        "### Upgrading to 0.27.0",
        "",
        "What changes from 0.26.x, by who has to act. Each change's own note, below, has the detail.",
        "",
        "#### Package authors",
        "",
        "| Situation | 0.26.x | 0.27.0 | What to do |",
        "| --- | --- | --- | --- |",
        "| p1 | a | b | c |",
        "",
        "#### Operators",
        "",
        "| Situation | 0.26.x | 0.27.0 | What to do |",
        "| --- | --- | --- | --- |",
        "| o1 | a | b | c |",
        "| o2 | a | b | c |",
        "",
        "#### Metrics",
        "",
        "| Metric | 0.27.0 | What to do |",
        "| --- | --- | --- |",
        "| `m` | gone | drop |",
        "",
        "#### Check before you upgrade",
        "",
        "- First check.",
        "",
        "- Second check.",
        "",
      ].join("\n"),
    );
  });
});
