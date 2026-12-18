// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
import { describe, expect, it } from "bun:test";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";

// An upgrading guide (docs/upgrading-to-<minor>.md) is assembled from many
// pull requests, and a merge that takes both sides of a conflict repeats rows
// without any conflict marker to show it. This fails when a table row or a
// list item appears twice in one guide. A table's header row is exempt, since
// a guide's tables share their headers; so is anything inside a code fence.
// A guide edit is documentation only, so the test gate skips the suites: this
// runs in build.yml's ungated "Docs checks" job instead.

const REPO_ROOT = join(import.meta.dir, "..", "..");
const DOCS_DIR = join(REPO_ROOT, "docs");

/** The guides: every docs/upgrading-to-*.md. */
function guides(): string[] {
  return readdirSync(DOCS_DIR)
    .filter((name) => /^upgrading-to-.+\.md$/.test(name))
    .map((name) => `docs/${name}`)
    .sort();
}

const SEPARATOR_ROW = /^\|[\s:|-]*\|$/;
const LIST_ITEM = /^(?:[-*+]|\d+[.)])\s+/;

/**
 * Each table row and list item that appears more than once in `text`, with
 * the 1-based lines it appears on. Rows and items are compared trimmed; a
 * numbered item is compared without its number.
 */
export function repeatedEntries(text: string): { entry: string; lines: number[] }[] {
  const lines = text.split("\n").map((line) => line.trim());
  const seen = new Map<string, number[]>();
  let fence: string | null = null;
  lines.forEach((line, i) => {
    const marker = /^(```|~~~)/.exec(line)?.[1];
    if (marker !== undefined) {
      if (fence === null) fence = marker;
      else if (marker === fence) fence = null;
      return;
    }
    if (fence !== null) return;
    let entry: string;
    if (line.startsWith("|")) {
      if (SEPARATOR_ROW.test(line)) return;
      if (SEPARATOR_ROW.test(lines[i + 1] ?? "")) return; // a header row
      entry = line;
    } else if (LIST_ITEM.test(line)) {
      entry = line.replace(/^\d+[.)]/, "1.");
    } else {
      return;
    }
    if (!seen.has(entry)) seen.set(entry, []);
    seen.get(entry)!.push(i + 1);
  });
  return [...seen]
    .filter(([, at]) => at.length > 1)
    .map(([entry, at]) => ({ entry, lines: at }));
}

describe("repeatedEntries", () => {
  it("finds a repeated table row, bullet or numbered item", () => {
    const text = [
      "| A | B |",
      "| - | - |",
      "| x | 1 |",
      "| x | 1 |",
      "",
      "- one",
      "* two",
      "- one",
      "",
      "1. step",
      "2. step",
    ].join("\n");
    expect(repeatedEntries(text).map((r) => r.lines)).toEqual([
      [3, 4],
      [6, 8],
      [10, 11],
    ]);
  });

  it("leaves repeated headers, separators, code and prose alone", () => {
    const text = [
      "| Where | Before | After |",
      "| ----- | ------ | ----- |",
      "| a     | b      | c     |",
      "",
      "| Where | Before | After |",
      "| :---- | -----: | ----- |",
      "| d     | e      | f     |",
      "",
      "```",
      "- same",
      "- same",
      "```",
      "Prose repeats.",
      "Prose repeats.",
    ].join("\n");
    expect(repeatedEntries(text)).toEqual([]);
  });
});

describe("the upgrading guides", () => {
  it("are found", () => {
    expect(guides()).toContain("docs/upgrading-to-0.27.md");
  });

  it.each(guides())("%s repeats no table row or list item", (guide) => {
    const text = readFileSync(join(REPO_ROOT, guide), "utf8");
    expect(repeatedEntries(text)).toEqual([]);
  });
});
