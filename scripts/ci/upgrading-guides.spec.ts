// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
import { describe, expect, it } from "bun:test";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";

// An upgrading guide (docs/upgrading-to-<minor>.md) up to 0.29 is edited by many
// pull requests (from 0.30, scripts/release/upgrade-guide.mjs generates it), and a merge that takes both sides of a conflict repeats rows
// without any conflict marker to show it. This fails when a table row or a
// list item appears twice in one guide. A table's header row is exempt, since
// a guide's tables share their headers; so is anything inside a code fence.
// It also fails two rows with one first cell (one situation, two rows), a blank
// line that splits a table, and a separator row that is not directly under its
// table's header: the shapes a hand-resolved conflict leaves.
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
const PLACEHOLDER_CELL = /^(?:|n\/a|-|—|–)$/i;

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

/** The lines of `text`, trimmed, with each line inside a code fence blanked. */
function proseLines(text: string): string[] {
  let fence: string | null = null;
  return text.split("\n").map((raw) => {
    const line = raw.trim();
    const marker = /^(```|~~~)/.exec(line)?.[1];
    if (marker !== undefined) {
      if (fence === null) fence = marker;
      else if (marker === fence) fence = null;
      return "";
    }
    return fence === null ? line : "";
  });
}

const isRow = (line: string | undefined) => (line ?? "").startsWith("|");
const isSeparator = (line: string | undefined) => SEPARATOR_ROW.test(line ?? "");

/** A row's first cell, trimmed. */
function firstCell(row: string): string {
  return row.replace(/^\|/, "").split(/(?<!\\)\|/)[0].trim();
}

/**
 * Each body row whose first cell another body row in `text` repeats, with the
 * 1-based lines it appears on: two rows for one situation, one of them a
 * merge's leftover or an edit's twin. A header row is exempt, and so is a
 * placeholder first cell (empty, `n/a`, a dash), which a table of new items
 * repeats on purpose.
 */
export function repeatedFirstCells(
  text: string,
): { cell: string; lines: number[] }[] {
  const lines = proseLines(text);
  const seen = new Map<string, number[]>();
  lines.forEach((line, i) => {
    if (!isRow(line) || isSeparator(line) || isSeparator(lines[i + 1])) return;
    const cell = firstCell(line);
    if (PLACEHOLDER_CELL.test(cell)) return;
    if (!seen.has(cell)) seen.set(cell, []);
    seen.get(cell)!.push(i + 1);
  });
  return [...seen]
    .filter(([, at]) => at.length > 1)
    .map(([cell, at]) => ({ cell, lines: at }));
}

/**
 * The 1-based lines of each blank line that splits a table: a row above it
 * and, after it, a row that starts no table of its own (no separator under
 * it). Markdown ends the table at the blank line, so the rows after it
 * render as a paragraph of pipes.
 */
export function blankLinesInTables(text: string): number[] {
  const lines = proseLines(text);
  const found: number[] = [];
  lines.forEach((line, i) => {
    if (line !== "" || !isRow(lines[i - 1])) return;
    let next = i + 1;
    while (next < lines.length && lines[next] === "") next++;
    if (isRow(lines[next]) && !isSeparator(lines[next + 1])) found.push(i + 1);
  });
  return found;
}

/**
 * The 1-based lines of each separator row not directly under a table's
 * header: a table starts with one header row and its separator, so a
 * separator under no row, or under a second row, breaks it.
 */
export function misplacedSeparators(text: string): number[] {
  const lines = proseLines(text);
  const found: number[] = [];
  lines.forEach((line, i) => {
    if (!isRow(line) || !isSeparator(line)) return;
    const header = lines[i - 1];
    if (!isRow(header) || isSeparator(header) || isRow(lines[i - 2])) {
      found.push(i + 1);
    }
  });
  return found;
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

describe("repeatedFirstCells", () => {
  it("finds two body rows for one first cell, across the guide's tables", () => {
    const text = [
      "| Field | Change |",
      "| ----- | ------ |",
      "| `a`   | one    |",
      "| `b`   | two    |",
      "",
      "| Field | Change |",
      "| ----- | ------ |",
      "| `a`   | three  |",
    ].join("\n");
    expect(repeatedFirstCells(text)).toEqual([{ cell: "`a`", lines: [3, 8] }]);
  });

  it("leaves headers, placeholder cells and code alone", () => {
    const text = [
      "| 0.1 | 0.2 |",
      "| --- | --- |",
      "| n/a | New: x |",
      "| n/a | New: y |",
      "| —   | z |",
      "| —   | w |",
      "",
      "| 0.1 | 0.2 |",
      "| --- | --- |",
      "```",
      "| `a` | 1 |",
      "| `a` | 2 |",
      "```",
    ].join("\n");
    expect(repeatedFirstCells(text)).toEqual([]);
  });
});

describe("blankLinesInTables", () => {
  it("finds a blank line between a table's rows", () => {
    const text = ["| A | B |", "| - | - |", "| x | 1 |", "", "| y | 2 |"].join(
      "\n",
    );
    expect(blankLinesInTables(text)).toEqual([4]);
  });

  it("leaves a blank line before a new table, or before prose, alone", () => {
    const text = [
      "| A | B |",
      "| - | - |",
      "| x | 1 |",
      "",
      "| C | D |",
      "| - | - |",
      "| y | 2 |",
      "",
      "Prose.",
    ].join("\n");
    expect(blankLinesInTables(text)).toEqual([]);
  });
});

describe("misplacedSeparators", () => {
  it("finds a separator under a second row, under no row, or under another separator", () => {
    const text = [
      "| A | B |",
      "| x | 1 |",
      "| - | - |",
      "",
      "| - | - |",
      "",
      "| C | D |",
      "| - | - |",
      "| - | - |",
    ].join("\n");
    expect(misplacedSeparators(text)).toEqual([3, 5, 9]);
  });

  it("leaves a separator directly under its header alone", () => {
    const text = ["| A | B |", "| :- | -: |", "| x | 1 |"].join("\n");
    expect(misplacedSeparators(text)).toEqual([]);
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

  it.each(guides())("%s gives each situation one row", (guide) => {
    const text = readFileSync(join(REPO_ROOT, guide), "utf8");
    expect(repeatedFirstCells(text)).toEqual([]);
  });

  it.each(guides())("%s has no blank line inside a table", (guide) => {
    const text = readFileSync(join(REPO_ROOT, guide), "utf8");
    expect(blankLinesInTables(text)).toEqual([]);
  });

  it.each(guides())("%s puts each separator row directly under its header", (guide) => {
    const text = readFileSync(join(REPO_ROOT, guide), "utf8");
    expect(misplacedSeparators(text)).toEqual([]);
  });
});
