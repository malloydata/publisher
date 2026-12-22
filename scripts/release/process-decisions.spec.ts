// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
import { afterEach, describe, expect, it } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import {
  DIR,
  exceptionLogged,
  exceptionPath,
  parseEntry,
  readLogs,
  render,
  run,
} from "./process-decisions.mjs";

const exception = (pr: string | number, extra = "") =>
  `---\ndate: 2026-12-21\npr: ${pr}\nexception: Maintainer approves the landing\nwhy: no other engineer${extra}\nevidence: the review on #${pr}\n---\n`;
const decision = (date: string, text: string) => `---\ndate: ${date}\n---\n\n${date}: ${text}\n`;
const accepted = (date: string, what: string) =>
  `---\ndate: ${date}\ndecision: ${what}\nwhy: it costs less\nreopen: it costs more\n---\n`;

const roots: string[] = [];
afterEach(() => {
  for (const r of roots.splice(0)) rmSync(r, { recursive: true, force: true });
});

/** A repository root holding `files` (paths under docs/process-decisions). */
function tree(files: Record<string, string>): string {
  const root = mkdtempSync(path.join(tmpdir(), "process-decisions-"));
  roots.push(root);
  mkdirSync(path.join(root, DIR), { recursive: true });
  for (const [rel, text] of Object.entries(files)) {
    const at = path.join(root, DIR, rel);
    mkdirSync(path.dirname(at), { recursive: true });
    writeFileSync(at, text);
  }
  return root;
}

describe("parseEntry", () => {
  it("reads each log's fields, and a decision's text", () => {
    expect(parseEntry("exceptions", "3002.md", exception(3002))).toMatchObject({ pr: 3002, date: "2026-12-21" });
    expect(parseEntry("exceptions", "3002.md", exception("#3002")).pr).toBe(3002);
    expect(parseEntry("decisions", "2026-12-21-a-b.md", decision("2026-12-21", "do x")).body).toBe("2026-12-21: do x");
    expect(parseEntry("accepted", "2026-12-20-x.md", accepted("2026-12-20", "a: b | c")).decision).toBe("a: b | c");
  });
  it("refuses what is not an entry, naming the file", () => {
    const bad: [string, string, string, string][] = [
      ["exceptions", "3002.md", "pr: 3002\n", "no front matter"],
      ["exceptions", "3003.md", exception(3002), "is named 3002.md"],
      ["exceptions", "x.md", exception("x"), "not a pull request number"],
      ["exceptions", "3002.md", exception(3002).replace("evidence: the review on #3002\n", ""), 'has no "evidence"'],
      ["exceptions", "3002.md", exception(3002).replace("---\n", "---\nwho: me\n"), 'unknown key "who"'],
      ["exceptions", "3002.md", exception(3002).replace("why: no other engineer", "why:"), '"why" is empty'],
      ["exceptions", "3002.md", `${exception(3002)}\nmore\n`, "front matter only"],
      ["exceptions", "3002.md", exception(3002).replace("2026-12-21", "21 Dec"), "not YYYY-MM-DD"],
      ["decisions", "2026-12-21-x.md", "---\ndate: 2026-12-21\n---\n", "no text"],
      ["decisions", "2026-12-21-x.md", "---\ndate: 2026-12-21\n---\n\ndo x\n", "must start with its date"],
      ["decisions", "2026-12-20-x.md", decision("2026-12-21", "x"), "name's date"],
      ["decisions", "2026-12-21_X.md", decision("2026-12-21", "x"), "<date>-<slug>.md"],
      ["accepted", "2026-12-20-x.md", accepted("2026-12-20", "a").replace("date: 2026-12-20\n", "date: 2026-12-20\ndate: 2026-12-20\n"), "given twice"],
      ["notes", "x.md", "", 'no log named "notes"'],
    ];
    for (const [kind, name, text, says] of bad) {
      expect(() => parseEntry(kind, name, text)).toThrow(says);
      expect(() => parseEntry(kind, name, text)).toThrow(`${kind}/${name}`);
    }
  });
});

describe("exceptionLogged", () => {
  it("holds only for the named PR's own entry", () => {
    expect(exceptionPath(3002)).toBe("docs/process-decisions/exceptions/3002.md");
    expect(exceptionLogged(exception(3002), 3002)).toBe(true);
    expect(exceptionLogged(exception(3002), "3002")).toBe(true);
    expect(exceptionLogged(exception(3002), 300)).toBe(false);
    expect(exceptionLogged(exception(30021), 3002)).toBe(false);
    expect(exceptionLogged(exception(3002).replace("evidence", "proof"), 3002)).toBe(false);
    expect(exceptionLogged(undefined, 3002)).toBe(false);
  });
});

describe("readLogs and render", () => {
  it("prints each log newest date first, then by name, with links made relative to docs/", () => {
    const root = tree({
      "decisions/2026-12-20-old.md": decision("2026-12-20", "old"),
      "decisions/2026-12-21-b.md": decision("2026-12-21", "b, see [it](../../release-process.md#x)\nand more"),
      "decisions/2026-12-21-a.md": decision("2026-12-21", "a"),
      "accepted/2026-12-20-x.md": accepted("2026-12-20", "pipes | escaped"),
      "exceptions/3002.md": exception(3002),
    });
    const { logs, problems } = readLogs(root);
    expect(problems).toEqual([]);
    expect(logs.get("decisions")!.map((e: { name: string }) => e.name)).toEqual([
      "2026-12-21-a.md",
      "2026-12-21-b.md",
      "2026-12-20-old.md",
    ]);
    const md = render(logs);
    expect(md).toContain(
      "## Decision log\n\n- 2026-12-21: a\n- 2026-12-21: b, see [it](release-process.md#x)\n  and more\n- 2026-12-20: old\n",
    );
    expect(md).toContain("| 2026-12-20 | pipes \\| escaped | it costs less | it costs more |");
    expect(md).toContain("## Declined\n\n| Date | Proposal | Why declined | Reopen if |\n| --- | --- | --- | --- |\n\n");
    expect(md).toContain("| 2026-12-21 | #3002 | Maintainer approves the landing |");
  });
  it("names every entry it cannot read, and anything else in the directory", () => {
    const root = tree({
      "exceptions/3002.md": exception(3001),
      "exceptions/notes.txt": "x",
      "misc/x.md": "x",
      "decisions/2026-12-21-a.md": decision("2026-12-21", "a"),
    });
    const { problems } = readLogs(root);
    expect(problems).toHaveLength(3);
    expect(problems.join("\n")).toContain(`${DIR}/exceptions/3002.md: an exception for #3001`);
    expect(problems.join("\n")).toContain(`${DIR}/exceptions/notes.txt: not an entry`);
    expect(problems.join("\n")).toContain(`${DIR}/misc: not a log`);
  });
  it("--check exits 1 on a problem, 0 otherwise, and 2 on a bad argument", () => {
    expect(run(["--check", "--root", tree({ "exceptions/1.md": exception(1) })]).code).toBe(0);
    const bad = run(["--check", "--root", tree({ "exceptions/1.md": exception(2) })]);
    expect(bad.code).toBe(1);
    expect(bad.err).toContain("exceptions/1.md");
    expect(run(["--nope"]).code).toBe(2);
  });
});

describe("the repository's logs", () => {
  it("are all readable", () => {
    const r = run(["--check"]);
    expect(r.err).toBe("");
    expect(r.code).toBe(0);
  });
});
