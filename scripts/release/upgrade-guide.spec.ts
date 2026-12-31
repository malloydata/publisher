// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
import { afterEach, describe, expect, it } from "bun:test";
import { spawnSync } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { check as checkTree, DIR, fsTree, gitTree, guidePath, parseEntry, readMinor, render, run } from "./upgrade-guide.mjs";

const entry = (section: string, situation: string, extra = "", breaking = "yes") =>
  `---\nsection: ${section}\nbreaking: ${breaking}\nsituation: ${situation}\nbefore: old\nafter: new\naction: act\n${extra}---\n`;

const TABLE = "| S | B | A | D |\n| - | - | - | - |\n";
const GUIDE = [
  "# Upgrading",
  `## 1\n\n${TABLE}<!-- entries: authors -->`,
  `## 2\n\n${TABLE}<!-- entries: clients -->`,
  `## 3\n\n${TABLE}<!-- entries: operators -->`,
  "### Rolling back\n\n<!-- rollback -->",
  "## 4\n\n<!-- checks -->\n",
].join("\n\n");

const roots: string[] = [];
afterEach(() => {
  for (const r of roots.splice(0)) rmSync(r, { recursive: true, force: true });
});

/** A repository root whose docs/upgrading/<minor>/ holds GUIDE.md and `files`. */
function tree(files: Record<string, string>, minor = "0.30"): string {
  const root = mkdtempSync(path.join(tmpdir(), "upgrade-guide-"));
  roots.push(root);
  const dir = path.join(root, DIR, minor);
  mkdirSync(dir, { recursive: true });
  for (const [name, text] of Object.entries({ "GUIDE.md": GUIDE, ...files })) writeFileSync(path.join(dir, name), text);
  return root;
}
const check = (root: string, ...more: string[]) => run(["--check", "--root", root, ...more]);
const assemble = (root: string) => run(["0.30", "--write", "--root", root]);

describe("the assembled guide", () => {
  const files: [string, string][] = [
    ["100.md", entry("authors", "late author")],
    ["20.md", entry("operators", "an operator", "check: look | here\nrollback: stay on 0.29\n")],
    ["9-b.md", entry("authors", "second of nine", "", "no")],
    ["9-a.md", `${entry("authors", "a \\| b | c, see [x](../../x.md#y)")}\n### Renamed\n\n| Old | New |\n| --- | --- |\n| p | q |\n`],
  ];

  it("orders rows by section, then number, then file name", () => {
    const { entries, problems } = readMinor(fsTree(tree(Object.fromEntries(files))), "0.30");
    expect(problems).toEqual([]);
    expect(entries.map((e: { name: string }) => e.name)).toEqual(["9-a.md", "9-b.md", "100.md", "20.md"]);
  });

  it("puts each field in its place, escapes pipes and makes links relative to docs/", () => {
    const page = render("0.30", readMinor(fsTree(tree(Object.fromEntries(files))), "0.30"));
    expect(page).toContain(
      [
        "| - | - | - | - |",
        "| a \\| b \\| c, see [x](x.md#y) | old | new | act |",
        "| second of nine (additive) | old | new | act |",
        "| late author | old | new | act |",
        "",
        "### Renamed",
      ].join("\n"),
    );
    expect(page).toContain("### Rolling back\n\n- stay on 0.29\n");
    expect(page).toContain("## 4\n\n- look | here\n");
    expect(page).not.toContain("<!-- entries");
  });

  it("makes every form of relative link relative to docs/", () => {
    const body = "\n### More\n\n[a][d], [b](../README.md), [c](../../../CLAUDE.md)\n\n[d]: ../../deployment.md\n";
    const page = render("0.30", readMinor(fsTree(tree({ "1.md": entry("authors", "one") + body })), "0.30"));
    expect(page).toContain("[b](upgrading/README.md), [c](../CLAUDE.md)\n\n[d]: deployment.md\n");
  });

  it("is the same whatever order the files were written in, and with CRLF checkouts", () => {
    const pages = [files, [...files].reverse(), files.map(([n, t]) => [n, t.replace(/\n/g, "\r\n")])].map((f) =>
      render("0.30", readMinor(fsTree(tree(Object.fromEntries(f))), "0.30")),
    );
    expect(pages[1]).toBe(pages[0]);
    expect(pages[2]).toBe(pages[0]);
  });
});

describe("--check", () => {
  it("passes with no page yet, then fails on a page its entries have moved past", () => {
    const root = tree({ "1.md": entry("authors", "one") });
    expect(check(root).code).toBe(0);
    expect(assemble(root).code).toBe(0);
    expect(check(root).code).toBe(0);
    writeFileSync(path.join(root, DIR, "0.30", "2.md"), entry("clients", "two"));
    const stale = check(root);
    expect(stale.code).toBe(1);
    expect(stale.err).toBe(
      "docs/upgrading-to-0.30.md: differs from docs/upgrading/0.30/; run node scripts/release/upgrade-guide.mjs 0.30 --write\n",
    );
    assemble(root);
    expect(check(root).code).toBe(0);
  });

  it("fails on a page edited by hand, and accepts one checked out with CRLF", () => {
    const root = tree({ "1.md": entry("authors", "one") });
    assemble(root);
    const page = path.join(root, guidePath("0.30"));
    const text = readFileSync(page, "utf8");
    writeFileSync(page, text.replace(/\n/g, "\r\n"));
    expect(check(root).code).toBe(0);
    writeFileSync(page, text.replace("| act |", "| do nothing |"));
    expect(check(root).code).toBe(1);
  });

  it("requires the page when its release branch lands, for minors from 0.30", () => {
    const root = tree({ "1.md": entry("authors", "one") });
    for (const branch of ["ci/x", "", "release/0.29", "release/0.28.6"]) {
      expect(check(root, "--landing", branch).code).toBe(0);
    }
    expect(check(root, "--landing", "release/0.30").err).toContain("not assembled, and release/0.30 is landing");
    expect(check(root, "--landing", "release/0.31").err).toContain("docs/upgrading/0.31: not found");
    assemble(root);
    expect(check(root, "--landing", "release/0.30").code).toBe(0);
  });

  it("names what is wrong with an entry, and writes no page from it", () => {
    const good = entry("authors", "one");
    const bad: [string, string, string][] = [
      ["1.md", "one\n", "no front matter"],
      ["1.md", good.replace("action: act\n", ""), 'has no "action"'],
      ["1.md", good.replace("action: act", "action:"), '"action" is empty'],
      ["1.md", good.replace("action: act", "action: act\n  and more"), "cannot read front matter line"],
      ["1.md", good.replace("before:", "was:"), 'unknown key "was"'],
      ["1.md", good.replace("before: old", "before: old\nbefore: old"), "given twice"],
      ["1.md", good.replace("authors", "models"), 'section "models" is not one of authors, clients, operators'],
      ["1.md", good.replace("yes", "maybe"), 'breaking "maybe" is not yes or no'],
      ["1.md", `${good}\nloose text\n`, 'its own "### " heading'],
      ["fence.md", good, "name it <pr>.md"],
    ];
    for (const [name, text, says] of bad) {
      expect(() => parseEntry(name, text)).toThrow(says);
      const root = tree({ [name]: text });
      expect(check(root).code).toBe(1);
      expect(check(root).err).toContain(`${DIR}/0.30/${name}: `);
      expect(assemble(root).code).toBe(1);
      expect(existsSync(path.join(root, guidePath("0.30")))).toBe(false);
    }
  });

  // Many git starts, which a Windows runner is slow at.
  it("reads a commit's own tree as it reads the working tree", () => {
    const root = tree({ "1.md": entry("authors", "one") });
    const git = (args: string[]) => {
      const r = spawnSync("git", args, { cwd: root, encoding: "utf8" });
      if (r.status !== 0) throw new Error(r.stderr);
      return r.stdout;
    };
    const commit = () => {
      git(["add", "-A"]);
      git(["-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false", "commit", "-qm", "x"]);
      return git(["rev-parse", "HEAD"]).trim();
    };
    git(["init", "-q"]);
    const missing = commit();
    assemble(root);
    const ready = commit();
    writeFileSync(path.join(root, DIR, "0.30", "2.md"), entry("clients", "two"));
    const stale = commit();
    const problems = (sha: string) => checkTree(gitTree(sha, git), "release/0.30").problems.join("\n");
    expect(problems(missing)).toContain("not assembled, and release/0.30 is landing");
    expect(problems(ready)).toBe("");
    expect(problems(stale)).toContain("differs from docs/upgrading/0.30/");
  }, 30_000);

  it("ignores dotfiles and a byte-order mark", () => {
    const root = tree({ ".DS_Store": "x", "1.md": String.fromCharCode(0xfeff) + entry("authors", "one") });
    expect(check(root).err).toBe("");
  });

  it("refuses one bullet given twice", () => {
    const again = (n: string) => entry("clients", n, "check: look\n");
    expect(check(tree({ "1.md": again("one"), "2.md": again("two") })).err).toContain(
      "2.md: has the same check or rollback text as 1.md",
    );
  });

  it("refuses two entries for one situation, a template without a marker, and a stray directory", () => {
    expect(check(tree({ "1.md": entry("authors", "one"), "2.md": entry("clients", "one") })).err).toContain(
      "2.md: has the same situation as 1.md",
    );
    expect(check(tree({ "GUIDE.md": GUIDE.replace("<!-- checks -->", "") })).err).toContain(
      'has the line "<!-- checks -->" 0 times',
    );
    expect(check(tree({}, "next")).err).toContain("next: not a minor's directory");
  });

  it("exits 2 on a bad command line", () => {
    for (const argv of [[], ["--nope"], ["--check", "0.30"], ["--check", "--write"], ["0.30", "--landing", "x"]]) {
      expect(run(argv).code).toBe(2);
    }
  });
});

describe("the repository's entries", () => {
  it("are readable, and match any page already assembled", () => {
    const r = run(["--check"]);
    expect(r.err).toBe("");
    expect(r.code).toBe(0);
  });
});
