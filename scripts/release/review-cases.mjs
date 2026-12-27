// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Review cases: lists them, and scores a reviewer's replay of them.
//
//   node scripts/release/review-cases.mjs list [--cases <dir>]
//   node scripts/release/review-cases.mjs replay <id> <dir> [--cases <dir>]
//   node scripts/release/review-cases.mjs check <reviewer-output-dir> [--cases <dir>]
//
// A case is `.claude/review-cases/<id>.md` (README.md there gives the shape).
// `list` validates every case, checks that its base_sha is an ancestor of its
// head_sha (fetching a SHA this clone lacks from origin), and prints one line
// each; a malformed case exits 1. `check` reads the reviewer's report for each
// case from `<reviewer-output-dir>/<id>.md` (or `.txt`) and scores it:
//
//   found   one finding in the report (a paragraph, list item or heading block)
//           cites the expected finding's path with a line within LINE_SLACK of
//           its anchor, and holds every key term of the case;
//   missed  anything else, a missing report included.
//
// `replay` prints the commands that set up one case's replay: a fresh
// repository that fetches only base_sha and head_sha by SHA (no branch, so
// no `origin/main:.claude/review-cases/…` to read), checked out at head_sha
// with `.claude/review-cases/` removed, and the diff the reviewer reviews.
// A worktree of an existing clone would not do: it shares the clone's refs.
//
// The score is mechanical on purpose: nothing the reviewer writes about its
// own result counts, and the reviewer replaying a case is given only the PR
// number and the diff, never the case file, so it cannot aim at the terms.
// Replaying is an agent's job (the pr-review skill on base_sha..head_sha);
// this script only scores what it wrote. Exit codes: 0 scored (whatever the
// score), 1 a malformed case, 2 bad arguments or a missing output directory.

import { spawnSync } from "node:child_process";
import { existsSync, readdirSync, readFileSync, statSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

export const CASES_DIR = fileURLToPath(
  new URL("../../.claude/review-cases", import.meta.url),
);

export const MISS_CLASSES = [
  "no-test",
  "test-could-not-fail",
  "review-never-flagged",
  "review-flagged-dismissed",
  "review-finding-wrong",
];
export const FOUND_BY = [
  "revert",
  "escaped-defect",
  "human-review",
  "independent-review",
  "delta-review",
];
export const FIELDS = [
  "id",
  "repo",
  "introducing_pr",
  "base_sha",
  "head_sha",
  "miss_class",
  "found_by",
  "date",
];
export const SECTIONS = ["Defect", "Expected finding", "Control added"];

/** How far a reviewer's line may be from the anchor and still count. */
export const LINE_SLACK = 15;

/** `text` with CRLF (and lone CR) line endings made LF. */
const lf = (text) => text.replace(/\r\n?/g, "\n");

/** Parses one case's text: `{ fields, sections, anchor, terms }`. `terms` is
 * the Expected finding's `Key terms:` line, each term a list of alternatives
 * (`a|b`), lower-cased. A Windows checkout's core.autocrlf gives the file
 * CRLF line endings, so they are read as LF first. */
export function parseCase(raw) {
  const text = lf(raw);
  const m = /^---\n([\s\S]*?)\n---\n/.exec(text);
  const fields = {};
  if (m)
    for (const line of m[1].split("\n")) {
      const kv = /^([a-z_]+):\s*(.*)$/.exec(line.trim());
      if (kv) fields[kv[1]] = kv[2].replace(/^["']|["']$/g, "");
    }
  const body = m ? text.slice(m[0].length) : text;
  const sections = {};
  for (const part of body.split(/^## /m).slice(1)) {
    const nl = part.indexOf("\n");
    const title = (nl < 0 ? part : part.slice(0, nl)).trim();
    sections[title] = nl < 0 ? "" : part.slice(nl + 1).trim();
  }
  const a = /`([^`\s:]+):(\d+)`/.exec(sections["Expected finding"] ?? "");
  const anchor = a ? { path: a[1], line: Number(a[2]) } : null;
  const k = /^Key terms:\s*(.+)$/m.exec(sections["Expected finding"] ?? "");
  const terms = k
    ? k[1]
        .split(",")
        .map((t) =>
          t
            .split("|")
            .map((alt) => alt.trim().toLowerCase())
            .filter(Boolean),
        )
        .filter((t) => t.length)
    : [];
  return { fields, sections, anchor, terms };
}

/** The problems with one parsed case, given its file name; empty when valid. */
export function validateCase(c, file) {
  const errs = [];
  for (const f of FIELDS) if (!c.fields[f]) errs.push(`missing ${f}`);
  const { id, base_sha, head_sha, miss_class, found_by, date } = c.fields;
  if (id && file && file !== `${id}.md`)
    errs.push(`id ${id} does not match file ${file}`);
  for (const [k, v] of [
    ["base_sha", base_sha],
    ["head_sha", head_sha],
  ])
    if (v && !/^[0-9a-f]{40}$/.test(v)) errs.push(`${k} is not a full SHA`);
  if (miss_class && !MISS_CLASSES.includes(miss_class))
    errs.push(
      `miss_class ${miss_class} is not one of ${MISS_CLASSES.join(", ")}`,
    );
  if (found_by && !FOUND_BY.includes(found_by))
    errs.push(`found_by ${found_by} is not one of ${FOUND_BY.join(", ")}`);
  if (date && !/^\d{4}-\d{2}-\d{2}$/.test(date))
    errs.push(`date ${date} is not YYYY-MM-DD`);
  if (c.fields.introducing_pr && !/^\d+$/.test(c.fields.introducing_pr))
    errs.push("introducing_pr is not a PR number");
  for (const s of SECTIONS)
    if (!c.sections[s]) errs.push(`missing section ## ${s}`);
  if (c.sections["Expected finding"] && !c.anchor)
    errs.push("Expected finding has no `path:line` anchor");
  if (c.sections["Expected finding"] && !c.terms.length)
    errs.push("Expected finding has no `Key terms:` line");
  return errs;
}

/** Every case in `dir`: `{ file, case, errors }`, sorted by file. */
export function loadCases(dir = CASES_DIR) {
  return readdirSync(dir)
    .filter((f) => f.endsWith(".md") && f !== "README.md")
    .sort()
    .map((file) => {
      const c = parseCase(readFileSync(join(dir, file), "utf8"));
      return { file, case: c, errors: validateCase(c, file) };
    });
}

/**
 * A report split into findings: top-level paragraphs, list items and heading
 * blocks. An indented line (a nested sub-bullet, a continuation) belongs to
 * the finding above it, even after a blank line.
 */
export function findings(report) {
  return report
    .split(/\n\s*\n(?=\S)|\n(?=(?:[-*+]|\d+\.|#{1,6})\s)/)
    .map((f) => f.trim())
    .filter(Boolean);
}

/**
 * Scores one reviewer report: "found" when one finding cites `anchor.path`
 * within LINE_SLACK lines of `anchor.line` and holds every term of `terms`
 * (any one alternative of each), else "missed".
 */
export function score(report, anchor, terms = []) {
  if (report == null || !anchor) return "missed";
  const esc = anchor.path.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  const cite = new RegExp(`${esc}(?::|#L| line |, line )(\\d+)`, "g");
  for (const f of findings(report)) {
    const near = [...f.matchAll(cite)].some(
      (m) => Math.abs(Number(m[1]) - anchor.line) <= LINE_SLACK,
    );
    const lower = f.toLowerCase();
    if (near && terms.every((alts) => alts.some((a) => lower.includes(a))))
      return "found";
  }
  return "missed";
}

/** The reviewer's report for case `id` in `dir`, or null. */
export function readReport(dir, id) {
  for (const ext of [".md", ".txt"]) {
    const p = join(dir, `${id}${ext}`);
    if (existsSync(p)) return lf(readFileSync(p, "utf8"));
  }
  return null;
}

/** Runs git in the repository root: `{ status, stdout }`. */
export function defaultGit(args) {
  const r = spawnSync("git", args, {
    cwd: fileURLToPath(new URL("../..", import.meta.url)),
    encoding: "utf8",
  });
  return { status: r.status, stdout: r.stdout ?? "" };
}

/**
 * The ancestry problem with a case, or null: its base_sha must be an ancestor
 * of its head_sha, or the reviewable diff is not base..head. A SHA this clone
 * lacks is fetched from origin once.
 */
export function ancestryError(c, git = defaultGit) {
  const { base_sha: base, head_sha: head } = c.fields;
  for (const sha of [base, head]) {
    if (git(["cat-file", "-e", `${sha}^{commit}`]).status === 0) continue;
    git(["fetch", "-q", "--no-tags", "origin", sha]);
    if (git(["cat-file", "-e", `${sha}^{commit}`]).status !== 0)
      return `${sha} is not in this clone or on origin`;
  }
  if (git(["merge-base", "--is-ancestor", base, head]).status !== 0)
    return `base_sha ${base.slice(0, 10)} is not an ancestor of head_sha ${head.slice(0, 10)}; use git merge-base`;
  return null;
}

/** `s` single-quoted for a POSIX shell. */
export function shellQuote(s) {
  return `'${String(s).replace(/'/g, `'\\''`)}'`;
}

/**
 * The shell commands that set up the replay of case `c` in `dir`: a fresh
 * repository holding only base_sha and head_sha, fetched by SHA so no branch
 * or tag (origin/main among them) is there to read a case from, checked out
 * at head_sha with the case directory removed.
 */
export function replayCommands(c, dir) {
  const { repo, base_sha: base, head_sha: head } = c.fields;
  const d = shellQuote(dir);
  const url = shellQuote(`https://github.com/${repo}.git`);
  return [
    `git init -q ${d}`,
    `git -C ${d} fetch -q --no-tags ${url} ${base} ${head}`,
    `git -C ${d} checkout -q --detach ${head}`,
    `rm -rf ${shellQuote(`${dir}/.claude/review-cases`)}`,
    `git -C ${d} diff ${base} ${head}`,
  ];
}

/** Scores every case: `{ results: [{ id, result }], found, total }`. */
export function check(outDir, cases) {
  const results = cases.map(({ case: c }) => ({
    id: c.fields.id,
    result: score(readReport(outDir, c.fields.id), c.anchor, c.terms),
  }));
  return {
    results,
    found: results.filter((r) => r.result === "found").length,
    total: results.length,
  };
}

function main(argv) {
  const args = [...argv];
  let dir = CASES_DIR;
  const at = args.indexOf("--cases");
  if (at >= 0) {
    dir = args[at + 1];
    args.splice(at, 2);
  }
  const [cmd, out] = args;
  if (
    !dir ||
    !["list", "check", "replay"].includes(cmd) ||
    (cmd === "check" && !out) ||
    (cmd === "replay" && (!out || !args[2]))
  ) {
    console.error(
      "usage: review-cases.mjs list | replay <id> <dir> | check <reviewer-output-dir> [--cases <dir>]",
    );
    return 2;
  }
  if (cmd === "check" && !(existsSync(out) && statSync(out).isDirectory())) {
    console.error(`no reviewer output directory at ${out}`);
    return 2;
  }
  const cases = loadCases(dir);
  if (cmd === "list")
    for (const c of cases)
      if (!c.errors.length) {
        const e = ancestryError(c.case);
        if (e) c.errors.push(e);
      }
  const bad = cases.filter((c) => c.errors.length);
  for (const b of bad) console.error(`${b.file}: ${b.errors.join("; ")}`);
  if (bad.length) return 1;
  if (cmd === "replay") {
    const hit = cases.find((c) => c.case.fields.id === out);
    if (!hit) {
      console.error(`no case ${out}`);
      return 2;
    }
    for (const line of replayCommands(hit.case, args[2])) console.log(line);
    return 0;
  }
  if (cmd === "list") {
    for (const { case: c } of cases) {
      const f = c.fields;
      console.log(
        `${f.id}  #${f.introducing_pr}  ${f.miss_class}  ${f.found_by}  ${f.date}  ${c.anchor.path}:${c.anchor.line}`,
      );
    }
    console.log(`${cases.length} cases`);
    return 0;
  }
  const r = check(out, cases);
  for (const x of r.results) console.log(`${x.result.padEnd(6)} ${x.id}`);
  console.log(`found ${r.found} of ${r.total}`);
  return 0;
}

if (process.argv[1] && fileURLToPath(import.meta.url) === process.argv[1])
  process.exit(main(process.argv.slice(2)));
