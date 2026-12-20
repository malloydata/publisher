// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Review cases: lists them, and scores a reviewer's replay of them.
//
//   node scripts/release/review-cases.mjs list [--cases <dir>]
//   node scripts/release/review-cases.mjs check <reviewer-output-dir> [--cases <dir>]
//
// A case is `.claude/review-cases/<id>.md` (README.md there gives the shape).
// `list` validates every case and prints one line each; a malformed case
// exits 1. `check` reads the reviewer's report for each case from
// `<reviewer-output-dir>/<id>.md` (or `.txt`) and scores it:
//
//   found   the report holds a `review-case: found` line (a judge's verdict),
//           or, with no verdict line, names the expected finding's path with a
//           line within LINE_SLACK of its anchor;
//   missed  a `review-case: missed` line, no such mention, or no report.
//
// Replaying a reviewer is an agent's job (the pr-review skill on the case's
// base_sha..head_sha); this script only scores what it wrote. Exit codes:
// 0 scored (whatever the score), 1 a malformed case, 2 bad arguments.

import { existsSync, readdirSync, readFileSync } from "node:fs";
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
];
export const FOUND_BY = ["revert", "escaped-defect", "human-review"];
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

/** Parses one case's text: `{ fields, sections, anchor }`. */
export function parseCase(text) {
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
  return { fields, sections, anchor };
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

/** Scores one reviewer report against a case's anchor: "found" or "missed". */
export function score(report, anchor) {
  if (report == null) return "missed";
  const verdict = /^\s*review-case:\s*(found|missed)\s*$/im.exec(report);
  if (verdict) return verdict[1].toLowerCase();
  if (!anchor) return "missed";
  const esc = anchor.path.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  const re = new RegExp(`${esc}(?::|#L| line |, line )(\\d+)`, "g");
  for (const m of report.matchAll(re))
    if (Math.abs(Number(m[1]) - anchor.line) <= LINE_SLACK) return "found";
  return "missed";
}

/** The reviewer's report for case `id` in `dir`, or null. */
export function readReport(dir, id) {
  for (const ext of [".md", ".txt"]) {
    const p = join(dir, `${id}${ext}`);
    if (existsSync(p)) return readFileSync(p, "utf8");
  }
  return null;
}

/** Scores every case: `{ results: [{ id, result }], found, total }`. */
export function check(outDir, cases) {
  const results = cases.map(({ case: c }) => ({
    id: c.fields.id,
    result: score(readReport(outDir, c.fields.id), c.anchor),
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
    (cmd !== "list" && cmd !== "check") ||
    (cmd === "check" && !out)
  ) {
    console.error(
      "usage: review-cases.mjs list | check <reviewer-output-dir> [--cases <dir>]",
    );
    return 2;
  }
  const cases = loadCases(dir);
  const bad = cases.filter((c) => c.errors.length);
  for (const b of bad) console.error(`${b.file}: ${b.errors.join("; ")}`);
  if (bad.length) return 1;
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
