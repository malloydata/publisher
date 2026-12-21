#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Whether a merge into a release branch touches path- or OS-sensitive code, so
// its push run also runs the macOS and Windows suites
// (cross-platform-nightly.yml, `os_sensitive`; docs/release-process.md,
// "Windows hazards"). It greps the merge's own diff, base..head:
//
//   - a changed file under scripts/;
//   - a changed code file that uses path., fs, child_process, os. or
//     process.platform (read at head);
//   - a changed spec that splits on newlines.
//
//   node scripts/ci/os-sensitive.mjs <base> <head>
//
// Prints `sensitive=true|false` and, for each reason, one line on stderr. An
// unreadable base (a new branch, a force push) counts as sensitive.

import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";

/** The directory whose every change counts as sensitive. */
export const SCRIPTS_DIR = "scripts/";

const CODE = /\.(?:[cm]?[jt]sx?)$/;
const SPEC = /\.spec\.[cm]?[jt]sx?$/;
const USES_OS =
  /\bpath\.|from\s+["'](?:node:)?(?:fs|fs\/promises|child_process|os|path)["']|require\(\s*["'](?:node:)?(?:fs|child_process|os)["']\s*\)|\bfs\.|\bchild_process\b|\bos\.|process\.platform/;
const SPLITS_NL = /\.split\(\s*(["'`])\\n\1\s*\)|\.split\(\s*\/\\r\?\\n\//;

/** The reasons one changed file is sensitive; `text` is its content at head, or null if deleted. */
export function reasons(file, text) {
  const out = [];
  if (file.startsWith(SCRIPTS_DIR)) out.push(`under ${SCRIPTS_DIR}`);
  if (CODE.test(file) && text !== null) {
    if (USES_OS.test(text))
      out.push("uses path, fs, child_process, os or process.platform");
    if (SPEC.test(file) && SPLITS_NL.test(text))
      out.push("a spec that splits on newlines");
  }
  return out;
}

/** `{ sensitive, why }` for the diff base..head, read with `git`. */
export function classify({ base, head, git = defaultGit }) {
  if (!base || /^0+$/.test(base))
    return { sensitive: true, why: ["no base to diff against"] };
  let files;
  try {
    files = git(["diff", "--name-only", "--no-renames", `${base}..${head}`])
      .split(/\r?\n/)
      .filter(Boolean);
  } catch (e) {
    return {
      sensitive: true,
      why: [`cannot diff ${base}..${head}: ${e.message}`],
    };
  }
  const why = [];
  for (const file of files) {
    let text = null;
    try {
      text = git(["show", `${head}:${file}`]);
    } catch {
      text = null; // deleted at head
    }
    for (const r of reasons(file, text)) why.push(`${file}: ${r}`);
  }
  return { sensitive: why.length > 0, why };
}

function defaultGit(args) {
  const r = spawnSync("git", args, { encoding: "utf8", maxBuffer: 256 << 20 });
  if (r.status !== 0)
    throw new Error((r.stderr ?? "").trim() || `git exited ${r.status}`);
  return r.stdout;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const [base, head] = process.argv.slice(2);
  if (!head) {
    console.error("usage: os-sensitive.mjs <base> <head>");
    process.exit(2);
  }
  const r = classify({ base, head });
  for (const w of r.why.slice(0, 50)) console.error(w);
  console.log(`sensitive=${r.sensitive}`);
}
