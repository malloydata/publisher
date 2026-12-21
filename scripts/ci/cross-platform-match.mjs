#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Whether a change touches platform-sensitive code, so it should run the suite
// on macOS and Windows: a pull request into main (cross-platform-nightly.yml
// starts the suite and labels it `cross-platform`; merge-when-green.mjs runs
// this rule again and needs the suite passed on the head that merges), and the
// merges a release-branch push run covers. One
// rule for both lanes, as data, in cross-platform-rules.json:
// a changed file that matches a path glob, or a changed line (added or
// removed) of a code file that matches a content pattern; a content rule with
// `inFile` also needs another changed line of that file to match `inFile`. Each rule says which
// release-gate failures it comes from. A code file whose diff GitHub left out
// (too large to show) matches, since its lines cannot be read.
//
//   node scripts/ci/cross-platform-match.mjs --pr-files <files.json>
//       the GitHub "list pull request files" response (an array, or the
//       arrays `gh api --paginate --slurp` writes)
//   node scripts/ci/cross-platform-match.mjs --git <base> <head>
//       the diff between two commits of the current repository (a
//       release-branch push: the last push run's commit to the new tip). A
//       base git cannot read (none, all zeros, not fetched) matches.
//
// Prints `match=true|false` and one `reason:` line per rule that matched (at
// most one file each), and appends `match=` to $GITHUB_OUTPUT when it is set.

import { execFileSync } from "node:child_process";
import { appendFileSync, readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const RULES_FILE = join(
  dirname(fileURLToPath(import.meta.url)),
  "cross-platform-rules.json",
);

/** Reads the rule file. */
export function loadRules(file = RULES_FILE) {
  return JSON.parse(readFileSync(file, "utf8"));
}

/**
 * A glob as a regular expression over a repository path (always "/"):
 * `**` crosses directories, `*` and `?` do not, `{a,b}` is a choice. A
 * pattern with no "/" matches at the top level only, as in .gitignore's
 * anchored form.
 */
export function globToRegExp(glob) {
  let re = "";
  for (let i = 0; i < glob.length; i++) {
    const c = glob[i];
    if (c === "*" && glob[i + 1] === "*") {
      // "**/" is zero or more directories; a trailing "**" is anything.
      if (glob[i + 2] === "/") {
        re += "(?:.*/)?";
        i += 2;
      } else {
        re += ".*";
        i += 1;
      }
    } else if (c === "*") re += "[^/]*";
    else if (c === "?") re += "[^/]";
    else if (c === "{") {
      const end = glob.indexOf("}", i);
      const choices = glob.slice(i + 1, end).split(",");
      re += `(?:${choices.map(escape).join("|")})`;
      i = end;
    } else re += escape(c);
  }
  return new RegExp(`^${re}$`);
}

function escape(text) {
  return text.replace(/[.+^${}()|[\]\\]/g, "\\$&");
}

function compile(rules) {
  return {
    code: rules.codeFiles.map(globToRegExp),
    ignore: rules.ignore.map(globToRegExp),
    paths: rules.paths.map((r) => ({ ...r, re: globToRegExp(r.glob) })),
    content: rules.content.map((r) => ({
      ...r,
      re: new RegExp(r.pattern),
      ...(r.inFile ? { inFileRe: new RegExp(r.inFile) } : {}),
    })),
  };
}

/**
 * The changed files of a unified diff (`git diff`), each with its path, its
 * path before a rename, and its added and removed lines.
 */
export function parseUnifiedDiff(diff) {
  const files = [];
  let file = null;
  for (const line of diff.split("\n")) {
    const header = line.match(/^diff --git a\/(.*) b\/(.*)$/);
    if (header) {
      file = { path: header[2], previousPath: header[1], lines: [] };
      if (file.previousPath === file.path) delete file.previousPath;
      files.push(file);
    } else if (!file || line.startsWith("+++ ") || line.startsWith("--- "))
      continue;
    else if (line.startsWith("+") || line.startsWith("-"))
      file.lines.push(line.slice(1));
  }
  return files;
}

/**
 * The files of GitHub's "list pull request files" response, as parseUnifiedDiff
 * gives them. GitHub leaves out the patch of a binary file and of a diff too
 * large to show: a file with changed lines (`changes`, read as some when
 * absent) and no patch is marked `noPatch`, since its lines cannot be read.
 */
export function fromPullRequestFiles(entries) {
  return entries.flat().map((e) => ({
    path: e.filename,
    ...(e.previous_filename ? { previousPath: e.previous_filename } : {}),
    lines: (e.patch ?? "")
      .split("\n")
      .filter((l) => /^[+-]/.test(l))
      .map((l) => l.slice(1)),
    ...(e.patch == null && (e.changes ?? 1) > 0 ? { noPatch: true } : {}),
  }));
}

/** The reason a code file whose diff GitHub left out matches: its lines cannot be checked. */
export const NO_PATCH_RULE = {
  pattern: "(diff not shown)",
  why: "GitHub left out this code file's diff (too large to show), so its changed lines cannot be checked against the rules.",
};

/**
 * Whether the change is platform-sensitive, and why: one reason per rule that
 * matched, naming the first file it matched in.
 */
export function match(files, rules = loadRules()) {
  const r = compile(rules);
  const reasons = new Map();
  const note = (rule, file, line) => {
    const key = rule.glob ?? rule.pattern;
    if (!reasons.has(key))
      reasons.set(key, {
        rule: key,
        why: rule.why,
        file,
        ...(line === undefined ? {} : { line: line.trim().slice(0, 160) }),
      });
  };
  for (const f of files) {
    for (const path of [f.path, f.previousPath].filter(Boolean)) {
      if (r.ignore.some((re) => re.test(path))) continue;
      for (const rule of r.paths) if (rule.re.test(path)) note(rule, path);
    }
    if (!r.code.some((re) => re.test(f.path))) continue;
    if (f.noPatch) note(NO_PATCH_RULE, f.path);
    for (const rule of r.content) {
      // A rule with inFile counts only beside another changed line of the same file.
      if (rule.inFileRe && !f.lines.some((l) => rule.inFileRe.test(l)))
        continue;
      for (const line of f.lines)
        if (rule.re.test(line)) note(rule, f.path, line);
    }
  }
  return { match: reasons.size > 0, reasons: [...reasons.values()] };
}

function main(argv) {
  let files;
  if (argv[0] === "--pr-files" && argv[1])
    files = fromPullRequestFiles(JSON.parse(readFileSync(argv[1], "utf8")));
  else if (argv[0] === "--git" && argv[2]) {
    const diff = gitDiff(argv[1], argv[2]);
    if (diff === null) {
      report({
        match: true,
        reasons: [
          { rule: "unreadable base", file: String(argv[1] || "(none)") },
        ],
      });
      return;
    }
    files = parseUnifiedDiff(diff);
  } else {
    console.error(
      "usage: cross-platform-match.mjs --pr-files <files.json> | --git <base> <head>",
    );
    process.exit(2);
  }
  report(match(files));
}

/** `git diff base head`, or null when the base is missing or git cannot read it. */
export function gitDiff(
  base,
  head,
  git = (args) =>
    execFileSync("git", args, {
      encoding: "utf8",
      maxBuffer: 1 << 30,
      stdio: ["ignore", "pipe", "ignore"],
    }),
) {
  if (!base || /^0+$/.test(base)) return null;
  try {
    return git(["diff", "--no-color", base, head]);
  } catch {
    return null;
  }
}

function report(result) {
  console.log(`match=${result.match}`);
  for (const reason of result.reasons)
    console.log(
      `reason: ${reason.rule} in ${reason.file}${reason.line ? `: ${reason.line}` : ""}`,
    );
  if (process.env.GITHUB_OUTPUT)
    appendFileSync(process.env.GITHUB_OUTPUT, `match=${result.match}\n`);
}

if (process.argv[1] && fileURLToPath(import.meta.url) === process.argv[1])
  main(process.argv.slice(2));
