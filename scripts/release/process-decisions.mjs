#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The process-decision logs, one file per entry.
//
//   node scripts/release/process-decisions.mjs [--root <dir>]          # print every log as Markdown
//   node scripts/release/process-decisions.mjs --check [--root <dir>]  # validate every entry
//
// docs/process-decisions.md used to hold four logs that every PR appended a
// row to: the decision log, the accepted and declined tables, and the
// exceptions log. Two open PRs that each added a row conflicted as soon as
// one merged, and GitHub's merge ignores a `merge=union` attribute (its
// server-side merge reads no .gitattributes from the tree), so each merge
// cost every other PR a rebase, a re-review and fresh CI. Each entry is now
// its own file under docs/process-decisions/<log>/, so two PRs adding entries
// never touch the same file.
//
// An entry is front matter (`key: value`, one line each) and, for the
// decision log only, a Markdown body:
//
//   decisions/<date>-<slug>.md   date; body: the bullet's text, starting with the date
//   accepted/<date>-<slug>.md    date, decision, why, reopen
//   declined/<date>-<slug>.md    date, proposal, why, reopen
//   exceptions/<pr>.md           date, pr, exception, why, evidence
//   older-lines/<version>.md     date, line, version, commit, why, evidence
//
// Links in an entry are relative to the entry's own file (`../../release-process.md`).
// The printed logs read as if they sat in docs/, newest date first, then by
// file name. `--check` exits 1 naming each entry it cannot read; the docs
// checks run it on every pull request, documentation-only ones included.
//
// merge-when-green.mjs reads exceptions/<pr>.md on `main` (exceptionLogged)
// before it lands a release branch on the maintainer's own approval.
// older-line.mjs reads older-lines/<version>.md on `main`: it allows that one
// release, of that commit, from an older line. The directory's README.md is
// not an entry.
//
// Node built-ins only: the docs checks run it with no install.

import { existsSync, readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

/** Where the entries live, from the repository root. */
export const DIR = "docs/process-decisions";

/** The logs, in the order they print. */
export const LOGS = [
  { kind: "decisions", title: "Decision log", fields: ["date"], body: true },
  {
    kind: "accepted",
    title: "Accepted",
    fields: ["date", "decision", "why", "reopen"],
    headers: ["Date", "Decision", "Why", "Reopen if"],
  },
  {
    kind: "declined",
    title: "Declined",
    fields: ["date", "proposal", "why", "reopen"],
    headers: ["Date", "Proposal", "Why declined", "Reopen if"],
  },
  {
    kind: "exceptions",
    title: "Exceptions log",
    fields: ["date", "pr", "exception", "why", "evidence"],
    headers: ["Date", "PR", "Exception", "Why no other way", "Evidence"],
  },
  {
    kind: "older-lines",
    title: "Releases from an older line",
    fields: ["date", "line", "version", "commit", "why", "evidence"],
    headers: ["Date", "Line", "Version", "Commit", "Why", "Evidence"],
  },
];

const BY_KIND = new Map(LOGS.map((l) => [l.kind, l]));
const FRONT = /^---\r?\n([\s\S]*?)\r?\n---[ \t]*(?:\r?\n([\s\S]*))?$/;
const DATE = /^\d{4}-\d{2}-\d{2}$/;
const DATED_NAME = /^(\d{4}-\d{2}-\d{2})-[a-z0-9]+(?:-[a-z0-9]+)*\.md$/;
const PR_NAME = /^([1-9]\d*)\.md$/;

/** The path of pull request `pr`'s exception entry, from the repository root. */
export const exceptionPath = (pr) => `${DIR}/exceptions/${pr}.md`;

/** The path of `version`'s older-line entry, from the repository root. */
export const olderLinePath = (version) => `${DIR}/older-lines/${version}.md`;

/**
 * Parse one entry of log `kind`, named `name` (its file name). Returns
 * `{ kind, name, ...fields, body }`; throws an Error naming the file when the
 * entry is not one.
 */
export function parseEntry(kind, name, text) {
  const log = BY_KIND.get(kind);
  const at = `${kind}/${name}`;
  if (!log) throw new Error(`${at}: no log named "${kind}"`);
  const m = FRONT.exec(String(text ?? ""));
  if (!m) throw new Error(`${at}: no front matter between --- lines`);
  const entry = { kind, name };
  for (const line of m[1].split(/\r?\n/)) {
    if (!line.trim()) continue;
    const kv = /^([a-z]+):[ \t]*(.*?)\s*$/.exec(line);
    if (!kv) throw new Error(`${at}: cannot read front matter line "${line}"`);
    const [, key, value] = kv;
    if (!log.fields.includes(key)) throw new Error(`${at}: unknown key "${key}" (a ${kind} entry has ${log.fields.join(", ")})`);
    if (key in entry) throw new Error(`${at}: "${key}" is given twice`);
    if (!value) throw new Error(`${at}: "${key}" is empty`);
    entry[key] = value;
  }
  for (const key of log.fields) {
    if (!(key in entry)) throw new Error(`${at}: has no "${key}"`);
  }
  if (!DATE.test(entry.date)) throw new Error(`${at}: date "${entry.date}" is not YYYY-MM-DD`);
  const body = (m[2] ?? "").trim();
  if (log.body) {
    if (!body) throw new Error(`${at}: has no text after the front matter`);
    if (!body.startsWith(entry.date)) throw new Error(`${at}: its text must start with its date, ${entry.date}`);
  } else if (body) {
    throw new Error(`${at}: a ${kind} entry is front matter only`);
  }
  entry.body = body;
  if (kind === "exceptions") {
    const pr = /^#?([1-9]\d*)$/.exec(entry.pr);
    if (!pr) throw new Error(`${at}: pr "${entry.pr}" is not a pull request number`);
    entry.pr = Number(pr[1]);
    if (name !== `${entry.pr}.md`) throw new Error(`${at}: an exception for #${entry.pr} is named ${entry.pr}.md`);
  } else if (kind === "older-lines") {
    if (!/^(0|[1-9]\d*)(\.(0|[1-9]\d*)){2}$/.test(entry.version)) throw new Error(`${at}: version "${entry.version}" is not x.y.z`);
    if (name !== `${entry.version}.md`) throw new Error(`${at}: the entry for ${entry.version} is named ${entry.version}.md`);
    if (entry.line !== entry.version.split(".").slice(0, 2).join(".")) throw new Error(`${at}: line "${entry.line}" is not ${entry.version}'s`);
    if (!/^[0-9a-f]{40}$/.test(entry.commit)) throw new Error(`${at}: commit "${entry.commit}" is not a full sha`);
  } else {
    const dated = DATED_NAME.exec(name);
    if (!dated) throw new Error(`${at}: name it <date>-<slug>.md, the slug lowercase words joined by -`);
    if (dated[1] !== entry.date) throw new Error(`${at}: its name's date is not its date, ${entry.date}`);
  }
  return entry;
}

/**
 * Whether `text`, the file exceptionPath(pr) holds, is an exception entry for
 * pull request `pr`. Anything else, an unreadable entry included, is not.
 */
export function exceptionLogged(text, pr) {
  try {
    return parseEntry("exceptions", `${pr}.md`, text).pr === Number(pr);
  } catch {
    return false;
  }
}

/**
 * Read every entry under `<root>/docs/process-decisions`. Returns
 * `{ logs: Map<kind, entry[]>, problems: string[] }`, each log newest date
 * first, then by file name.
 */
export function readLogs(root) {
  const base = path.join(root, DIR);
  const logs = new Map(LOGS.map((l) => [l.kind, []]));
  const problems = [];
  if (!existsSync(base)) return { logs, problems: [`${DIR}: not found`] };
  for (const d of readdirSync(base, { withFileTypes: true })) {
    if (!d.isDirectory() || !BY_KIND.has(d.name)) {
      problems.push(`${DIR}/${d.name}: not a log (${LOGS.map((l) => l.kind).join(", ")})`);
    }
  }
  for (const { kind } of LOGS) {
    const dir = path.join(base, kind);
    if (!existsSync(dir)) continue;
    for (const d of readdirSync(dir, { withFileTypes: true })) {
      if (kind === "older-lines" && d.name === "README.md") continue;
      if (!d.isFile() || !d.name.endsWith(".md")) {
        problems.push(`${DIR}/${kind}/${d.name}: not an entry (a .md file)`);
        continue;
      }
      try {
        logs.get(kind).push(parseEntry(kind, d.name, readFileSync(path.join(dir, d.name), "utf8")));
      } catch (e) {
        problems.push(`${DIR}/${e.message}`);
      }
    }
    logs.get(kind).sort((a, b) =>
      a.date !== b.date ? (a.date < b.date ? 1 : -1) : a.name < b.name ? -1 : a.name > b.name ? 1 : 0,
    );
  }
  return { logs, problems };
}

/** A link relative to an entry's file, made relative to docs/. */
const fromDocs = (text) => text.replace(/\]\(\.\.\/\.\.\//g, "](");
const cell = (text) => fromDocs(String(text)).replace(/\|/g, "\\|");

/** Every log as Markdown, each under its `##` heading, read as if from docs/. */
export function render(logs) {
  const out = [];
  for (const log of LOGS) {
    const entries = logs.get(log.kind) ?? [];
    out.push(`## ${log.title}`, "");
    if (log.body) {
      for (const e of entries) {
        const [first, ...rest] = fromDocs(e.body).split(/\r?\n/);
        out.push(`- ${first}`, ...rest.map((l) => (l.trim() ? `  ${l.trimStart()}` : "")));
      }
      if (!entries.length) out.push("None yet.");
    } else {
      out.push(`| ${log.headers.join(" | ")} |`, `| ${log.headers.map(() => "---").join(" | ")} |`);
      for (const e of entries) {
        out.push(`| ${log.fields.map((f) => cell(f === "pr" ? `#${e[f]}` : e[f])).join(" | ")} |`);
      }
    }
    out.push("");
  }
  return out.join("\n");
}

const REPO_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "..");

export function run(argv, cwd = process.cwd()) {
  let check = false;
  let root = REPO_ROOT;
  for (let i = 0; i < argv.length; i++) {
    if (argv[i] === "--check") check = true;
    else if (argv[i] === "--root" && argv[i + 1]) root = path.resolve(cwd, argv[++i]);
    else return { code: 2, out: "", err: `unknown argument "${argv[i]}"\nusage: process-decisions.mjs [--check] [--root <dir>]\n` };
  }
  const { logs, problems } = readLogs(root);
  if (problems.length) return { code: 1, out: "", err: problems.map((p) => `${p}\n`).join("") };
  if (check) {
    const n = [...logs.values()].reduce((s, l) => s + l.length, 0);
    return { code: 0, out: `${DIR}: ${n} entries, all readable\n`, err: "" };
  }
  return { code: 0, out: render(logs), err: "" };
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const { code, out, err } = run(process.argv.slice(2));
  process.stdout.write(out);
  process.stderr.write(err);
  process.exit(code);
}
