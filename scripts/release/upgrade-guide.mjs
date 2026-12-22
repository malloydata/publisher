#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The upgrade guide of a minor, assembled from one file per entry (from 0.30).
//
//   node scripts/release/upgrade-guide.mjs <minor> [--root <dir>]    # print the guide
//   node scripts/release/upgrade-guide.mjs <minor> --write           # write docs/upgrading-to-<minor>.md
//   node scripts/release/upgrade-guide.mjs --check [--landing <branch>]
//
// Every PR on release/0.29 edited docs/upgrading-to-0.29.md, so each merge made
// the others conflict. Each PR now adds its own file under docs/upgrading/<minor>/
// and nobody edits the page. docs/upgrading/README.md has the entry's format.
//
// The page is written once, when the release branch is ready to land: were each
// PR to commit it, they would conflict on it again. So --check validates every
// entry of every minor and, where the page exists, fails when it differs from its
// entries; a minor with no page yet passes. --landing <branch> (a pull request
// into main passes its head branch) also requires the page when the branch is
// release/<x.y> or release/<x.y.z> of a minor from 0.30.
//
// Node built-ins only: the docs checks run it with no install.

import { existsSync, readdirSync, readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

/** Where the entries live, from the repository root. */
export const DIR = "docs/upgrading";
/** The page's fixed text, in each minor's directory. */
export const TEMPLATE = "GUIDE.md";
/** The sections an entry's row goes to, in the page's order. */
export const SECTIONS = ["authors", "clients", "operators"];

const REQUIRED = ["section", "breaking", "situation", "before", "after", "action"];
const OPTIONAL = ["check", "rollback"];
/** The lines of GUIDE.md the entries replace, each there exactly once. */
const MARKERS = [...SECTIONS.map((s) => `<!-- entries: ${s} -->`), "<!-- rollback -->", "<!-- checks -->"];
const MINOR = /^(\d+)\.(\d+)$/;
const NAME = /^([1-9]\d*)(?:-[a-z0-9]+)*\.md$/;
const FRONT = /^---\n([\s\S]*?)\n---[ \t]*(?:\n([\s\S]*))?$/;

/** The path of a minor's page, from the repository root. */
export const guidePath = (minor) => `docs/upgrading-to-${minor}.md`;

const lf = (text) => String(text).replace(/\r\n/g, "\n");
/** A link relative to an entry's directory, made relative to docs/. */
const fromDocs = (text) => text.replace(/\]\(\.\.\/\.\.\//g, "](");
const cell = (text) => text.replace(/(?<!\\)\|/g, "\\|");
const byName = (a, b) => (a < b ? -1 : a > b ? 1 : 0);

/** Parse the entry `name` (its file name). Throws an Error naming the file and the fault. */
export function parseEntry(name, text) {
  const file = NAME.exec(name);
  if (!file) throw new Error(`${name}: name it <pr>.md or <pr>-<slug>.md, the slug lowercase words joined by -`);
  const m = FRONT.exec(lf(text));
  if (!m) throw new Error(`${name}: no front matter between --- lines`);
  const entry = { name, number: Number(file[1]) };
  for (const line of m[1].split("\n")) {
    if (!line.trim()) continue;
    const kv = /^([a-z]+):[ \t]*(.*?)\s*$/.exec(line);
    if (!kv) throw new Error(`${name}: cannot read front matter line "${line}" (each field is one "key: value" line)`);
    const [, key, value] = kv;
    if (![...REQUIRED, ...OPTIONAL].includes(key)) {
      throw new Error(`${name}: unknown key "${key}" (an entry has ${REQUIRED.join(", ")}, and may have ${OPTIONAL.join(", ")})`);
    }
    if (key in entry) throw new Error(`${name}: "${key}" is given twice`);
    if (!value) throw new Error(`${name}: "${key}" is empty`);
    entry[key] = value;
  }
  for (const key of REQUIRED) if (!(key in entry)) throw new Error(`${name}: has no "${key}"`);
  if (!SECTIONS.includes(entry.section)) {
    throw new Error(`${name}: section "${entry.section}" is not one of ${SECTIONS.join(", ")}`);
  }
  if (!["yes", "no"].includes(entry.breaking)) throw new Error(`${name}: breaking "${entry.breaking}" is not yes or no`);
  entry.body = (m[2] ?? "").trim();
  if (entry.body && !entry.body.startsWith("### ")) {
    throw new Error(`${name}: text after the front matter must start with its own "### " heading`);
  }
  return entry;
}

/**
 * Read a minor's template and entries, the entries by section, then number, then
 * file name. Returns `{ template, entries, problems }`.
 */
export function readMinor(root, minor) {
  const dir = path.join(root, DIR, minor);
  const at = `${DIR}/${minor}`;
  const entries = [];
  const problems = [];
  let template = null;
  if (!existsSync(dir)) return { template, entries, problems: [`${at}: not found`] };
  for (const name of readdirSync(dir).sort(byName)) {
    const text = () => readFileSync(path.join(dir, name), "utf8");
    try {
      if (name === TEMPLATE) template = lf(text());
      else entries.push(parseEntry(name, text()));
    } catch (e) {
      problems.push(`${at}/${e.message}`);
    }
  }
  if (template === null) problems.push(`${at}/${TEMPLATE}: not found`);
  else {
    const lines = template.split("\n");
    for (const marker of MARKERS) {
      const n = lines.filter((l) => l === marker).length;
      if (n !== 1) problems.push(`${at}/${TEMPLATE}: has the line "${marker}" ${n} times, not once`);
    }
  }
  entries.sort(
    (a, b) =>
      SECTIONS.indexOf(a.section) - SECTIONS.indexOf(b.section) || a.number - b.number || byName(a.name, b.name),
  );
  const seen = new Map();
  for (const e of entries) {
    const first = seen.get(e.situation);
    if (first) problems.push(`${at}/${e.name}: has the same situation as ${first}`);
    else seen.set(e.situation, e.name);
  }
  return { template, entries, problems };
}

/** The guide: the template with its marker lines replaced by the entries. */
export function render(minor, { template, entries }) {
  const row = (e) => {
    const situation = e.breaking === "no" ? `${e.situation} (additive)` : e.situation;
    return `| ${[situation, e.before, e.after, e.action].map(cell).join(" | ")} |`;
  };
  const bullets = (field) => entries.filter((e) => e[field]).map((e) => `- ${e[field]}`);
  const blocks = new Map(
    SECTIONS.map((s) => {
      const mine = entries.filter((e) => e.section === s);
      const bodies = mine.filter((e) => e.body).flatMap((e) => ["", ...e.body.split("\n")]);
      return [`<!-- entries: ${s} -->`, [...mine.map(row), ...bodies]];
    }),
  );
  blocks.set("<!-- rollback -->", bullets("rollback"));
  blocks.set("<!-- checks -->", bullets("check"));
  const page = template.split("\n").flatMap((line) => blocks.get(line) ?? [line]);
  const banner = `<!-- Generated by scripts/release/upgrade-guide.mjs from ${DIR}/${minor}/. Do not edit. -->`;
  return `${banner}\n\n${fromDocs(page.join("\n")).trim()}\n`;
}

/** Every problem `--check` reports, over every minor under docs/upgrading. */
export function check(root, landing) {
  const base = path.join(root, DIR);
  const problems = [];
  const minors = [];
  for (const d of existsSync(base) ? readdirSync(base, { withFileTypes: true }) : []) {
    if (d.isDirectory() && MINOR.test(d.name)) minors.push(d.name);
    else if (d.name !== "README.md") problems.push(`${DIR}/${d.name}: not a minor's directory, such as 0.30`);
  }
  const branch = /^release\/((\d+)\.(\d+))(?:\.\d+)?$/.exec(landing ?? "");
  const lands = branch && (Number(branch[2]) > 0 || Number(branch[3]) >= 30) ? branch[1] : null;
  if (lands && !minors.includes(lands)) problems.push(`${DIR}/${lands}: not found, and ${landing} is landing`);
  for (const minor of minors.sort(byName)) {
    const read = readMinor(root, minor);
    problems.push(...read.problems);
    if (read.problems.length) continue;
    const page = path.join(root, guidePath(minor));
    const fix = `run node scripts/release/upgrade-guide.mjs ${minor} --write`;
    if (!existsSync(page)) {
      if (minor === lands) problems.push(`${guidePath(minor)}: not assembled, and ${landing} is landing; ${fix}`);
    } else if (lf(readFileSync(page, "utf8")) !== render(minor, read)) {
      problems.push(`${guidePath(minor)}: differs from ${DIR}/${minor}/; ${fix}`);
    }
  }
  return { minors, problems };
}

const REPO_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "..");
const USAGE = "usage: upgrade-guide.mjs <minor> [--write] | --check [--landing <branch>]   (both take --root <dir>)";

export function run(argv, cwd = process.cwd()) {
  const opts = { check: false, write: false, root: REPO_ROOT, landing: undefined, minor: undefined };
  const usage = (why) => ({ code: 2, out: "", err: `${why}\n${USAGE}\n` });
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === "--check") opts.check = true;
    else if (a === "--write") opts.write = true;
    else if (a === "--root" && argv[i + 1]) opts.root = path.resolve(cwd, argv[++i]);
    else if (a === "--landing" && argv[i + 1] !== undefined) opts.landing = argv[++i];
    else if (MINOR.test(a) && !opts.minor) opts.minor = a;
    else return usage(`unknown argument "${a}"`);
  }
  if (opts.check === Boolean(opts.minor) || (opts.check && opts.write)) return usage("name one minor, or use --check");
  if (!opts.check && opts.landing !== undefined) return usage("--landing goes with --check");
  const fail = (problems) => ({ code: 1, out: "", err: problems.map((p) => `${p}\n`).join("") });
  if (opts.check) {
    const { minors, problems } = check(opts.root, opts.landing);
    if (problems.length) return fail(problems);
    return { code: 0, out: `${DIR}: ${minors.join(", ") || "no minors"}, all current\n`, err: "" };
  }
  const read = readMinor(opts.root, opts.minor);
  if (read.problems.length) return fail(read.problems);
  const text = render(opts.minor, read);
  if (!opts.write) return { code: 0, out: text, err: "" };
  writeFileSync(path.join(opts.root, guidePath(opts.minor)), text);
  return { code: 0, out: `wrote ${guidePath(opts.minor)} (${read.entries.length} entries)\n`, err: "" };
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const { code, out, err } = run(process.argv.slice(2));
  process.stdout.write(out);
  process.stderr.write(err);
  process.exit(code);
}
