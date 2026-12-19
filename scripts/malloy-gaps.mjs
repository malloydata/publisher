#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Lists every `MALLOY-GAP` marker in the packages' sources: a place where
 * Publisher keeps its own copy of compiler knowledge because Malloy has no
 * public API for it yet. Run it at every Malloy upgrade: a marker whose API
 * has landed (or whose issue is closed) is a site to delete.
 *
 *   node scripts/malloy-gaps.mjs            # file:line  issue  text
 *   node scripts/malloy-gaps.mjs --json     # one object per marker
 *   node scripts/malloy-gaps.mjs --summary  # counts per issue and per package
 *
 * A marker reads `MALLOY-GAP(<issue>): <the Malloy API that would replace
 * the site>`. The issue is a link or `owner/repo#n`; `unfiled` (or no
 * parentheses, the older `MALLOY-GAP:` form) means no Malloy issue is filed
 * yet. A marker whose text starts with `<` is a template in prose, and is
 * skipped.
 */

import * as fs from "node:fs";
import * as path from "node:path";
import { fileURLToPath } from "node:url";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const PACKAGES = path.join(ROOT, "packages");
const SKIP_DIRS = new Set(["node_modules", "dist", "build", ".turbo"]);
const SOURCE = /\.(ts|tsx|js|mjs|cjs)$/;
const MARKER = /MALLOY-GAP(?:\(([^)]*)\))?:\s*(.*)$/;

function* files(dir) {
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    if (SKIP_DIRS.has(entry.name)) continue;
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) yield* files(full);
    else if (SOURCE.test(entry.name)) yield full;
  }
}

/** The comment text after a marker, without a closing `*\/` or trailing quote. */
function clean(text) {
  return text
    .replace(/\*\/.*$/, "")
    .replace(/["'`],?\s*$/, "")
    .trim();
}

/** The issue and text of the marker on `line`, or undefined when it holds none. */
export function readMarker(line) {
  const match = MARKER.exec(line);
  if (!match) return undefined;
  const text = clean(match[2]);
  if (text === "" || text.startsWith("<")) return undefined;
  return { issue: (match[1] ?? "").trim() || "unfiled", text };
}

/**
 * The markers in a file's text, each with its 1-based line. Splits on CRLF
 * as well as LF: a Windows checkout leaves `\r` on every line otherwise, and
 * the marker's `$` never matches.
 */
export function markersInText(text) {
  const found = [];
  text.split(/\r?\n/).forEach((line, i) => {
    const marker = readMarker(line);
    if (marker) found.push({ line: i + 1, ...marker });
  });
  return found;
}

export function markers() {
  const found = [];
  for (const file of files(PACKAGES)) {
    const rel = path.relative(ROOT, file).split(path.sep).join("/");
    for (const marker of markersInText(fs.readFileSync(file, "utf8"))) {
      found.push({ file: rel, ...marker });
    }
  }
  return found;
}

function main() {
  const args = new Set(process.argv.slice(2));
  const found = markers();
  if (args.has("--json")) {
    process.stdout.write(JSON.stringify(found, null, 2) + "\n");
    return;
  }
  if (args.has("--summary")) {
    const byIssue = new Map();
    const byPackage = new Map();
    for (const m of found) {
      byIssue.set(m.issue, (byIssue.get(m.issue) ?? 0) + 1);
      const pkg = m.file.split("/")[1];
      byPackage.set(pkg, (byPackage.get(pkg) ?? 0) + 1);
    }
    console.log(`${found.length} MALLOY-GAP markers`);
    for (const [issue, n] of [...byIssue].sort())
      console.log(`  ${issue}: ${n}`);
    for (const [pkg, n] of [...byPackage].sort()) {
      console.log(`  packages/${pkg}: ${n}`);
    }
    return;
  }
  for (const m of found) {
    console.log(`${m.file}:${m.line}\t${m.issue}\t${m.text}`);
  }
  console.log(`\n${found.length} MALLOY-GAP markers`);
}

if (process.argv[1] === fileURLToPath(import.meta.url)) main();
