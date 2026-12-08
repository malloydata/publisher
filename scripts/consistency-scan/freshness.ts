// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Freshness values (#2314). Finds every declaration of the retired `freshness.fallback="fail"`, and of
 * any other fallback outside `live` and `stale_ok`. A Publisher release that
 * retires `fail` fails to load the package, or refuses the manifest, at each
 * of these places, for `fail` and for every other invalid value alike. It
 * also reports a `freshness.window` that is not a positive duration (a whole
 * number and one of s, m, h, d, w), and a manifest entry's
 * `freshnessWindowSeconds` that is not a positive whole number, which fail
 * the same way. `--fail-only` reports `fallback` `fail` alone.
 *
 *   bun freshness.ts <dir-or-file>... [--json] [--fail-only]
 *
 * It scans a package tree, a directory of packages, or single files:
 *
 *  - `.malloy` / `.malloynb`: annotation lines (`#` / `##`, block notes
 *    included) that set `fallback` to `fail` inside a `freshness` group:
 *    `freshness.fallback="fail"`, `freshness { fallback="fail" }` (also inside
 *    `persist { … }`), and the model-file forms `## freshness.fallback` and
 *    `## materialization.freshness.fallback`. The routes covered are
 *    `#@ persist`, `#@ preaggregate`, `#(materialize)`, `#(rollup)` and the
 *    model-file `##`.
 *  - `publisher.json`: `materialization.freshness.fallback == "fail"`.
 *  - Any other `.json`, read as a build manifest:
 *    `entries.<id>.freshnessFallback == "fail"`, which a host's
 *    `manifestLocation` bind now refuses.
 *
 * Text only: nothing is compiled, and `node_modules`, `.git` and
 * `publisher_data` are skipped. It prints one line per finding
 * (`path:line: where: text`), or JSON with `--json`. It exits 1 when it finds
 * anything, 0 when it finds nothing, and 2 on a usage error.
 *
 * Recall over precision: a line with the value in a comment or a string
 * literal is reported too. Read each finding before acting on it.
 */

import { readdirSync, readFileSync, statSync } from "fs";
import { basename, extname, join } from "path";

interface Finding {
  path: string;
  line: number;
  where: string;
  text: string;
}

const SKIP_DIRS = new Set(["node_modules", ".git", "publisher_data"]);

// `fallback` = "fail" / 'fail' / fail, with optional spaces.
const FALLBACK_VALUE =
  /\bfallback\s*=\s*(?:"([^"]*)"|'([^']*)'|([A-Za-z_]\w*))/;
const ACCEPTED = new Set(["live", "stale_ok"]);
const WINDOW_VALUE = /\bwindow\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s)\]}]+))/;
const FRESHNESS_BEFORE_WINDOW = /\bfreshness\b[\s\S]*\bwindow\s*=/;

/** Whether a window is one the load reads: a whole number above zero and a unit. */
function validWindow(value: unknown): boolean {
  if (typeof value !== "string") return false;
  const m = /^\s*(\d+)\s*([smhdw])\s*$/.exec(value);
  return !!m && Number.isSafeInteger(Number(m[1])) && Number(m[1]) > 0;
}
let failOnly = false;

/** Whether a fallback value is one the scan reports. */
function reported(value: unknown): value is string {
  if (typeof value !== "string") return value !== undefined && value !== null;
  return failOnly ? value === "fail" : !ACCEPTED.has(value);
}
// `freshness` written before it on the same note (dotted or as a group).
const FRESHNESS_BEFORE = /\bfreshness\b[\s\S]*\bfallback\s*=/;

/** Each annotation note in Malloy text, with the line it starts on. */
function notesOf(text: string): { line: number; text: string }[] {
  const notes: { line: number; text: string }[] = [];
  const lines = text.split(/\r?\n/);
  for (let i = 0; i < lines.length; i++) {
    const trimmed = lines[i].trimStart();
    // A block note: `#|` … `|#`, possibly over several lines.
    if (/^#{1,2}\|/.test(trimmed)) {
      const start = i;
      let body = trimmed;
      while (!/\|#\s*$/.test(lines[i]) && i + 1 < lines.length) {
        i++;
        body += "\n" + lines[i];
      }
      notes.push({ line: start + 1, text: body });
      continue;
    }
    if (trimmed.startsWith("#")) {
      notes.push({ line: i + 1, text: trimmed });
      continue;
    }
    // A note after code on the same line (`source: x is y  #@ persist …`).
    const at = lines[i].search(/\s#[@(#]/);
    if (at > 0) notes.push({ line: i + 1, text: lines[i].slice(at + 1) });
  }
  return notes;
}

/** Where a note sits, as the load would name it. */
function whereOf(note: string): string {
  if (note.startsWith("##")) return "model file ##";
  const route = /^#\s*(@|\(\s*([a-z_]+)\s*\))/.exec(note);
  if (!route) return "annotation";
  if (route[1] === "@") {
    return /^#@\s*preaggregate\b/.test(note) ? "#@ preaggregate" : "#@ persist";
  }
  return `#(${route[2]})`;
}

function scanMalloy(path: string, text: string, out: Finding[]): void {
  for (const note of notesOf(text)) {
    const m = FALLBACK_VALUE.exec(note.text);
    const badFallback =
      !!m && reported(m[1] ?? m[2] ?? m[3]) && FRESHNESS_BEFORE.test(note.text);
    const w = failOnly ? null : WINDOW_VALUE.exec(note.text);
    const badWindow =
      !!w &&
      FRESHNESS_BEFORE_WINDOW.test(note.text) &&
      !validWindow(w[1] ?? w[2] ?? w[3]);
    if (!badFallback && !badWindow) continue;
    out.push({
      path,
      line: note.line,
      where: whereOf(note.text),
      text: note.text.replace(/\s+/g, " ").trim().slice(0, 200),
    });
  }
}

/** The 1-based line of the first match of `pattern` in `text`, or 1. */
function lineOf(text: string, pattern: RegExp): number {
  const at = text.search(pattern);
  return at < 0 ? 1 : text.slice(0, at).split("\n").length;
}

function scanJson(path: string, text: string, out: Finding[]): void {
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    return;
  }
  if (!parsed || typeof parsed !== "object") return;
  const json = parsed as {
    materialization?: {
      freshness?: { fallback?: unknown; window?: unknown };
    };
    entries?: Record<
      string,
      {
        freshnessFallback?: unknown;
        freshnessWindowSeconds?: unknown;
      } | null
    >;
  };
  if (basename(path) === "publisher.json") {
    const fallback = json.materialization?.freshness?.fallback;
    if (fallback !== undefined && reported(fallback)) {
      out.push({
        path,
        line: lineOf(text, /"fallback"\s*:/),
        where: "publisher.json materialization.freshness.fallback",
        text: `"fallback": ${JSON.stringify(fallback)}`,
      });
    }
    const window = json.materialization?.freshness?.window;
    if (
      !failOnly &&
      window !== undefined &&
      window !== null &&
      !validWindow(window)
    ) {
      out.push({
        path,
        line: lineOf(text, /"window"\s*:/),
        where: "publisher.json materialization.freshness.window",
        text: `"window": ${JSON.stringify(window)}`,
      });
    }
    return;
  }
  if (!json.entries || typeof json.entries !== "object") return;
  for (const [id, entry] of Object.entries(json.entries)) {
    const seconds = entry?.freshnessWindowSeconds;
    if (
      !failOnly &&
      seconds !== undefined &&
      seconds !== null &&
      !(
        typeof seconds === "number" &&
        Number.isSafeInteger(seconds) &&
        seconds > 0
      )
    ) {
      out.push({
        path,
        line: lineOf(
          text,
          new RegExp(`"${id.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}"`),
        ),
        where: "build manifest entry freshnessWindowSeconds",
        text: `entries.${id}.freshnessWindowSeconds: ${JSON.stringify(seconds)}`,
      });
    }
    const fallback = entry?.freshnessFallback;
    if (fallback === undefined || !reported(fallback)) continue;
    out.push({
      path,
      line: lineOf(
        text,
        new RegExp(`"${id.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}"`),
      ),
      where: "build manifest entry freshnessFallback",
      text: `entries.${id}.freshnessFallback: ${JSON.stringify(fallback)}`,
    });
  }
}

function scanFile(path: string, out: Finding[]): void {
  const ext = extname(path);
  if (ext !== ".malloy" && ext !== ".malloynb" && ext !== ".json") return;
  let text: string;
  try {
    text = readFileSync(path, "utf8");
  } catch {
    return;
  }
  if (ext === ".json") scanJson(path, text, out);
  else scanMalloy(path, text, out);
}

function walk(path: string, out: Finding[]): void {
  let stat;
  try {
    stat = statSync(path);
  } catch {
    return;
  }
  if (stat.isDirectory()) {
    if (SKIP_DIRS.has(basename(path))) return;
    for (const name of readdirSync(path).sort()) walk(join(path, name), out);
  } else if (stat.isFile()) {
    scanFile(path, out);
  }
}

function main(argv: string[]): number {
  const json = argv.includes("--json");
  failOnly = argv.includes("--fail-only");
  const roots = argv.filter((a) => a !== "--json" && a !== "--fail-only");
  if (roots.length === 0) {
    process.stderr.write(
      "usage: bun freshness.ts <dir-or-file>... [--json] [--fail-only]\n",
    );
    return 2;
  }
  const findings: Finding[] = [];
  for (const root of roots) walk(root, findings);
  if (json) {
    process.stdout.write(JSON.stringify(findings, null, 2) + "\n");
  } else {
    for (const f of findings) {
      process.stdout.write(`${f.path}:${f.line}: ${f.where}: ${f.text}\n`);
    }
    process.stderr.write(
      `${findings.length} ${failOnly ? 'declaration(s) of freshness.fallback="fail"' : "invalid freshness declaration(s)"}\n`,
    );
  }
  return findings.length > 0 ? 1 : 0;
}

process.exit(main(process.argv.slice(2)));
