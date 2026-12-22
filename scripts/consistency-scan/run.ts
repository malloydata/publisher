#!/usr/bin/env bun
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Runs the six annotation scanners (0.19.1's rules, as of 0.28.0) over a directory of packages and
// prints one report: each package's verdict (FAILS, WARNS or CLEAN), every
// finding with its code and file:line, and a count per verdict and per code.
//
//   bun run.ts <publisher-checkout> <packages-dir> [--json] [--depth N]
//
// A package is the first N directory levels under <packages-dir> (default 3:
// org/env/package). Exit code 1 when any package FAILS, 0 otherwise, 2 on a
// usage error or a scanner that could not run. See README.md.

import { spawn } from "node:child_process";
import { existsSync, readdirSync, statSync } from "node:fs";
import { isAbsolute, join, relative, resolve, sep } from "node:path";

/**
 * The codes that load with a warning when a scanner does not say; every other
 * code fails the load. annotation-placement.ts gives each finding's severity
 * as the server decides it.
 */
const WARNING_CODES = new Set(["annotation-deleted-key-reset", "reserved"]);

/** The code the server fails a bad freshness declaration with, by where it is written. */
const FRESHNESS_CODES: Record<string, string> = {
  "#@ persist": "persist-invalid",
  "#@ preaggregate": "preaggregate-retired",
  "#(materialize)": "materialize-invalid",
  "#(rollup)": "rollup-invalid",
  "#(preaggregate)": "preaggregate-retired",
  "#(index)": "index-invalid",
  "model file ##": "materialize-invalid",
};
/** A freshness declaration the server refuses without a code (publisher.json, a build manifest). */
const FRESHNESS_UNCODED = "freshness-invalid";

type Verdict = "FAILS" | "WARNS" | "CLEAN";

interface Finding {
  file: string;
  line: number;
  code: string;
  severity: "fail" | "warn";
  message: string;
  scanners: string[];
}

const USAGE =
  "usage: run.sh <publisher-checkout> <packages-dir> [--json] [--depth N]";

function parseArgs(argv: string[]) {
  const positional: string[] = [];
  let json = false;
  let depth = 3;
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === "--json") json = true;
    else if (arg === "--depth") depth = Number(argv[++i]);
    else if (arg.startsWith("--depth=")) depth = Number(arg.slice(8));
    else if (arg.startsWith("--")) return undefined;
    else positional.push(arg);
  }
  if (positional.length !== 2 || !Number.isInteger(depth) || depth < 1) {
    return undefined;
  }
  return {
    checkout: resolve(positional[0]),
    root: resolve(positional[1]),
    json,
    depth,
  };
}

/** Runs one scanner; resolves with its stdout, or rejects when it exits with neither 0 nor 1. */
function runScanner(script: string, args: string[]): Promise<string> {
  return new Promise((done, fail) => {
    const child = spawn(
      process.execPath,
      [join(import.meta.dir, script), ...args],
      { stdio: ["ignore", "pipe", "pipe"] },
    );
    let stdout = "";
    let stderr = "";
    child.stdout.on("data", (d) => (stdout += d));
    child.stderr.on("data", (d) => (stderr += d));
    child.on("error", fail);
    child.on("close", (code) => {
      if (code === 0 || code === 1) done(stdout);
      else fail(new Error(`${script} exited ${code}\n${stderr.trim()}`));
    });
  });
}

/** A path as the report shows it: relative to the packages directory, with `/`. */
function shown(root: string, file: string): string {
  const full = isAbsolute(file) ? file : resolve(root, file);
  return relative(root, full).split(sep).join("/");
}

function severityOf(code: string): Finding["severity"] {
  return WARNING_CODES.has(code) ? "warn" : "fail";
}

/** Each scanner's findings, in one shape. */
async function scan(checkout: string, root: string) {
  const finding = (
    scanner: string,
    file: string,
    line: number,
    code: string,
    message: string,
    severity: Finding["severity"] = severityOf(code),
  ): Finding => ({
    file: shown(root, file),
    line,
    code,
    severity,
    message,
    scanners: [scanner],
  });
  const [index, oldForms, persist, freshness, statements, placement] =
    await Promise.all([
      runScanner("index-rule.ts", [checkout, root, "--json"]),
      runScanner("old-key-forms.ts", [checkout, root, "--json"]),
      runScanner("persist-keys.ts", [checkout, root]),
      runScanner("freshness.ts", [checkout, root, "--json"]),
      runScanner("statement-notes.ts", [checkout, root, "--json"]),
      runScanner("annotation-placement.ts", [checkout, root, "--json"]),
    ]);
  const findings: Finding[] = [];
  for (const line of index.split("\n").filter(Boolean)) {
    const f = JSON.parse(line);
    if (f.summary) continue;
    findings.push(
      finding(
        "index-rule",
        f.file,
        f.line,
        f.code,
        `\`${f.text}\`: ${f.message}; ${f.fix}`,
      ),
    );
  }
  for (const f of JSON.parse(oldForms)) {
    findings.push(
      finding(
        "old-key-forms",
        f.file,
        f.line,
        f.code,
        `${f.message}: ${f.rewrite}`,
      ),
    );
  }
  for (const line of persist.split("\n").filter(Boolean)) {
    const f = JSON.parse(line);
    findings.push(
      finding(
        "persist-keys",
        f.file,
        f.line,
        f.code,
        `\`${f.text}\`: ${f.rewrite}`,
      ),
    );
  }
  for (const f of JSON.parse(freshness)) {
    findings.push(
      finding(
        "freshness",
        f.path,
        f.line,
        FRESHNESS_CODES[f.where] ?? FRESHNESS_UNCODED,
        `${f.where}: ${f.text}`,
      ),
    );
  }
  const statementReport = JSON.parse(statements);
  for (const r of statementReport.rows) {
    if (!r.fails) continue;
    findings.push(
      finding(
        "statement-notes",
        r.file,
        r.line,
        r.code,
        `\`${r.note}\` before \`${r.keyword}\` applies to ${r.fields === 1 ? "every field" : `${r.fields} fields`} (${r.names.join(", ")}); write it before each field`,
      ),
    );
  }
  const placementReport = JSON.parse(placement);
  for (const r of placementReport.rows) {
    findings.push(
      finding(
        "annotation-placement",
        r.file,
        r.line,
        r.kind,
        `\`${r.note}\`: ${r.message}`,
        r.severity,
      ),
    );
  }
  for (const file of notebookFiles(root)) {
    findings.push(
      finding(
        "run",
        file,
        1,
        "malloynb-ignored",
        "a .malloynb notebook, a format Publisher no longer reads: the package loads without it. Rewrite it as a linear .malloy report, or delete it.",
        "warn",
      ),
    );
  }
  const unparsed = Math.max(
    statementReport.unreadableFiles,
    placementReport.unreadableFiles,
  );
  return { findings: reconcile(dedupe(findings)), unparsed };
}

/**
 * Drops what the server does not report beside another finding on the same
 * `#@ persist` line: an old key form beside `persist-retired-key` (its rewrite
 * already moves every key), and `deprecated-persist-keys` beside an old key
 * form (annotation_near_miss.ts, annotation_reader.ts). Also drops the
 * `reserved` note on a line that fails: the failure says what to do.
 */
function reconcile(findings: Finding[]): Finding[] {
  const codesAt = new Map<string, Set<string>>();
  const failsAt = new Set<string>();
  for (const f of findings) {
    const at = `${f.file}\0${f.line}`;
    codesAt.set(at, (codesAt.get(at) ?? new Set()).add(f.code));
    if (f.severity === "fail") failsAt.add(at);
  }
  return findings.filter((f) => {
    const codes = codesAt.get(`${f.file}\0${f.line}`)!;
    if (f.code === "annotation-old-key-form") {
      return !codes.has("persist-retired-key");
    }
    if (f.code === "deprecated-persist-keys") {
      return !codes.has("annotation-old-key-form");
    }
    if (f.code === "reserved") return !failsAt.has(`${f.file}\0${f.line}`);
    return true;
  });
}

/** One finding per file, line and code, naming every scanner that reported it. */
function dedupe(findings: Finding[]): Finding[] {
  const byKey = new Map<string, Finding>();
  for (const f of findings) {
    const key = `${f.file}\0${f.line}\0${f.code}`;
    const seen = byKey.get(key);
    if (seen) {
      seen.scanners.push(...f.scanners);
      if (f.severity === "fail") seen.severity = "fail";
    } else byKey.set(key, { ...f });
  }
  return [...byKey.values()].sort(
    (a, b) =>
      a.file.localeCompare(b.file) ||
      a.line - b.line ||
      a.code.localeCompare(b.code),
  );
}

const SKIP_DIRS = new Set(["node_modules", "publisher_data"]);

/** Every `.malloynb` under `dir`, in any case: a load ignores each one with a `malloynb-ignored` warning. */
function notebookFiles(dir: string): string[] {
  const out: string[] = [];
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    if (entry.name.startsWith(".") || SKIP_DIRS.has(entry.name)) continue;
    const full = join(dir, entry.name);
    if (entry.isDirectory()) out.push(...notebookFiles(full));
    else if (entry.isFile() && /\.malloynb$/i.test(entry.name)) out.push(full);
  }
  return out;
}
const PACKAGE_FILE = /\.malloy(nb)?$|^publisher\.json$/;

function hasPackageFile(dir: string): boolean {
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    if (entry.name.startsWith(".") || SKIP_DIRS.has(entry.name)) continue;
    if (entry.isFile() && PACKAGE_FILE.test(entry.name)) return true;
    if (entry.isDirectory() && hasPackageFile(join(dir, entry.name))) {
      return true;
    }
  }
  return false;
}

/** Every package directory: `depth` levels under the root, holding a model or a publisher.json. */
function packageDirs(root: string, depth: number): string[] {
  const out: string[] = [];
  const visit = (dir: string, prefix: string[]) => {
    if (prefix.length === depth) {
      if (hasPackageFile(dir)) out.push(prefix.join("/"));
      return;
    }
    for (const entry of readdirSync(dir, { withFileTypes: true })) {
      if (!entry.isDirectory()) continue;
      if (entry.name.startsWith(".") || SKIP_DIRS.has(entry.name)) continue;
      visit(join(dir, entry.name), [...prefix, entry.name]);
    }
  };
  visit(root, []);
  return out;
}

/** The package a finding's file belongs to: its first `depth` directories. */
function packageOf(file: string, depth: number): string {
  const dirs = file.split("/").slice(0, -1);
  return dirs.slice(0, depth).join("/") || ".";
}

function verdictOf(findings: Finding[]): Verdict {
  if (findings.some((f) => f.severity === "fail")) return "FAILS";
  return findings.length > 0 ? "WARNS" : "CLEAN";
}

async function main(argv: string[]): Promise<number> {
  const args = parseArgs(argv);
  if (!args) {
    console.error(USAGE);
    return 2;
  }
  const { checkout, root, json, depth } = args;
  if (!statSync(root, { throwIfNoEntry: false })?.isDirectory()) {
    console.error(`${root} is not a directory\n${USAGE}`);
    return 2;
  }
  // The reader's path after the server's reorganisation (0.28.2), and before.
  if (
    ![
      "packages/server/src/service/core/annotations/annotation_reader.ts",
      "packages/server/src/service/annotation_reader.ts",
    ].some((p) => existsSync(join(checkout, p)))
  ) {
    console.error(`${checkout} is not a Publisher checkout\n${USAGE}`);
    return 2;
  }
  let scanned;
  try {
    scanned = await scan(checkout, root);
  } catch (err) {
    console.error(String(err instanceof Error ? err.message : err));
    return 2;
  }
  const { findings, unparsed } = scanned;

  const byPackage = new Map<string, Finding[]>();
  for (const name of packageDirs(root, depth)) byPackage.set(name, []);
  for (const f of findings) {
    const name = packageOf(f.file, depth);
    byPackage.set(name, [...(byPackage.get(name) ?? []), f]);
  }
  const packages = [...byPackage]
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([name, list]) => ({
      package: name,
      verdict: verdictOf(list),
      findings: list,
    }));
  const byVerdict: Record<Verdict, number> = { FAILS: 0, WARNS: 0, CLEAN: 0 };
  for (const p of packages) byVerdict[p.verdict]++;
  const byCode: Record<
    string,
    { severity: string; findings: number; packages: number }
  > = {};
  for (const p of packages) {
    for (const code of new Set(p.findings.map((f) => f.code))) {
      byCode[code] ??= { severity: "warn", findings: 0, packages: 0 };
      byCode[code].packages++;
    }
    for (const f of p.findings) {
      byCode[f.code].findings++;
      if (f.severity === "fail") byCode[f.code].severity = "fail";
    }
  }
  const codes = Object.keys(byCode).sort();

  if (json) {
    console.log(
      JSON.stringify(
        {
          packages,
          summary: {
            packages: packages.length,
            byVerdict,
            byCode: Object.fromEntries(codes.map((c) => [c, byCode[c]])),
            unparsedFiles: unparsed,
          },
        },
        null,
        2,
      ),
    );
  } else {
    for (const p of packages) {
      console.log(`${p.verdict.padEnd(5)}  ${p.package}`);
      for (const f of p.findings) {
        console.log(
          `         ${f.file}:${f.line}  ${f.code}${f.severity === "warn" ? " (warning)" : ""}  ${f.message}`,
        );
      }
    }
    console.log(
      `\n${packages.length} packages: ${byVerdict.FAILS} FAILS, ${byVerdict.WARNS} WARNS, ${byVerdict.CLEAN} CLEAN`,
    );
    for (const code of codes) {
      const { severity, findings: n, packages: pkgs } = byCode[code];
      console.log(
        `  ${code.padEnd(28)} ${severity === "warn" ? "warns" : "fails"}  ${n} findings in ${pkgs} packages`,
      );
    }
    if (unparsed > 0) {
      console.log(
        `${unparsed} files did not parse and were skipped by the parse-tree scanners; such a file fails the load as a compile error.`,
      );
    }
  }
  return byVerdict.FAILS > 0 ? 1 : 0;
}

process.exit(await main(process.argv.slice(2)));
