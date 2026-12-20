// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The flake quarantine: server spec files listed in
// packages/server/tests/quarantine.json run in a job of their own that reports
// but never fails required CI, until the entry's expiry. .github/workflows/
// CONTEXT.md (Flake quarantine) has the rule; scripts/ci/flake.mjs adds an
// entry on a flake's second sighting and removes it with the fix.
//
// One entry per file: {path, issues: [{issue, test}], owner, quarantinedAt,
// expiresAt}: the spec file relative to packages/server (normalised, and
// matching the tree case-sensitively), each flaky test in it with its
// `ci:flake` issue, who fixes them, and two UTC dates (YYYY-MM-DD) at most 7
// days apart.
// From `expiresAt` on, the entry is expired: the required runs no longer skip
// the file, so it blocks again, and quarantine-drift.spec.ts fails the drift
// tier naming the issues until the entry is removed. A security test
// (flake-security.mjs) is never listed: the list is refused as malformed.
//
//   bun scripts/ci/quarantine.mjs ignore-args
//     `--path-ignore-patterns=<path>` for each listed file still in force,
//     for the required runs, which then skip them.
//   bun scripts/ci/quarantine.mjs files <unit|component|integration>
//     `./<path>` for each listed file in force in that suite.
//   bun scripts/ci/quarantine.mjs run <unit|component|integration>
//     Runs that suite's listed files with the suite's own flags, in
//     packages/server, and exits with bun's status (0 when none is listed).
//
// `ignore-args` and `files` print one space-separated line, empty when nothing
// is listed, so a workflow can splice it into a command unquoted. The paths are
// checked to be safe for that. A malformed list exits non-zero, which fails the required
// jobs: a broken list must not quietly skip tests or run none.

import { spawnSync } from "node:child_process";
import { readdirSync, readFileSync } from "node:fs";
import { dirname, join, posix } from "node:path";
import { fileURLToPath } from "node:url";
import { securityReason } from "./flake-security.mjs";

const SERVER_DIR = join(
  dirname(fileURLToPath(import.meta.url)),
  "..",
  "..",
  "packages",
  "server",
);
export const QUARANTINE_FILE = join(SERVER_DIR, "tests", "quarantine.json");

/** Each suite's spec roots, as the packages/server test scripts pass them. */
export const SUITES = {
  unit: ["src/"],
  component: ["tests/component/", "tests/conformance/"],
  integration: ["tests/integration/"],
};

/** Each suite's flags, as its packages/server test script passes them: keep in step with test:unit, test:component and test:integration in packages/server/package.json. */
const SUITE_FLAGS = {
  unit: ["--timeout", "100000", "--serial"],
  component: ["--timeout", "200000"],
  integration: ["--timeout", "200000", "--max-workers=1", "--serial"],
};

const SAFE_PATH = /^(src|tests)\/[A-Za-z0-9_./-]+\.spec\.tsx?$/;
const DATE = /^\d{4}-\d{2}-\d{2}$/;
const DAY_MS = 24 * 60 * 60 * 1000;

/** The longest a test may stay quarantined, in days. */
export const MAX_QUARANTINE_DAYS = 7;

/** Whether `rel` names a file under `dir` with exactly that case, segment by segment. */
export function existsExactly(dir, rel) {
  let here = dir;
  for (const segment of rel.split("/")) {
    let names;
    try {
      names = readdirSync(here);
    } catch {
      return false;
    }
    if (!names.includes(segment)) return false;
    here = join(here, segment);
  }
  return true;
}

/** Why `path` is not a plain, normalised relative path, or null. */
export function normalisedProblem(path) {
  if (
    typeof path !== "string" ||
    !/^[A-Za-z0-9_./-]+$/.test(path) ||
    posix.normalize(path) !== path ||
    path.startsWith("/") ||
    path.includes("//") ||
    path.split("/").some((seg) => seg === "." || seg === "..")
  )
    return "must be a normalised relative path: no `.`, `..` or `//` segment, no leading `/`, and only letters, digits, `_`, `.`, `/` and `-`";
  return null;
}

/** Why `path` (relative to packages/server) is not a plain, normalised spec path, or null. */
export function pathProblem(path) {
  const problem = normalisedProblem(path);
  if (problem) return problem;
  if (!SAFE_PATH.test(path))
    return "must be a spec file under src/ or tests/, relative to packages/server";
  return null;
}

/** Today's UTC date as YYYY-MM-DD, or `days` later. */
export function utcDate(now = new Date(), days = 0) {
  return new Date(now.getTime() + days * DAY_MS).toISOString().slice(0, 10);
}

/** Whether an entry's quarantine has ended: today is on or after `expiresAt`. */
export function isExpired(entry, now = new Date()) {
  return utcDate(now) >= entry.expiresAt;
}

/** The entries still in force, which the required runs skip. */
export function inForce(files, now = new Date()) {
  return files.filter((f) => !isExpired(f, now));
}

/** The validated entries of a quarantine list. Throws on a malformed one. */
export function readQuarantine(path = QUARANTINE_FILE, serverDir = SERVER_DIR) {
  const doc = JSON.parse(readFileSync(path, "utf8"));
  if (!Array.isArray(doc.files))
    throw new Error(`${path}: "files" must be an array`);
  const seen = new Set();
  for (const entry of doc.files) {
    const where = `${path}: ${JSON.stringify(entry)}`;
    const problem = pathProblem(entry?.path);
    if (problem) throw new Error(`${where}: "path" ${problem}`);
    if (
      !Object.values(SUITES)
        .flat()
        .some((root) => entry.path.startsWith(root))
    ) {
      throw new Error(
        `${where}: "path" is in no server suite (${Object.values(SUITES).flat().join(", ")})`,
      );
    }
    if (!existsExactly(serverDir, entry.path))
      throw new Error(`${where}: no such file (names match case-sensitively)`);
    if (
      !Array.isArray(entry.issues) ||
      entry.issues.length === 0 ||
      entry.issues.some(
        (i) =>
          !Number.isInteger(i?.issue) ||
          i.issue <= 0 ||
          typeof i.test !== "string" ||
          !i.test.trim(),
      ) ||
      new Set(entry.issues.map((i) => i.issue)).size !== entry.issues.length
    ) {
      throw new Error(
        `${where}: "issues" must list each flaky test's {issue, test}, once per issue`,
      );
    }
    if (typeof entry.owner !== "string" || !entry.owner.trim()) {
      throw new Error(`${where}: "owner" must name who fixes it`);
    }
    for (const key of ["quarantinedAt", "expiresAt"]) {
      if (
        typeof entry[key] !== "string" ||
        !DATE.test(entry[key]) ||
        Number.isNaN(Date.parse(entry[key]))
      ) {
        throw new Error(`${where}: "${key}" must be a date, YYYY-MM-DD`);
      }
    }
    const days =
      (Date.parse(entry.expiresAt) - Date.parse(entry.quarantinedAt)) / DAY_MS;
    if (days <= 0 || days > MAX_QUARANTINE_DAYS) {
      throw new Error(
        `${where}: "expiresAt" must be 1 to ${MAX_QUARANTINE_DAYS} days after "quarantinedAt"`,
      );
    }
    const security = securityReason(
      `packages/server/${entry.path}`,
      join(serverDir, "..", ".."),
    );
    if (security) {
      throw new Error(
        `${where}: ${security}; a flaky security test stays blocking and is fixed first`,
      );
    }
    if (seen.has(entry.path)) throw new Error(`${where}: listed twice`);
    seen.add(entry.path);
  }
  return doc.files;
}

/** `#1, #2`: an entry's issues. */
export function issueRefs(entry) {
  return entry.issues.map((i) => `#${i.issue}`).join(", ");
}

export function ignoreArgs(files) {
  return files.map((f) => `--path-ignore-patterns=${f.path}`).join(" ");
}

export function suiteFiles(files, suite) {
  const roots = SUITES[suite];
  if (!roots)
    throw new Error(
      `unknown suite "${suite}": one of ${Object.keys(SUITES).join(", ")}`,
    );
  return files
    .filter((f) => roots.some((root) => f.path.startsWith(root)))
    .map((f) => `./${f.path}`)
    .join(" ");
}

/** Runs one suite's quarantined files; returns bun's exit status. */
function runSuite(files, suite) {
  const paths = suiteFiles(files, suite);
  if (!paths) return 0;
  const args = ["test", ...SUITE_FLAGS[suite], ...paths.split(" ")];
  console.log(`bun ${args.join(" ")}`);
  const result = spawnSync("bun", args, { cwd: SERVER_DIR, stdio: "inherit" });
  return result.status ?? 1;
}

if (import.meta.main) {
  const [command, suite] = process.argv.slice(2);
  try {
    const all = readQuarantine();
    for (const f of all.filter((entry) => isExpired(entry))) {
      console.error(
        `quarantine: ${f.path} expired on ${f.expiresAt} (${issueRefs(f)}); it blocks again`,
      );
    }
    const files = inForce(all);
    if (command === "ignore-args") console.log(ignoreArgs(files));
    else if (command === "files") console.log(suiteFiles(files, suite));
    else if (command === "run") process.exitCode = runSuite(files, suite);
    else
      throw new Error(
        "usage: quarantine.mjs ignore-args | files <suite> | run <suite>",
      );
  } catch (err) {
    console.error(`quarantine: ${err.message}`);
    process.exit(1);
  }
}
