// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The flake quarantine: server spec files listed in
// packages/server/tests/quarantine.json run in a job of their own that reports
// but never fails required CI. .github/workflows/CONTEXT.md (Flake quarantine)
// has the rule.
//
//   bun scripts/ci/quarantine.mjs ignore-args
//     `--path-ignore-patterns=<path>` for each listed file, for the required
//     runs, which then skip them.
//   bun scripts/ci/quarantine.mjs files <unit|component|integration>
//     `./<path>` for each listed file in that suite.
//   bun scripts/ci/quarantine.mjs run <unit|component|integration>
//     Runs that suite's listed files with the suite's own flags, in
//     packages/server, and exits with bun's status (0 when none is listed).
//
// `ignore-args` and `files` print one space-separated line, empty when nothing
// is listed, so a workflow can splice it into a command unquoted. The paths are
// checked to be safe for that. A malformed list exits non-zero, which fails the required
// jobs: a broken list must not quietly skip tests or run none.

import { spawnSync } from "node:child_process";
import { existsSync, readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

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

/** The validated entries of a quarantine list. Throws on a malformed one. */
export function readQuarantine(path = QUARANTINE_FILE, serverDir = SERVER_DIR) {
  const doc = JSON.parse(readFileSync(path, "utf8"));
  if (!Array.isArray(doc.files))
    throw new Error(`${path}: "files" must be an array`);
  const seen = new Set();
  for (const entry of doc.files) {
    const where = `${path}: ${JSON.stringify(entry)}`;
    if (
      typeof entry?.path !== "string" ||
      !SAFE_PATH.test(entry.path) ||
      entry.path.includes("..")
    ) {
      throw new Error(
        `${where}: "path" must be a spec file under src/ or tests/, relative to packages/server`,
      );
    }
    if (
      !Object.values(SUITES)
        .flat()
        .some((root) => entry.path.startsWith(root))
    ) {
      throw new Error(
        `${where}: "path" is in no server suite (${Object.values(SUITES).flat().join(", ")})`,
      );
    }
    if (!existsSync(join(serverDir, entry.path)))
      throw new Error(`${where}: no such file`);
    if (!Number.isInteger(entry.issue) || entry.issue <= 0) {
      throw new Error(
        `${where}: "issue" must be the number of the flaky issue that tracks it`,
      );
    }
    if (seen.has(entry.path)) throw new Error(`${where}: listed twice`);
    seen.add(entry.path);
  }
  return doc.files;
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
    const files = readQuarantine();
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
