// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The flake quarantine: server spec files listed in
// packages/server/tests/quarantine.json run in a job of their own that reports
// but never fails required CI, until the entry's expiry. .github/workflows/
// CONTEXT.md (Flake quarantine) has the rule; scripts/ci/flake.mjs adds an
// entry on a flake's second sighting and removes it with the fix.
//
// An entry is {path, test, issue, owner, quarantinedAt, expiresAt}: the spec
// file relative to packages/server, the flaky test's name, its `ci:flake`
// issue, who fixes it, and two UTC dates (YYYY-MM-DD) at most 7 days apart.
// From `expiresAt` on, the entry is expired: the required runs no longer skip
// the file, so it blocks again, and quarantine-drift.spec.ts fails the drift
// tier naming the issue until the entry is removed. A spec on a security path
// is never listed: the list is refused as malformed.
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
const DATE = /^\d{4}-\d{2}-\d{2}$/;
const DAY_MS = 24 * 60 * 60 * 1000;

/** The longest a test may stay quarantined, in days. */
export const MAX_QUARANTINE_DAYS = 7;

// TODO(#2912): import SECURITY_PATHS (and its glob matcher) from
// scripts/release/security-paths.mjs once #2912 lands it, and delete this
// copy. Until then this is the one list the quarantine reads; it mirrors
// #2912's server entries. CODEOWNERS-style globs: a leading slash anchors at
// the repository root, a trailing slash covers a directory, `*` stays within
// one directory.
export const SECURITY_PATHS = [
  // Listener auth and the trust boundary.
  "/packages/server/src/boot/admin_server.ts",
  "/packages/server/src/boot/listen.ts",
  "/packages/server/src/routes/admin.ts",
  "/packages/server/src/routes/host_origin_guard.ts",
  "/packages/server/src/routes/role_guard.ts",
  "/packages/server/src/routes/authorize_bypass_header.ts",
  "/packages/server/src/routes/frame_ancestors.ts",
  // Governance: #(authorize), #(access_filter), givens, #(secure), #(carries),
  // classification, gates, the access record, and their annotation readers.
  "/packages/server/src/service/governance/",
  "/packages/server/src/service/core/annotations/",
  "/packages/server/src/service/model/annotation_*.ts",
  "/packages/server/src/retrieval/search/authorize.ts",
  // Secrets, credentials and redaction.
  "/packages/server/src/storage/secrets.ts",
  "/packages/server/src/storage/migrations/*secret*",
  "/packages/server/src/service/connections/cloud_storage_secret.ts",
  "/packages/server/src/service/connections/google_credentials.ts",
  "/packages/server/src/service/connections/gcp_impersonation.ts",
  "/packages/server/src/service/connections/secret_free_digest.ts",
  "/packages/server/src/service/connections/connection_public_view.ts",
  "/packages/server/src/retrieval/llm/credential_file.ts",
  "/packages/server/src/settings/registry/access.ts",
  "/packages/server/src/redaction.ts",
  "/packages/server/src/otel_url_redaction.ts",
];

function globToRegex(pattern) {
  const anchored = pattern.startsWith("/");
  const body = (anchored ? pattern.slice(1) : pattern)
    .replace(/[.+?^${}()|[\]\\]/g, "\\$&")
    .replace(/\*/g, "[^/]*");
  const tail = pattern.endsWith("/") ? ".*" : "(/.*)?";
  return new RegExp(`^${anchored ? "" : "(.*/)?"}${body}${tail}$`);
}

/**
 * The security-path pattern a spec falls under, or null. `repoPath` is the
 * spec's path from the repository root. A spec counts when it lies on a
 * security path, or when the file it tests (the same name without `.spec`)
 * does: `redaction.spec.ts` covers `redaction.ts`.
 */
export function securityPathOf(repoPath, patterns = SECURITY_PATHS) {
  const subject = repoPath.replace(/\.spec(\.tsx?)$/, "$1");
  for (const pattern of patterns) {
    const re = globToRegex(pattern);
    if (re.test(repoPath) || re.test(subject)) return pattern;
  }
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
    if (typeof entry.test !== "string" || !entry.test.trim()) {
      throw new Error(`${where}: "test" must name the flaky test`);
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
    const security = securityPathOf(`packages/server/${entry.path}`);
    if (security) {
      throw new Error(
        `${where}: on the security path ${security}; a flaky security test stays blocking and is fixed first`,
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
    const all = readQuarantine();
    for (const f of all.filter((entry) => isExpired(entry))) {
      console.error(
        `quarantine: ${f.path} expired on ${f.expiresAt} (#${f.issue}); it blocks again`,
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
