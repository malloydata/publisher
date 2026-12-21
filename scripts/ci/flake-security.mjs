// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Which specs the flake quarantine must never list, and which it lists only
// with a security review. Two tiers:
//
// Refused (securityReason): a flaky security test stays blocking and is fixed
// first. quarantine.mjs refuses a list holding one, and flake.mjs comments
// instead of opening a quarantine PR. A spec is refused when
//   1. it is under SECURITY_TEST_PATHS, the server's security test suites;
//   2. it lies under a security path (a listed directory, or a listed file);
//   3. it sits next to a listed file and is named for it (`redaction.spec.ts`,
//      `redaction.unit.spec.ts` or `redaction_x.spec.ts` beside `redaction.ts`);
//   4. its path holds one of SECURITY_KEYWORDS (`authorize_gate_walk`,
//      `plain_given_gate`). Paths only: describe and test names are not read.
//
// Backstop (backstopReason): a spec that directly imports a security-path
// module, other than the HUB_MODULES nearly every spec imports, is
// quarantined only with a `Security-review: approved` line from a security
// reviewer on the quarantine PR. quarantine-review.mjs enforces it in the
// Release check, at merge time too. The import scan is static: relative
// `import`, `export … from`, `import()` and `require()` specifiers, one hop.
//
// Paths are from the repository root, a trailing slash marking a directory
// that covers everything under it.

import { existsSync, readFileSync } from "node:fs";
import { join, posix } from "node:path";
import { SECURITY_PATHS as CONFIRMED_SECURITY_PATHS } from "../release/security-paths.mjs";

/**
 * The security paths: the one list, scripts/release/security-paths.mjs
 * (confirmed paths only), from the repository root without its leading
 * slash, a trailing slash marking a directory.
 */
export const SECURITY_PATHS = CONFIRMED_SECURITY_PATHS.map((p) => p.replace(/^\//, ""));

/** The server's security test suites, which are never quarantined. */
export const SECURITY_TEST_PATHS = [
  "packages/server/tests/integration/authorize/",
  "packages/server/tests/integration/connection_secrets/",
  "packages/server/tests/integration/import_confinement/",
  "packages/server/tests/integration/query_givens/query_givens_authorize.integration.spec.ts",
  "packages/server/tests/integration/statement_usage/storage_read_access_record.integration.spec.ts",
  "packages/server/tests/component/authorize/",
  "packages/server/tests/component/duckdb_author_sql_lockdown.component.spec.ts",
  "packages/server/tests/component/givens.component.spec.ts",
  "packages/server/tests/component/r4/served_copy_base_givens_adversarial.component.spec.ts",
];

/** Path fragments that mark a spec as a security test: the one list. */
export const SECURITY_KEYWORDS = [
  "authoriz",
  "governance",
  "given",
  "redact",
  "secret",
  "credential",
  "impersonation",
  "lockdown",
  "sandbox",
  "path_safety",
  "traversal",
  "confinement",
  "access_record",
  "access_filter",
  "row_level",
  "rate_limit",
  "frame_ancestors",
  "host_origin",
  "role_guard",
  "bypass",
  "mcp_config",
  "package_scope",
];

/**
 * Security-path modules so widely imported that importing one says nothing
 * about the spec: they do not trigger the backstop.
 */
export const HUB_MODULES = [
  "packages/server/src/errors.ts",
  "packages/server/src/logger.ts",
  "packages/server/src/telemetry.ts",
  "packages/server/src/config.ts",
  "packages/server/src/service/environment/environment.ts",
  "packages/server/src/service/governance/access_record",
];

/** The listed path that covers `repoPath`, or null. */
export function coveringPath(repoPath, paths = SECURITY_PATHS) {
  for (const p of paths) {
    if (p.endsWith("/") ? repoPath.startsWith(p) : repoPath === p) return p;
  }
  return null;
}

/** The listed file this spec is named for, beside it, or null. */
function specFor(repoPath, paths) {
  const dir = posix.dirname(repoPath);
  const base = posix.basename(repoPath);
  for (const p of paths) {
    if (p.endsWith("/") || posix.dirname(p) !== dir) continue;
    const stem = posix.basename(p).replace(/\.[^.]+$/, "");
    if (base.startsWith(`${stem}.`) || base.startsWith(`${stem}_`)) return p;
  }
  return null;
}

const SPECIFIER =
  /(?:\bfrom\s*|\bimport\s*\(?\s*|\brequire\s*\(\s*)["'](\.{1,2}\/[^"']+)["']/g;
const EXTENSIONS = ["", ".ts", ".tsx", ".js", ".mjs", "/index.ts", "/index.js"];

/** The repository paths a spec's relative imports resolve to (one hop). */
export function importsOf(repoPath, root) {
  const text = readFileSync(join(root, repoPath), "utf8");
  const found = new Set();
  for (const m of text.matchAll(SPECIFIER)) {
    const target = posix.normalize(posix.join(posix.dirname(repoPath), m[1]));
    // A directory import names the directory, which a listed one may cover.
    found.add(target);
    for (const candidate of [target, target.replace(/\.js$/, "")]) {
      const hit = EXTENSIONS.map((ext) => candidate + ext).find((p) =>
        existsSync(join(root, p)),
      );
      if (hit) {
        found.add(hit);
        break;
      }
    }
  }
  return [...found];
}

/**
 * Why `repoPath` (a spec, from the repository root) is a security test that
 * is never quarantined, or null.
 */
export function securityReason(
  repoPath,
  paths = SECURITY_PATHS,
  testPaths = SECURITY_TEST_PATHS,
  keywords = SECURITY_KEYWORDS,
) {
  const suite = coveringPath(repoPath, testPaths);
  if (suite) return `under the security test path ${suite}`;
  const covered = coveringPath(repoPath, paths);
  if (covered) return `on the security path ${covered}`;
  const named = specFor(repoPath, paths);
  if (named) return `the spec for the security path ${named}`;
  const lower = repoPath.toLowerCase();
  const keyword = keywords.find((k) => lower.includes(k));
  if (keyword) return `its path holds the security keyword "${keyword}"`;
  return null;
}

/** Whether an imported path is one of the HUB_MODULES (with or without extension). */
function isHub(imported) {
  return HUB_MODULES.some(
    (hub) =>
      imported === hub ||
      imported.replace(/\.(ts|tsx|js|mjs)$/, "") ===
        hub.replace(/\.(ts|tsx|js|mjs)$/, ""),
  );
}

/**
 * Why a spec that is not refused still needs a security review to be
 * quarantined: the security-path module it imports directly, other than a
 * hub. Null when it needs none. `root` is the repository root.
 */
export function backstopReason(repoPath, root, paths = SECURITY_PATHS) {
  if (!existsSync(join(root, repoPath))) return null;
  for (const imported of importsOf(repoPath, root)) {
    if (isHub(imported)) continue;
    const hit = coveringPath(imported, paths);
    if (hit) return `imports ${imported}, on the security path ${hit}`;
  }
  return null;
}
