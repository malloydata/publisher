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

// TODO(#2912): import security-paths.mjs (scripts/release/security-paths.mjs)
// once #2912 lands it, and delete this copy. Copied verbatim from the list the
// maintainer confirmed on 2026-12-20; one path per line, `#` starts a comment.
export const SECURITY_PATHS_TEXT = `
# Confirmed by the maintainer 2026-12-20 (all entries, uncertain ones included).
# Access control
packages/server/src/service/governance/  # gates, givens, carries, access record
packages/server/src/service/query/query_execution.ts  # only place a caller query becomes SQL
packages/server/src/service/query/model_serving.ts  # pinned SQL site for served queries
packages/server/src/service/compile/compile_source.ts  # SQL site; applies the published surface
packages/server/src/service/compile/request_overlay.ts  # merges caller text into the model
packages/server/src/service/package/model.ts  # builds the QueryGovernor
packages/server/src/service/package/join_bypass.ts  # join gate bypass
packages/server/src/service/model/ir/  # the one compiled-IR reader that gates depend on
packages/server/src/service/materialization/serve/read_admission.ts  # stored-table read admission
packages/server/src/service/materialization/serve/rollup_gates.ts  # gates on rollup serving
packages/server/src/service/materialization/plan/access_closure.ts  # gate closure when building tables
packages/server/src/retrieval/search/authorize.ts  # filters what discovery shows
packages/server/src/usecases/query.ts  # query use case that takes givens
packages/server/src/usecases/run_model_query.ts  # model query use case that takes givens
# Givens from requests
packages/server/src/routes/role_guard.ts  # role guard
packages/server/src/routes/host_origin_guard.ts  # host and origin check
packages/server/src/routes/authorize_bypass_header.ts  # audited authorize bypass header
packages/server/src/routes/api.ts  # givensParam and body givens
packages/server/src/mcp/tools/execute_query_tool.ts  # MCP givens input
packages/server/src/mcp/register_tool.ts  # masks given values (VALUE_BEARING_KEYS)
packages/server/src/routes/admin.ts  # admin API with its own host check
# Redaction
packages/server/src/redaction.ts  # secret and location redaction
packages/server/src/logger.ts  # maskedForLog and redactSensitive
packages/server/src/telemetry.ts  # withSpan records exception messages
packages/server/src/otel_url_redaction.ts  # URL redaction in span attributes
packages/server/src/boot/instrumentation.ts  # sets up tracing
packages/server/src/errors.ts  # whether internal error text leaks
# Secrets
packages/server/src/settings/  # settings and external.ts referencedVariable
packages/server/src/config.ts  # expands \${VAR}; holds frozenConfig
packages/server/src/storage/secrets.ts  # secret ciphertext store
packages/server/src/service/connections/connection_public_view.ts  # strips credentials from responses
packages/server/src/service/connections/secret_free_digest.ts  # digest without secrets
packages/server/src/service/connections/cloud_storage_secret.ts  # cloud storage credentials
packages/server/src/service/connections/google_credentials.ts  # Google credentials
packages/server/src/service/connections/gcp_impersonation.ts  # GCP impersonation credentials
packages/server/src/service/connections/types/  # per-driver credentials
packages/server/src/retrieval/llm/credential_file.ts  # LLM API keys
# Path traversal and sandbox
packages/server/src/path_safety.ts  # central path containment
packages/server/src/routes/data_apps.ts  # serves package public/
packages/server/src/routes/spa.ts  # static file serving
packages/server/src/routes/spa_fallback.ts  # static file serving
packages/server/src/service/duckdb/duckdb_lockdown.ts  # sandbox options and statement lockdown
packages/server/src/service/package_sources/  # fetch, unzip, SSRF boundary
packages/server/src/controller/package.controller.ts  # publish or patch a location
packages/server/src/service/versions/version_service.ts  # package versions and their files
# Report write
packages/server/src/routes/report_write.ts  # PUT models route
packages/server/src/controller/report.controller.ts  # expectedHash check and frozenConfig
packages/server/src/service/environment/environment.ts  # keeps model writes in the package
# CI and release
.github/workflows/  # whole directory is the boundary
.github/actions/  # composite actions used by workflows
.github/CODEOWNERS  # owner-approval rules
scripts/release/merge-when-green.mjs  # merges PRs
scripts/release/train.mjs  # merge train
scripts/release/statuses.mjs  # requires marks from a named creator
scripts/release/gate-reuse.mjs  # marks a commit from an earlier gate run
scripts/release/check.mjs  # the Release check
scripts/release/release-candidate.mjs  # has --skip-gates
scripts/release/publish-npm.mjs  # npm publish
scripts/release/canary.mjs  # canary npm and Docker publish
scripts/release/tag-image.sh  # points tags at a signed image
scripts/release/verify-image.sh  # verifies the image signature
scripts/release/set-latest.mjs  # moves the latest names
scripts/release/forward.mjs  # whether floating tags may move
scripts/release/github.mjs  # token-bearing GitHub calls
scripts/ci/docs-only.mjs  # can skip tests
scripts/ci/test-gate.mjs  # test gate
scripts/ci/quarantine.mjs  # flake quarantine
Dockerfile  # release image
.trivyignore.yaml  # accepted scan findings
SECURITY.md  # security policy
docs/security-posture.md  # security posture
docker/Dockerfile.ci  # CI image
# Migrations
packages/server/src/storage/migrations/  # schema, checksums, 0028 secrets
# Other boundaries
packages/server/src/mcp/package_scope.ts  # MCP package scope
packages/server/src/routes/mcp.ts  # MCP CORS and package-scope URL
packages/server/src/routes/main_app.ts  # CORS and middleware order
packages/server/src/routes/rate_limit.ts  # rate limits
packages/server/src/routes/frame_ancestors.ts  # clickjacking policy
packages/server/src/boot/main_server.ts  # bind hosts for main, MCP, admin
packages/server/src/boot/mcp_config.ts  # MCP host resolution
packages/server/src/boot/admin_server.ts  # admin listener
`;

/** The security paths, parsed from SECURITY_PATHS_TEXT. */
export const SECURITY_PATHS = SECURITY_PATHS_TEXT.split("\n")
  .map((line) => line.replace(/#.*$/, "").trim())
  .filter(Boolean);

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
