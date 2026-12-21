// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The security-sensitive paths: the one list that the merge guard
// (merge-when-green.mjs, for a PR into a release/<minor> branch), the review
// tier (review-tier.mjs), the standing reviews (standing-review.mjs) and the
// minor's surface report read. docs/release-process.md, "Security paths", is
// the prose.
//
// Confirmed by the maintainer 2026-12-20. Additions follow the 24-hour default
// rule (process-decisions.md); the factory gate's own files were added under
// it the same day.
//
// A PR into release/<minor> that touches one of these is high tier and needs
// a passing agent security review at its head
// (.claude/skills/security-review/SKILL.md), on top of the ordinary
// independent review; there is no per-PR human gate.
//
// Patterns are CODEOWNERS-style globs (codeowners.mjs `patternToRegex`):
// a leading slash anchors at the repository root, a trailing slash is a
// directory and covers everything under it, and a file matches exactly.
// security-paths.spec.ts (in test:drift) fails an entry that names nothing in
// the tree, so a rename fails CI rather than silently dropping coverage.

export const SECURITY_PATHS = [
  // Access control
  "/packages/server/src/service/governance/", // gates, givens, carries, access record
  "/packages/server/src/service/query/query_execution.ts", // only place a caller query becomes SQL
  "/packages/server/src/service/query/model_serving.ts", // pinned SQL site for served queries
  "/packages/server/src/service/compile/compile_source.ts", // SQL site; applies the published surface
  "/packages/server/src/service/compile/request_overlay.ts", // merges caller text into the model
  "/packages/server/src/service/package/model.ts", // builds the QueryGovernor
  "/packages/server/src/service/package/join_bypass.ts", // join gate bypass
  "/packages/server/src/service/model/ir/", // the one compiled-IR reader that gates depend on
  "/packages/server/src/service/materialization/serve/read_admission.ts", // stored-table read admission
  "/packages/server/src/service/materialization/serve/rollup_gates.ts", // gates on rollup serving
  "/packages/server/src/service/materialization/plan/access_closure.ts", // gate closure when building tables
  "/packages/server/src/retrieval/search/authorize.ts", // filters what discovery shows
  "/packages/server/src/usecases/query.ts", // query use case that takes givens
  "/packages/server/src/usecases/run_model_query.ts", // model query use case that takes givens
  // Givens from requests
  "/packages/server/src/routes/role_guard.ts", // role guard
  "/packages/server/src/routes/host_origin_guard.ts", // host and origin check
  "/packages/server/src/routes/authorize_bypass_header.ts", // audited authorize bypass header
  "/packages/server/src/routes/api.ts", // givensParam and body givens
  "/packages/server/src/mcp/tools/execute_query_tool.ts", // MCP givens input
  "/packages/server/src/mcp/register_tool.ts", // masks given values (VALUE_BEARING_KEYS)
  "/packages/server/src/routes/admin.ts", // admin API with its own host check
  // Redaction
  "/packages/server/src/redaction.ts", // secret and location redaction
  "/packages/server/src/logger.ts", // maskedForLog and redactSensitive
  "/packages/server/src/telemetry.ts", // withSpan records exception messages
  "/packages/server/src/otel_url_redaction.ts", // URL redaction in span attributes
  "/packages/server/src/boot/instrumentation.ts", // sets up tracing
  "/packages/server/src/errors.ts", // whether internal error text leaks
  // Secrets
  "/packages/server/src/settings/", // settings and external.ts referencedVariable
  "/packages/server/src/config.ts", // expands ${VAR}; holds frozenConfig
  "/packages/server/src/storage/secrets.ts", // secret ciphertext store
  "/packages/server/src/service/connections/connection_public_view.ts", // strips credentials from responses
  "/packages/server/src/service/connections/secret_free_digest.ts", // digest without secrets
  "/packages/server/src/service/connections/cloud_storage_secret.ts", // cloud storage credentials
  "/packages/server/src/service/connections/google_credentials.ts", // Google credentials
  "/packages/server/src/service/connections/gcp_impersonation.ts", // GCP impersonation credentials
  "/packages/server/src/service/connections/types/", // per-driver credentials
  "/packages/server/src/retrieval/llm/credential_file.ts", // LLM API keys
  // Path traversal and sandbox
  "/packages/server/src/path_safety.ts", // central path containment
  "/packages/server/src/routes/data_apps.ts", // serves package public/
  "/packages/server/src/routes/spa.ts", // static file serving
  "/packages/server/src/routes/spa_fallback.ts", // static file serving
  "/packages/server/src/service/duckdb/duckdb_lockdown.ts", // sandbox options and statement lockdown
  "/packages/server/src/service/package_sources/", // fetch, unzip, SSRF boundary
  "/packages/server/src/controller/package.controller.ts", // publish or patch a location
  "/packages/server/src/service/versions/version_service.ts", // package versions and their files
  // Report write
  "/packages/server/src/routes/report_write.ts", // PUT models route
  "/packages/server/src/controller/report.controller.ts", // expectedHash check and frozenConfig
  "/packages/server/src/service/environment/environment.ts", // keeps model writes in the package
  // CI and release
  "/.github/workflows/", // whole directory is the boundary
  "/.github/actions/", // composite actions used by workflows
  "/.github/CODEOWNERS", // owner-approval rules
  "/scripts/release/merge-when-green.mjs", // merges PRs
  "/scripts/release/train.mjs", // merge train
  "/scripts/release/statuses.mjs", // requires marks from a named creator
  "/scripts/release/gate-reuse.mjs", // marks a commit from an earlier gate run
  "/scripts/release/check.mjs", // the Release check
  "/scripts/release/release-candidate.mjs", // has --skip-gates
  "/scripts/release/publish-npm.mjs", // npm publish
  "/scripts/release/canary.mjs", // canary npm and Docker publish
  "/scripts/release/tag-image.sh", // points tags at a signed image
  "/scripts/release/verify-image.sh", // verifies the image signature
  "/scripts/release/set-latest.mjs", // moves the latest names
  "/scripts/release/forward.mjs", // whether floating tags may move
  "/scripts/release/github.mjs", // token-bearing GitHub calls
  "/scripts/ci/docs-only.mjs", // can skip tests
  "/scripts/ci/test-gate.mjs", // test gate
  "/scripts/ci/quarantine.mjs", // flake quarantine
  "/scripts/ci/red-run-issue.mjs", // writes issues from workflow_run
  "/Dockerfile", // release image
  "/.trivyignore.yaml", // accepted scan findings
  "/SECURITY.md", // security policy
  "/docs/security-posture.md", // security posture
  "/docker/Dockerfile.ci", // CI image
  // Migrations
  "/packages/server/src/storage/migrations/", // schema, checksums, 0028 secrets
  // Other boundaries
  "/packages/server/src/mcp/package_scope.ts", // MCP package scope
  "/packages/server/src/routes/mcp.ts", // MCP CORS and package-scope URL
  "/packages/server/src/routes/main_app.ts", // CORS and middleware order
  "/packages/server/src/routes/rate_limit.ts", // rate limits
  "/packages/server/src/routes/frame_ancestors.ts", // clickjacking policy
  "/packages/server/src/boot/main_server.ts", // bind hosts for main, MCP, admin
  "/packages/server/src/boot/mcp_config.ts", // MCP host resolution
  "/packages/server/src/boot/admin_server.ts", // admin listener
  // Factory gate: the scripts, rules and briefs that decide what merges.
  "/scripts/release/review-tier.mjs", // sets the review depth and the checks
  "/scripts/release/security-paths.mjs", // this list
  "/scripts/release/codeowners.mjs", // matches CODEOWNERS and these patterns
  "/scripts/release/branch-watch.mjs", // holds, bisects and reverts
  "/scripts/release/ledger.mjs", // the release run's record
  "/REVIEW.md", // the review checklist
  "/.claude/skills/pr-review/", // the independent reviewer's brief
  "/.claude/skills/release-run/", // the coordinator's brief
  "/docs/release-process.md", // the rules the gate enforces
  "/scripts/release/markers.mjs", // every comment and branch name the gate reads
  "/scripts/release/required-checks.mjs", // which checks a merge needs
  "/scripts/release/identities.mjs", // which accounts may post markers
  "/scripts/release/agent-identities.json", // the agent identities it reads
  "/scripts/release/app-token.mjs", // mints the agents' App tokens
  "/scripts/ci/flake.mjs", // records flakes and opens quarantines
  "/scripts/ci/flake-security.mjs", // which flakes may not be quarantined unreviewed
  "/scripts/ci/quarantine-review.mjs", // who may approve a quarantine
  "/.claude/skills/security-review/", // the security reviewer's brief
  "/scripts/release/landing-report.mjs", // what the maintainer reads at landing
  "/scripts/release/sync-release-branch.mjs", // merges main into a release branch
  "/scripts/release/renumber-migrations.mjs", // rewrites migrations on a sync
];

/**
 * Factory gate paths whose files land in a PR not yet merged. They count as
 * security paths now; the drift spec does not require them to exist. Move
 * each one to SECURITY_PATHS when its file lands. Empty while none is pending.
 */
export const PENDING_SECURITY_PATHS = [];

/**
 * The patterns another copy of this file lists (a release branch's, read from
 * git): each quoted entry beginning with "/" on a line of its own. The text is
 * parsed, never run. The gate unions them with this checkout's list, so a
 * file main renamed after the branch was cut keeps its old name's coverage on
 * that branch (docs/release-process.md, "Where the gate scripts run").
 */
export function listedPaths(text) {
  return [...String(text ?? "").matchAll(/^\s*"(\/[^"]+)",/gm)].map((m) => m[1]);
}

/** Every security path: the confirmed list and the pending gate files. */
export const ALL_SECURITY_PATHS = [
  ...SECURITY_PATHS,
  ...PENDING_SECURITY_PATHS,
];
