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
// Patterns are CODEOWNERS-style globs (merge-when-green.mjs `patternToRegex`):
// a leading slash anchors at the repository root, a trailing slash is a
// directory and covers everything under it, and a file matches exactly.
// security-paths.spec.ts (in test:drift) fails an entry that names nothing in
// the tree, so a rename fails CI rather than silently dropping coverage.

export const SECURITY_PATHS = [
  // Access control
  "/packages/server/src/service/governance/", // gates, givens, carries, access record
  "/packages/server/src/service/query/query_execution.ts", // only place a caller query becomes SQL
  "/packages/server/src/service/query/model_query_request.ts", // the flags that skip #(authorize), filters and the surface
  "/packages/server/src/service/core/query_text.ts", // names the sources a caller's text reads, for the gates
  "/packages/server/src/service/core/malloy_lexer_core.ts", // the lexer that reading is built on
  "/packages/server/src/service/core/package_manifest.ts", // whether a package limits what a query may reach
  "/packages/server/src/service/model/published_surface.ts", // which names a caller may reach
  "/packages/server/src/service/model/model_policy.ts", // the query boundary a model enforces
  "/packages/server/src/service/model/model_load_checks.ts", // runs the load checks that refuse a model, the gates' included
  "/packages/server/src/service/model/rule_in_text.ts", // catches an access rule lost inside another note
  "/packages/server/src/service/query/model_serving.ts", // pinned SQL site for served queries
  "/packages/server/src/service/compile/compile_source.ts", // SQL site; applies the published surface
  "/packages/server/src/service/compile/compile_document.ts", // authorizes a document cell by cell and tile by tile
  "/packages/server/src/service/compile/compile_restriction.ts", // what a caller's compile text may contain
  "/packages/server/src/service/compile/request_overlay.ts", // merges caller text into the model
  "/packages/server/src/service/package/model.ts", // builds the QueryGovernor
  "/packages/server/src/service/package/join_bypass.ts", // join gate bypass
  "/packages/server/src/service/model/ir/", // the one compiled-IR reader that gates depend on
  "/packages/server/src/service/materialization/serve/read_admission.ts", // stored-table read admission
  "/packages/server/src/service/materialization/serve/rollup_gates.ts", // gates on rollup serving
  "/packages/server/src/service/materialization/plan/access_closure.ts", // gate closure when building tables
  "/packages/server/src/service/materialization/plan/rollup_plan.ts", // plans what a rollup answers
  "/packages/server/src/service/materialization/plan/materialize_plan.ts", // plans what a stored table holds
  "/packages/server/src/service/extracts/extract_scan.ts", // reads what an extract declares
  "/packages/server/src/service/extracts/extract_binding.ts", // binds what an extract's readers read
  "/packages/server/src/retrieval/search/authorize.ts", // filters what discovery shows
  "/packages/server/src/usecases/query.ts", // query use case that takes givens
  "/packages/server/src/usecases/run_model_query.ts", // model query use case that takes givens
  "/packages/server/src/service/materialization/domain/gate_policy.ts", // whether a stored table keeps its source's gates
  "/packages/server/src/service/materialization/reads/gate_reads.ts", // reads those gates
  "/packages/server/src/service/core/annotations/", // reads and places the notes, access rules included
  "/packages/server/src/service/model/annotation_near_miss.ts", // catches a misspelt access rule
  // Givens from requests
  "/packages/server/src/routes/role_guard.ts", // role guard
  "/packages/server/src/routes/host_origin_guard.ts", // host and origin check
  "/packages/server/src/routes/route_params.ts", // refuses includeHiddenFilesAndSources where the setting is off
  "/packages/server/src/controller/query.controller.ts", // passes the bypass flags to the query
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
  "/packages/server/src/otel_span_redaction.ts", // SQL text on database client spans
  "/packages/server/src/service/materialization/run/connection_redaction.ts", // credentials in build errors
  "/packages/server/src/boot/instrumentation.ts", // sets up tracing
  "/packages/server/src/errors.ts", // whether internal error text leaks
  // Secrets
  "/packages/server/src/settings/", // settings and external.ts referencedVariable
  "/packages/server/src/config.ts", // expands ${VAR}; holds frozenConfig
  "/packages/server/src/storage/secrets.ts", // secret ciphertext store
  "/packages/server/src/storage/secret_cipher.ts", // seals and opens the stored secrets
  "/packages/server/src/storage/sealed_values.ts", // tells a secret the store could not open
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
  "/scripts/release/merge-group.mjs", // merges PRs tested together
  "/scripts/release/train.mjs", // merge train
  "/scripts/release/statuses.mjs", // requires marks from a named creator
  "/scripts/release/gate-reuse.mjs", // marks a commit from an earlier gate run
  "/scripts/release/unavailable-macs.mjs", // names the Macs a release goes without
  "/scripts/release/check.mjs", // the Release check
  "/scripts/release/release-candidate.mjs", // has --skip-gates
  "/scripts/release/publish-npm.mjs", // npm publish
  "/scripts/release/record.mjs", // the release record, written with release.yml's token
  "/scripts/release/draft.mjs", // the GitHub release draft, the same
  "/scripts/release/canary.mjs", // canary npm and Docker publish
  "/scripts/release/tag-image.sh", // points tags at a signed image
  "/scripts/release/verify-image.sh", // verifies the image signature
  "/scripts/release/set-latest.mjs", // moves the latest names
  "/scripts/release/forward.mjs", // whether floating tags may move
  "/scripts/release/github.mjs", // token-bearing GitHub calls
  "/scripts/ci/docs-only.mjs", // can skip tests
  "/scripts/ci/cross-platform-match.mjs", // whether macOS and Windows run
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
  "/packages/server/src/listener_auth.ts", // bearer tokens on every listener
  "/packages/server/src/service/server_root/health.ts", // what the health routes answer
  // Factory gate: the scripts, rules and briefs that decide what merges.
  "/scripts/release/review-tier.mjs", // sets the review depth and the checks
  "/scripts/release/close-specs.mjs", // sets which specs run before a merge
  "/scripts/release/golden-specs.mjs", // sets the checks a golden needs
  "/scripts/release/read-specs.mjs", // sets the checks a file read from disk needs
  "/scripts/release/security-paths.mjs", // this list
  "/scripts/release/branch-watch.mjs", // holds, bisects and reverts
  "/scripts/release/ledger.mjs", // the release run's record
  "/REVIEW.md", // the review checklist
  "/.claude/skills/pr-review/", // the independent reviewer's brief
  "/.claude/skills/release-run/", // the coordinator's brief
  "/docs/release-process.md", // the rules the gate enforces
  "/scripts/release/markers.mjs", // every comment and branch name the gate reads
  "/scripts/release/process-decisions.mjs", // reads the exceptions log a landing needs
  "/scripts/release/titles.mjs", // what a breaking title is
  "/scripts/release/changesets.mjs", // what a changeset above patch is
  "/scripts/release/upgrade-guide.mjs", // whether a landing's upgrade guide is current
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
 * Paths whose files land in a PR not yet merged. They count as
 * security paths now; the drift spec does not require them to exist. Move
 * each one to SECURITY_PATHS when its file lands. Empty while none is pending.
 */
export const PENDING_SECURITY_PATHS = [
  "/packages/server/src/storage/settle_secrets.ts", // comes with 0.32.0
];

/**
 * The paths a PR of ours may not change without the maintainer's approval at
 * its head: access rules, how secrets are handled, what goes in a release, and
 * the files that decide whose approval counts and who may publish
 * (docs/release-process.md, "What the agent decides, and what it asks"). Every
 * other security path needs the agent security review only. Same patterns, and
 * the same drift spec, as SECURITY_PATHS.
 */
export const ASK_PATHS = [
  // Access rules
  "/packages/server/src/service/governance/",
  "/packages/server/src/service/package/join_bypass.ts",
  "/packages/server/src/service/materialization/serve/read_admission.ts",
  "/packages/server/src/service/materialization/serve/rollup_gates.ts",
  "/packages/server/src/service/materialization/plan/access_closure.ts",
  "/packages/server/src/service/materialization/domain/gate_policy.ts",
  "/packages/server/src/retrieval/search/authorize.ts",
  "/packages/server/src/routes/role_guard.ts",
  "/packages/server/src/routes/host_origin_guard.ts",
  "/packages/server/src/routes/authorize_bypass_header.ts",
  "/packages/server/src/listener_auth.ts",
  // Secrets
  "/packages/server/src/redaction.ts",
  "/packages/server/src/logger.ts",
  "/packages/server/src/mcp/register_tool.ts",
  "/packages/server/src/service/materialization/run/connection_redaction.ts",
  "/packages/server/src/otel_url_redaction.ts",
  "/packages/server/src/otel_span_redaction.ts",
  "/packages/server/src/storage/secrets.ts",
  "/packages/server/src/service/connections/connection_public_view.ts",
  "/packages/server/src/service/connections/secret_free_digest.ts",
  "/packages/server/src/service/connections/cloud_storage_secret.ts",
  "/packages/server/src/service/connections/google_credentials.ts",
  "/packages/server/src/service/connections/gcp_impersonation.ts",
  "/packages/server/src/service/connections/types/",
  "/packages/server/src/retrieval/llm/credential_file.ts",
  // What goes in a release
  "/docs/plans/",
  // Whose approval counts, what a merge or a release needs, and who may publish
  "/.github/CODEOWNERS",
  "/.github/workflows/release.yml",
  "/.github/workflows/docker-image.yml",
  "/.github/workflows/release-gates.yml",
  "/docs/process-decisions/exceptions/", // lets a minor land on the maintainer's own approval
  "/docs/process-decisions/older-lines/", // lets one commit off main be released
  "/scripts/release/older-line.mjs", // holds that release to its conditions
  "/scripts/release/merge-when-green.mjs",
  "/scripts/release/merge-group.mjs",
  "/scripts/release/security-paths.mjs", // this list
  "/scripts/release/markers.mjs",
  "/scripts/release/titles.mjs", // what counts as breaking
  "/scripts/release/changesets.mjs",
  "/scripts/release/required-checks.mjs", // which checks a merge needs
  "/scripts/release/review-tier.mjs", // how deep a review it needs
  "/scripts/release/close-specs.mjs", // which specs run before a merge
  "/scripts/release/release-candidate.mjs", // has --skip-gates
  "/scripts/release/unavailable-macs.mjs", // lets a merge or a gate pass without a Mac
  "/scripts/release/process-decisions.mjs",
  "/scripts/release/identities.mjs",
  "/scripts/release/agent-identities.json",
];

/** Every security path: the confirmed list and the pending gate files. */
export const ALL_SECURITY_PATHS = [
  ...SECURITY_PATHS,
  ...PENDING_SECURITY_PATHS,
];
