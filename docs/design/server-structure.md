<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# `packages/server/src`: target structure, mapping and plan

Status: accepted 2026-12-18, with all seven decisions of §7 taken, and the questions about running it
answered 2026-12-19 (at the end). Nothing is moved yet: the moves run as
[`scripts/reorg/`](../../scripts/reorg/README.md) in a quiet window after 0.28.0 ships. This file is the
design record for that script. It supersedes three earlier drafts that were never in the repository
(called part 1 and part 2 below, and a cohesion review). Measured on `origin/main` at `ec21b1ab02`.
Design of record: [server-domain.md](server-domain.md) (§1.1 the tree, §4.1 module map, §4.2 seams,
§4.3 layering, Appendix E). Phasing follows the maintainer's 2026-12-18 decision: no file moves or
splits until 0.28.0 ships.

Every production file move, fixture and spec is in
[`scripts/reorg/mapping.tsv`](../../scripts/reorg/mapping.tsv), with the rows added on 2026-12-19 for
the 22 files written after this plan was measured; `scripts/reorg/moves.json` is generated from it.
The import-graph measurements (the cycle pin of 42, upward edges, export and cohesion counts) were
taken with the same rule as `import_cycles.spec.ts`; the measuring scripts are not in the repository.

**In one line.** `src/` becomes `boot/` (composition root) → adapters (`routes/ controller/ mcp/`) →
application (`usecases/ retrieval/`) → `service/` (only directories: `server_root/ admin/ environment/
package/ compile/ query/`, the subdomains, the model layer `model/ governance/ reports/`, and
`core/`) → `storage/` → infrastructure (`settings/ deprecations/`, `service/locks/`, ~28 root leaves).
296 of 906 production files move; the directory cycle goes 42 → 28 and never rises.

## Changing the structure

What the reorganisation taught ([#2839](https://github.com/malloydata/publisher/pull/2839), repaired by
[#2879](https://github.com/malloydata/publisher/pull/2879), tracked in
[#2849](https://github.com/malloydata/publisher/issues/2849)). A pull request series that moves files or
changes the module layout follows four rules:

1. **Guards first, in an earlier pull request.** Every guard that matches paths by pattern
   (import-direction rules, CI path filters) is widened to cover the new layout as well as the old, and
   merged before any file moves, so the moves loosen no guard. A list that names exact paths
   (allowlists and ratchets, security paths, CODEOWNERS, `shard-timings.json`, `module_public.mjs`)
   cannot go first, because `scripts/path-guards.spec.ts` fails an entry that names no tracked file:
   it changes in the move pull request, in a hand-edit commit of its own (rule 3). #2839 rewrote them in the same push, quietly loosened R1 and R4 (they stopped covering files that
   left `service/`), and let the directory cycle grow from 42 to 56. `scripts/path-guards.spec.ts` (in
   `test:drift`) now fails a guard that names nothing, or an import-direction rule that covers fewer
   files than it records. Those records, `FROM_FLOORS` in that spec, are floors: a rule may grow, but
   one that covers fewer files fails. When files a rule covered are deleted, lower its floor in the
   same pull request and name the files; when files moved out of its reach, widen the rule's `from`
   instead. Either way the drop is a line a reviewer reads.
2. **Split by domain, each pull request under CodeRabbit's file limit.** CodeRabbit skips a pull
   request with more than 100 changed files (#2839, at 1,796, got "Review skipped: 1795 files exceed
   the limit of 100"). Ship one pull request per domain module, or per few small ones, each under 100
   files. `node scripts/release/review-tier.mjs <base>..<head>` warns when a diff is over the limit.
3. **Generated moves in a moves-only commit.** The `git mv` and the specifier rewrites a script
   generates go in commits of their own; every hand edit (a split, a renamed export, a comment) goes in
   a separate commit, so a reviewer reads the hand edits alone and a rebase re-runs the script.
4. **Check that history follows.** Before opening each pull request, run
   `git log --follow --oneline -- <new path>` on a sample of moved files, at least one per domain, and
   confirm each reaches commits from before the move. An edit large enough to break git's rename
   detection breaks this, which is one more reason to keep edits out of the moves commit.

Each code directory under `service/` (the domain modules of §1, principle 1), `usecases/`, and each
other module `module_public.mjs` declares (`boot/`, `routes/`, `controller/`, `mcp/`, `retrieval/`,
`storage/`, `settings/`, `deprecations/`) has a README in the shape of
[module-readme-template.md](module-readme-template.md): Purpose, Interface, Domain model,
Architecture, Where to start reading. Its Interface names the module's public files, which
`src/module_readme.spec.ts` checks against `module_public.mjs`, so a move that changes a surface
changes the README with it.

---

## 1. Principles

| # | Principle, as it applies here | Where the code departs most today |
| --- | --- | --- |
| 1 | **Domain modules first.** Every directory under `service/` is a concept in server-domain.md's words (Server root, Environment, Package/Copy, Model, Query, Governance, Materialization, Extracts, Inputs, Versions, Sessions, Connections). `service/` holds no loose files. Infrastructure (store, settings, outbound HTTP, error classifiers) sits below the domain; adapters sit above it. | 173 loose files at the top of `service/`, grouped by nothing but their names; 39 domain or adapter files loose at the `src/` root. |
| 2 | **Ports and adapters, one direction.** Twelve layers, top to bottom; a file never imports a layer above its own (table in §2). Adapters depend on the domain's ports (`environment_ports.ts`, `EnvironmentView`, `ServedPackage`), never the reverse. **Departure, kept:** `storage/` stays a lower layer that owns its own port (`DatabaseInterface.ts` + `records/`), as R14 already decides ("a record is the storage's own shape"); inverting it so the domain owns repository interfaces is a design change with no learning payoff here. The domain reaches storage only through `storage/`'s port files, never a driver (`storage/duckdb/*`). | 49 upward file edges under the target layering today; 38 after the moves, all named in an allowlist (§5). `model.ts` alone accounts for 22 more if it sits in `model/` (§7, decision 1). |
| 3 | **One public surface per module, no deep imports.** Each module declares its public files in one table (`MODULE_PUBLIC`, the pattern R18 already uses for `environment/`); the lint refuses any other file from outside. **Departure:** no new `index.ts` barrels while a module is in the directory cycle. A barrel turns a directory cycle into a module-level runtime cycle (`import_cycles.spec.ts` allows none; R12's comment records the one `index.ts` cycle met so far). Existing doors (`materialization/index.ts`, `dialects/index.ts`, `package_sources/index.ts`, `locks/index.ts`, `settings/index.ts`) stay. `core/`, `model/`, `governance/` and `reports/` are **open libraries** (every file public, held by layer rules instead). | 129 deep imports; 56 bypass `dialects/index.ts`. Aggregates expose many files: `package/` 13, `query/` 13, `connections/` 33, `duckdb/` 18 (measured on the target layout). |
| 4 | **Small cohesive files; functional core, imperative shell.** One concept per file; pure decisions apart from I/O; god objects become an aggregate plus ports (§4.2's `InputsPort`, `VersionHost` split, `EnvironmentView`, `ServedPackage`). | `environment.ts` 12,811 lines (`Environment`: 325 methods, 141 public); `package.ts` 7,441; `model.ts` 4,789; `errors.ts` 5,553; 34 functions ≥ 250 lines; I/O mixed with pure logic in 26 files. |
| 5 | **Composition root in `boot/`.** All wiring and process entry points live there; dependencies are passed at construction (`EnvironmentHooks` whole, not setters). Module state only on the existing allowlist. | Entry points loose at the root; `Environment` has 13 wiring setters (9 `set…Hook`, 3 `set…Resolver`, `setMemoryGovernor`), `EnvironmentStore` 11, `Package` 2 (`setInputVerdictsListener`, `setInputRecheck`). Module state: 192 allowlisted entries (`module_state_allowlist.mjs`, pinned). |
| 6 | **Tests beside their module.** A spec moves with the file it is named after; a cross-file spec lives in the module that owns the behaviour; `tests/{component,integration,conformance,perf}` (501 files) stays the home of multi-module suites. | 399 specs at the top of `service/`, 191 of them cross-file. |
| 7 | **Consistent names, a README per module.** Names say the concept (`connections/types/` for the per-type registry, not `dialects/`); each directory's README states its one-sentence purpose, entry point, allowed imports. | `dialects/` is keyed by connection type while `dialects/sql/` is keyed by Malloy dialect; `service/deprecated/` vs `src/deprecations/`; `package_workflows.ts` holds skill sets. |

How the layers map to the usual ring order (boot, adapters, application, domain, infrastructure) and to the design: **boot** = L1; **adapters** = L2;
**application/coordinators** = L3–L5 (E.2 layers 2–3); **domain** = L6–L9 (E.2 4–8); **core** = L10;
**infrastructure** = L11–L12 (E.2 9–12). Two refinements of E.2, both measured: `package_load/` joins
the `package/` module (E.2 layer 6 becomes internal to it), and the `Model` class sits with the Copy in
`package/` rather than in the model layer (decision 1).

---

## 2. Target tree

Layer: lower number is higher. "May import": layers below, plus the named exceptions. Within one layer
there is no order; materialization's own R5–R12 still apply inside it. Entry: the public files (§1 P3).

| Directory | Purpose (one sentence) | L | May import | Entry point |
| --- | --- | :-: | --- | --- |
| `boot/` | Composition root: process entry points, listeners, argv, boot checks, and the wiring of every service. | 1 | all | `server.ts` (build entry) |
| `routes/` | The HTTP edge: Express wiring, header and origin guards, rate limit, the legacy `/projects` table, the service bag type. | 2 | L3–L12 | `main_app.ts`, `admin.ts`, `mcp.ts`, `app_services.ts` |
| `controller/` | REST adapter: one class per resource translating requests into use-case and domain calls. | 2 | L3–L12, `storage/mappers` only (R13) | each controller |
| `mcp/` (`tools/`) | MCP adapter: one module per tool, plus the package listing. | 2 | L3–L12; controller types only (R2) | `server.ts` |
| `runtime/`, `logs-package/` | Assets: the browser runtime data apps load; the built-in logs package. | 2 | — | — |
| `malloy_behaviour/` | Specs pinning Malloy's own behaviour. | 2 | any | — |
| `usecases/` | Application services REST and MCP share: run a query, edit a connection. | 3 | L4–L12 | `query.ts`, `connections.ts` |
| `retrieval/` (`index/ llm/ model/ search/`) | Discovery: indexing packages and ranking what `get_context` returns. | 3 | L4–L12 (never adapters, R1) | `service.ts`, `registry.ts`, `config.ts` |
| `service/server_root/` | The Server root: the environment registry, boot, config, publish, health, theme row. | 4 | L5–L12 | `environment_store.ts`, `environment_ports.ts` |
| `service/admin/` | The admin API's domain: DuckLake catalogs and table loads in one Postgres database. | 4 | L5–L12 | `catalog_admin.ts` |
| `service/start/` | A start's work before the server is ready, and what the server answers from after it: each version's record, its binding, and what a run of it is planned from. | 4 | L5–L12 | `server_versions.ts` |
| `service/environment/` (`binding/`) | The Environment aggregate, `PackageNode`, `VersionSlot`, and the §4.1 coordinators. | 5 | L6–L12 | `environment.ts`, `package_node.ts`, `version_slot.ts` (R18) |
| `service/package/` (`load/`) | The Copy: `Package`, its `Model`s, its lifecycle, gates, PATCH, memory governor, and the load worker. | 6 | L7–L12 | `package.ts`, `model.ts`, `load/package_load_pool.ts` |
| `service/compile/` | `/compile`: caller-submitted text and documents compiled against a package. | 6 | L7–L12 | `compile_source.ts` |
| `service/compile/saves/` | Compiled models on disk by key, the files of a version, and the load worker's jobs that make them. | 6 | L6–L12 (`package/load/`) | each file in its README |
| `service/query/` | The query path once a model resolves: pipeline, routing over legs, execution, limits, timeouts, admission. | 7 | L8–L12 | `model_serving.ts`, `query_concurrency.ts`, `query_request_timeout.ts` |
| `service/materialization/` (`domain/ plan/ run/ run/sql/ run/passthrough/ serve/ serve/collation/ reads/ text/`) | Stored tables: plan, build, serve; its own README is the model of record. | 8 | L9–L12; inside, R5–R12 | `index.ts`, `domain/` (R10) |
| `service/extracts/` | Describing and binding extracts. | 8 | L9–L12 | `extract_types.ts`, `extract_binding.ts`, `extract_scan.ts` |
| `service/inputs/` | Input contracts and the binding check that holds each input to them. | 8 | L9–L12 | `contract.ts`, `binding_check.ts` |
| `service/entities/` | The discovery report's entities. | 8 | L9–L12 | `plan.ts`, `extract.ts`, `to_api.ts` |
| `service/versions/` | Version rows, files, the resident-copy cache, the owner, the manifest location rule. | 8 | L9–L12 (+`environment/version_slot.ts`, allowlisted) | `version_service.ts` |
| `service/skills/` | What a package serves to agents: skill sets and workflows. | 8 | L9–L12 | `package_skills.ts`, `skill_sets.ts` |
| `service/pipelines/` | What a pipeline's credential holds that is a secret. | 8 | L9–L12 | `credential_auth.ts` |
| `service/ingest/` | The host's side of the dlt child: its protocol, its transport and the directories a run uses. | 8 | L9–L12 | `child_transport.ts`, `work_dir.ts` |
| `service/logs/` | The built-in logs environment and the log store. | 8 | L9–L12 | `builtin_environment.ts`, `log_store_exporter.ts` |
| `service/deprecated/` | Retired formats still read (`.malloynb`, `explores`, retired manifest keys). | 8 | L9–L12 | each file |
| `service/package_sources/` | Where a package's files come from (git, https, GCS, S3, Azure). | 8 | L9–L12 | `index.ts`, `https_fetch.ts` |
| `service/connections/` (`types/`) | Connections: build, config, credentials, introspection, statement metadata; `types/` is the one module per connection type. | 8 | L9–L12 | `connection.ts`, `connection_config.ts`, `connection_type.ts`, `query_metadata.ts`, `types/index.ts` |
| `service/duckdb/` | Publisher's DuckDB instances: one per file, lockdown, session setup, memory, the statement gate. | 8 | L9–L12 | `duckdb_lockdown.ts`, `duckdb_session_setup.ts`, `duckdb_instance_sharing.ts` |
| `service/sessions/` | Database sessions pooled per connection by the broker. | 8 | L9–L12 | `broker.ts`, `scope.ts` |
| `service/model/` (`ir/`) | The model layer: compiling one model file, its load checks, and the one reader of Malloy's compiled IR. | 9 | L10–L12 | open library |
| `service/governance/` | Access control: gates, givens, filters, classification, the surface, the access record. | 9 | L10–L12 | open library |
| `service/reports/` | What makes a file a report: `## artifact` text, manifest, lint. | 9 | L10–L12 | open library |
| `service/core/` (`annotations/`) | Leaf utilities: Malloy text and identity, quoting, package facts, deadlines; `annotations/` reads the annotation routes Publisher owns. | 10 | L11–L12, `materialization/domain` (R15) | open library |
| `storage/` (`duckdb/ postgres/ migrations/ records/ mappers/`) | The catalog store: its port (`DatabaseInterface.ts`, `records/`) and its drivers. | 11 | L12 | `DatabaseInterface.ts`, `StorageManager.ts`, `catalog_driver.ts`, `mappers/` |
| `settings/` (`registry/`) | The settings registry: every variable, flag and config key. | 12 | L12 | `index.ts`, `external.ts` |
| `deprecations/` | The deprecation register and its notes and counters. | 12 | L12 | `registry.ts`, `deprecation_notes.ts` |
| `service/locks/` | Lock type, ranks, the test-only held set; a leaf the store's drivers also use. | 12 | — | `index.ts` |
| `service/address/` | The hash primitives, and the stable names and addresses made with them; a leaf that every layer may use. | 12 | — | open library |
| `src/` root (28 files) | Infrastructure leaves every layer reads: logger, errors, error codes, config, constants, redaction, telemetry, metrics, driver-error classifiers, `http_retry`. | 12 | L12 | each file |
| `test_helpers/`, `testdata/` | Test support and data (excluded from the cycle measure). | — | any | — |

**Considered and dropped:** `net/` (part 2): two files; `https_fetch.ts` stays in `package_sources/`
(its `azure_blob` import becomes internal there, and it keeps R1/R4 coverage), `http_retry.ts` becomes a
root leaf as §4.3 says. Grouping the root leaves into `src/errors/`, `src/telemetry/`: several hundred
import lines, no domain taught, and it breaks R15's `isRootLeaf` and H5–H7's literal ids. Merging
`service/deprecated/` into `deprecations/`: different layers (L8 readers vs an L12 register that
`config.ts` reads). `admin/` (2 files) and `usecases/` (2 after the merge) stay: each is a layer or
bounded context of its own (the admin server; the application layer), and `catalog_admin.ts`'s split
(§4) adds files to `admin/`.

---

## 3. The mapping

296 production files move, 5 fixtures, ~503 specs; 610 production files stay where they are. Phases are
§6's. Reasons are by group; `S:` = top of `service/`, `R:` = `src/` root.

### 3.1 Moves

| Phase | To | From (files) | Why |
| --- | --- | --- | --- |
| M1 | `boot/` | R: `server`, `instrumentation`, `main_server`, `admin_server`, `check`, `check_signals`, `load_and_exit`, `cli_args`, `node_version_check`, `server_apis`, `listen`, `mcp_config`, `heap_check` (13) | Composition root and entry points (E.2 layer 1). `server` and `instrumentation` must leave the root node with the rest (see M1's note). |
| M1 | `routes/` | R: `app_services`, `server-old`, `frame_ancestors`, `host_origin_guard`, `rate_limit`, `spa_fallback`, `authorize_bypass_header`, `legacy_package_name`, `route_params` (9) | HTTP edge. `app_services.ts` is a type-only service bag adapters import (part 2 put it in `boot/`, which would make `routes/`, `mcp/` → `boot/` upward edges). |
| M1 | `controller/` | R: `stream_helpers` | Only controllers use it. |
| M1 | `mcp/` | `retrieval/model/package_catalog` | A package listing read only by two MCP tools. |
| M1 | `deprecations/` | R: `deprecation_notes`, `deprecated_usage_metrics`, `filter_deprecation` | The register's notes and counters. |
| M1 | `retrieval/llm/`, `retrieval/search/` | R: `llm_metrics`; R: `get_context_metrics` | Each subdomain's own metrics. |
| M1 | `settings/registry/` | `sessions/timeouts`; `retrieval/defaults` → `retrieval_defaults`; `retrieval/llm/provider_names` | Removes the `settings` → `service`/`retrieval` edges (§4.3). |
| M1 | `src/` root | S: `duckdb_fatal`, `http_retry` | Leaves: `duckdb_fatal` imports only `driver_errors` (replaces three edge cuts: `storage/duckdb/DuckDBConnection`, `transient_database_errors`); `http_retry` per §4.3. |
| M1 | `service/core/` | S: `source_identity` | A leaf importing nothing; moving it first frees `materialization/domain` from the cycle and replaces eight edge cuts (`materialization_metrics`, `storage`, `transient_database_errors` → `domain`). |
| M1 | `service/materialization/domain/` | `package_load/unreturned_plan_findings` | §4.3; imports only `domain/plan_diagnostic`. |
| M1 | `service/versions/` | `controller/manifest_location` | A version rule two controllers happen to call. |
| M2 | `service/server_root/` | S: `environment_store`, `environment_node`, `environment_ports`, `store_rows_missing`, `theme_store`; R: `health`, `package_state_metrics` (7) | The Server root (§1.1) as a module; departs from §4.1's flat placement (decision 2). R16 names only `service/environment`, so adapters keep importing it. |
| M2 | `service/environment/` | S: `environment`, `package_node`, `version_slot`, `plan_refresh_queue`, `status_snapshot` (5) | §4.1; R18 is already written for it. |
| M2 | `service/environment/binding/` | `binding/*` (4) | §4.1; only `environment.ts` imports it. |
| M2 | `service/package/` | S: `package`, `model` (the `Model` class, decision 1), `package_lifecycle`, `package_load_gates`, `package_memory_governor`, `package_patch`, `package_retrieval_settings`, `publish_checks`, `raw_table_facts`, `transient_retry`, `configured_publish_retry`, `classification_report`, `classification_summary`, `filter_note_warnings`, `join_bypass`; `controller/versioned_patch` (16) | The Copy and its siblings. `classification_*`, `join_bypass`, `filter_note_warnings` read `Model`, so not `governance/` (R3). `transient_retry`, `configured_publish_retry` stay out of `environment/` because outside files import them (R18). |
| M2 | `service/package/load/` | `package_load/*` (16 + `test_fixtures/`) | Loading and compiling a Copy is the Copy's concept (decision 4); `build.ts`'s worker entry follows. |
| M2 | `service/compile/` | S: `compile_source`, `compile_document`, `compile_restriction`, `annotation_size`, `request_overlay` (5) | `/compile`. |
| M2 | `service/query/` | S: `model_serving`, `query_serving`, `query_router`, `query_execution`, `query_target`, `model_query_request`, `model_query_compile`, `model_limits`, `index_query_guard`, `drill_metadata`, `result_records`; R: `query_concurrency`, `query_timeout`, `query_request_timeout`, `query_cap_metrics`, `json_utils`; `materialization/domain/live_big_integers`, `live_float4` (18) | The query path. The two `live_*` files have one importer, `model_serving` (materialization owner's sign-off, decision 7). |
| M2 | `service/governance/` | S: `access_record`, `authorize`, `authorize_grammar`, `authorize_lock`, `authorize_routes`, `build_statement`, `caller_joins`, `classification`, `classification_findings`, `composite_row_filter`, `discovery_lock`, `filter`, `filter_binding_guard`, `gate_classification`, `gate_dimension`, `gate_registry_walk`, `given`, `given_type`, `inherited_filter_reasons`, `sql_embed_gates`, `surface_view`, `workload_shape`; R: `authorize_metrics`; `entities/access_gates` (24) | Access control in one module. None imports `Model` or a non-domain materialization module (R3, R9). |
| M2 | `service/reports/` | R: `report_metrics` | Its subdomain's metrics (the reports files follow in M3). |
| M2 | `service/admin/` | S: `catalog_admin`; `materialization/run/storage_table_load` | The admin API. `storage_table_load`'s only importer is `catalog_admin` (decision 7). |
| M2 | `usecases/` | S: `run_model_query` (merged into `query.ts`) | One concept, one home: its only importer is `usecases/query.ts`. Merging avoids a new R16 entry. |
| M2 | `service/package_sources/`, `service/materialization/run/` | S: `azure_blob`; S: `resolve_environment` | Five of `azure_blob`'s importers are `package_sources/`; `resolve_environment`'s are all in `run/` (needs an H1 header). |
| M2 | `test_helpers/` | `entities/test_support` → `entities_support` | No production importer. |
| M3 | `service/core/` | S: `identity`, `quoting`, `malloy_text`, `malloy_lexer_core`, `query_text`, `view_call`, `overlay_key`, `variant_copy`, `reserved_catalog_names`, `bounded_sql`, `deadline`, `durable_file`, `event_loop_yield`, `background_work`, `package_manifest`, `package_revision`, `package_load_deadline`, `registry_keys`, `simulation`, `lexer_corpus`; R: `api_resource` (21) | E.1's core candidates. `package_load_deadline` joins (its one edge, to `sessions/scope`, is cut) because `versions/`, `run/` and `extracts/` all read it. |
| M3 | `service/core/annotations/` | S: `annotations`, `annotation_reader`, `annotation_facts`, `annotation_placement`, `annotation_reference`, `column_note`, `dbmeta_note`, `index_note`, `motly`, `old_key_forms`, `retired_preaggregate`, `rollup_note` (12) | E.1 "Annotation reading". |
| M3 | `service/model/` | S: `model_runtime`, `model_info`, `model_policy`, `model_load_checks`, `model_notebook_cell`, `model_projection`, `model_annotation_findings`, `compile_facts`, `source_extraction`, `probe_compiler`, `translator_error`, `unresolved_table_problem`, `annotation_near_miss`, `author_sql_inventory`, `physical_table_reads`, `render_tag_targets`, `render_tag_findings_cache`, `experimental_dialects`; R: `data_styles` (19) | SD-Q8's model layer. |
| M3 | `service/model/ir/` | `governance/ir/*` (16) | The compiled-IR reader is the model layer's leaf (E.2), read by materialization, extracts, inputs, entities, retrieval, the load worker. |
| M3 | `service/reports/` | S: `report`, `report_manifest`, `notebook`, `notebook_lint` | Reports; placed in the model layer because `given.ts` and `model_policy.ts` read them. |
| M4 | `service/connections/` | S: `connection`, `connection_config`, `connection_type`, `connection_digest_peers`, `connection_public_view`, `db_utils`, `destination_overlap`, `query_metadata`, `statement_cancel`, `statement_usage`, `managed_catalog_scope`, `same_catalog_tables`, `secret_free_digest`, `postgres_conninfo`, `proxy`, `gcs_s3_utils`, `cloud_storage_secret`, `azure_introspection`, `gcp_impersonation`, `google_credentials`, `introspection_helpers`, `introspection_sql`, `record_column_type`, `bigquery_request_timeout`, `bigquery_table_get`, `bigquery_truncation`, `mysql_session_guard`, `snowflake_connection`, `sqlserver_connection`; R: `query_metadata_metrics` (30) | E.1 connections group; SD-Q8 put it with SD-P7, which this push is. |
| M4 | `usecases/` | S: `connection_service` → `connections` | An application service only a controller calls; in `connections/` it would import `environment_ports` upward. |
| M4 | `service/connections/types/` | `dialects/*` (15); `extracts/trino_session`, `snowflake_session`; R: `ducklake_version` (18) | The per-connection-type registry under its concept's name (decision 3); origin sessions are keyed by connection type. |
| M4 | `service/duckdb/` | S: `duckdb_hard_close`, `duckdb_instance_caps`, `duckdb_instance_memory`, `duckdb_instance_sharing`, `duckdb_introspection`, `duckdb_lockdown`, `duckdb_memory_budget`, `duckdb_memory_release`, `duckdb_session_setup`, `duckdb_spill`, `duckdb_statement_gate`, `ducklake_catalog_unavailable`, `destination_session_pool`, `destination_sessions`, `package_sandbox_use`, `single_select`, `statement_timing`, `storage_read` (18) | Publisher's engine instances (not `storage/duckdb/`, which is the catalog store's driver). |
| M4 | `service/materialization/run/sql/` | `dialects/sql/*` (10) | The SQL half of the dialect port; its only importer is `run/warehouse_sql.ts`. Needs a `RATCHET_DIALECT_LITERALS` path exemption. |
| M4 | `service/materialization/run/` | `extracts/staged_origin_read`, `staged_origin_refusal`, `trino_row_stream`, `databricks_build_session` | The build's staged origin read; with `trino_describe`'s split (§4) no new R12 entry. |
| M4 | `service/materialization/domain/` | `extracts/duckdb_type`, `databricks_type`, `trino_type` | Pure type grammars shared by describe and build; three entries leave `MZ_MAY_IMPORT_EXTRACTS`. |

**Contradictions between the drafts, resolved:** `http_retry` → root (part 1), not `net/` (part 2);
`https_fetch` stays (part 2 moved it to `net/`); `model.ts` → `package/` (part 1 had `model/`);
`app_services` → `routes/` (part 2 had `boot/`); `version_slot` → `environment/` (both agreed);
`duckdb_fatal` → root (part 1 `duckdb/`, §4.3 `storage/duckdb/`): it is a driver-error classifier like
`driver_errors.ts` and its move replaces three edge cuts. New here: `server_root/`, `connections/types/`,
`package/load/`, `usecases/` taking `run_model_query` and `connection_service`, `source_identity` and
`package_load_deadline` to `core/`.

### 3.2 Splits whose halves land in different places

| File | Halves | When |
| --- | --- | --- |
| `logs/builtin_environment.ts` | write check (`assertEnvironmentWritable`, `refuseBuiltinEnvironment`, `WriteCheckHost`; 5 controllers and `connection_service` import it) → `server_root/environment_writes.ts`; the logs environment stays | M2 |
| `extracts/trino_describe.ts` | `trinoSessionOfConnection` → `connections/types/trino_session.ts`; the describe stays | M4 |
| `errors.ts` | taxonomy and registry stay; `ERROR_TABLE` (≈950 lines) → `error_transport.ts`; driver-message classifier → `driver_error_classes.ts` (all root leaves) | S1 |
| `instrumentation.ts` | `httpMetricsMiddleware` → `http_metrics.ts` (root leaf), so `routes/` does not import `boot/` | M1 |

### 3.3 Specs

- **275 move with their file** (named after it and importing it); **21** move with their directory
  (`governance/ir`, `binding`, `package_load`, `dialects`).
- **197 cross-file specs** go to the module of the most specific moved file they import: environment
  31, connections 27, package 23, query 20, governance 17, server_root 15, root 10, core 7, duckdb 7,
  `materialization/plan` 7, model 6, reports 5, others ≤ 4. The TSV lists each; the PR that creates a
  directory confirms its list.
- **10 import nothing relative** and are placed by hand: `access_record_audit`, `gate_load_warnings` →
  `governance/`; `annotation_route_ratchet` → `core/annotations/`; `malloy_text_ratchet` → `core/`;
  `drill_probe` → `query/`; `duckdb_instance_isolation` →
  `duckdb/`; `exports_probe` → `model/`; `latest_moved_listeners` → `environment/`.
- Specs that test across many modules through the HTTP or MCP surface belong in `tests/`; none is
  moved there in this push.

---

## 4. Within-file work

**mech** = behaviour-neutral and mechanical; **design** = needs a decision or a port design. "Pre" =
allowed before 0.28.0 (no moves, no splits); "post" = in or after the move push. Numbers rerun on
`ec21b1ab02`.

### 4.1 Export trim and its ratchet (pre, mech, per directory)

7,151 exports; 1,908 (26.7 %) have no production importer:

| Kind | Count | Action | Of them in 0.28.0's files (skip until after) |
| --- | ---: | --- | ---: |
| Imported by nobody, used in own file | 817 | drop `export` | 153 |
| Imported by nobody, unused | 33 | delete | 7 |
| Imported only by specs, unused in own file | 84 | delete, move to `test_helpers/`, or list as a seam | 11 |
| Imported only by specs, used in own file ("unit seams") | 953 | keep (H4's policy); a cluster of them is a pure sub-module to split out (§4.2) | 285 |

0.28.0's files (the maintainer's list): `environment.ts`, `package.ts`, `errors.ts`, `materialization/`,
`versions/`, `binding/`. Largest clear directories: top of `service/` (235 + 5 + 19), root (74 + 13),
`retrieval/` (72 + 1 + 9), `extracts/` (59 + 7), `sessions/` (31 + 1 + 2), `entities/` (28 + 4),
`storage/` (25 + 2 + 8). One PR per directory, skipping any with an open 0.28.0 branch.

**Ratchet:** extend materialization's H4 (`layer_rules.spec.ts`: every export has a production
importer, is used in its own file, or is a listed seam) to all of `src/`, seeded with today's
violations as a shrink-only list. Add a second, stricter check: no export with **no importer at all**
(the 850), seeded the same way. Also delete the convenience re-exports (mech): `model.ts` 11,
`package_sources/index.ts` 14 of 21, `materialization/index.ts` 12 of 66, `describe_extract.ts` 9 of 10
(the last two wait for 0.28.0).

### 4.2 Splits (post)

| File | Split | Size |
| --- | --- | --- |
| `environment.ts` | Mech first: `version_contract.ts` (≈650 lines), the configured-publish retry block, ≈50 pure top-level helpers. Then the §4.1 coordinators, one per PR (SD-P7): `binding/binding_coordinator.ts` + bind sites (≈2,600), `inputs_coordinator.ts` (≈1,400), `package_workspace.ts` (≈1,450), `connection_set.ts` (≈770), `status_projection.ts` (≈360), `PackageNode` composites (≈1,300); facade ≈3,300. Surface: `EnvironmentView` (37 methods adapters call; 13 public methods no other file names). | mech, then design |
| `environment_store.ts` | `server_status.ts`, `environment_workspace.ts` (on-disk staging); take `EnvironmentHooks` (already declared, ~line 681) whole at construction instead of 11 setters. | mech + design |
| `package.ts` | `package_warnings.ts` (≈30 `format…Warnings`), `package_reports.ts` (discovery and lint, ≈900), `package_reload.ts`, `package_inputs.ts` (`InputsPort` replaces the two setters); drop ≈40 one-line pass-throughs to `this.mz`. Surface: `ServedPackage` (15 adapter imports). | mech + design |
| `model.ts` (`package/model.ts`) | `model_surface.ts` (≈1,300), `model_notebook.ts`, `model_served_copy.ts` (source of its 10 deep imports into materialization). | mech |
| `version_service.ts` | `VersionHost` (31 methods, 22 optional) to its own file, then the §4.2 ports `VersionLoading`, `VersionBinding`, `VersionInputs`, `VersionEvents`, `VersionLocks`; manifest set/load → `version_manifest.ts`. | design |
| `connection.ts` | `ducklake_attach.ts`, `postgres_proxy.ts`, `environment_malloy_config.ts`, `connection_test.ts`; then each type's branch of `buildEnvironmentMalloyConfig` (1,303 lines) onto its `connections/types/` entry. | mech, then design |
| `errors.ts` | §3.2. | mech |
| `catalog_admin.ts`, `storage_table_load.ts` | table-load SQL (pure) apart from its execution; admin API surface apart from catalog I/O. | mech |
| `skills/package_workflows.ts` | `skill_sets.ts`, `workflows.ts`, `workflows_wire.ts`; one `SKILL_LIMITS` for 12 caps. | mech |
| `materialization_service.ts` | CRUD/lifecycle (20 methods) vs `run_pipeline.ts` (15). | mech |
| `reclaimer.ts` | `domain/reclaim_rules.ts` (pure), `table_drop.ts` (probes), `reclaimer.ts` (orchestration under locks). | mech |
| Others (I/O mixed with pure logic, 26 files) | `build_plan`, `extract_scan` (`declarationsOf`, 1,069 lines), `incremental_apply`, `config`, `report_manifest`, `extract_binding`, `package_load_pool`: pure decision functions into the module's pure file (`domain/` inside materialization). | mech each |

### 4.3 De-duplication (pre where clear of 0.28.0's files, mech)

29 groups of byte-identical helpers; **16** touch no 0.28.0 file and can go now, 9 are partly in them
(do the clear half), 4 wait. Examples: the codepoint comparator ×6 despite `compareText`
(`retrieval/model/catalog`, `annotation_reader`, `extracts/extract_scan` now; two in `materialization/plan`
later); `isPlainObject`/`isRecord` (`config`, `package_load/protocol_decode`, `connection_public_view`;
`inputs/contract`, `inputs/schema_shape`); `errMessage` (`relation_errors`, `utils`);
`nextRefreshTimestamp`; `activeName` (check semantics first; ×5 also duplicate `governance/ir/fields.ts`).
After 0.28.0: `versionKey` ×3, `pathExists` ×3, `STAGING_DIR_NAME` ×2 (`environment.ts`, `version_store.ts`).

### 4.4 Headers (pre, mech)

Every file of 1,000+ lines opens with what it is responsible for, its surface, invariants and effects
(H1's standard). Missing: `environment.ts`, `environment_store.ts`, `connection.ts`,
`connection.controller.ts`; wrong or a constant's doc: `package_workflows.ts`, `config.ts`, `errors.ts`,
`connection_config.ts` (wrong for 2 of 3 concerns). Header edits on 0.28.0's files are a few lines at the
top and rebase cleanly. Each new directory gets its README in the PR that creates it (#2738 covers
today's).

---

## 5. Enforcement

### 5.1 The rules that keep the structure

| Rule | Mechanism | Today | Pre-0.28.0 | After the push |
| --- | --- | --- | --- | --- |
| Layer direction | One new `IMPORT_DIRECTION_RULES` entry: a file never imports a layer above its own (§2). Before the moves, a file's layer comes from the mapping table (its target directory); after, from its path. | — | ratchet: 49 upward edges allowlisted, each tagged with the item that removes it | 38 allowlisted (below) |
| Entry-point imports | `MODULE_PUBLIC`: per module, its public files (R18's pattern, generalized); open libraries exempt. | R18 for `environment/`; R10 for materialization | ratchet: today's outside-imported files per module are the allowlist | shrink toward the §2 entry column |
| Every export has a production use | H4 extended to `src/` (§4.1), plus "no export with no importer". | H4 in `materialization/` | ratchet, per-directory trims shrink it | enforced |
| No module state outside the allowlist | `publisher/module-state` + `module_state.spec.ts` (exists, pinned at 192). | enforced | rekey only | enforced |
| Import cycles | `import_cycles.spec.ts`: no module cycle (exists); largest directory cycle exact pin. | 42 | 42 | 28 |
| Silent-guard check (new) | A spec asserting every literal module id or path named by a lint rule, an allowlist, a ratchet list or a CI workflow resolves to a file, and every path regex matches at least one. | — | added first (A1) | enforced |

The 38 upward edges left after the push, by fix: → `package/model.ts` from `materialization/` (9,
all type-only: declare a narrow `ModelView` in `materialization/host.ts`, the §1.6 host port),
`connections/db_utils` and `deprecated/lints` (2);
`materialization_metrics.ts` → `domain/` (7) and `storage/` → `domain/types` (3): harmless to the
cycle once `source_identity` is in `core/`; move the labels and run types to the metrics file and
`storage/records/` (E.2(c)); `model/` → `extracts/`, `entities/`, `deprecated/`, `materialization/serve`,
`package/load` (6; E.2(b): "listed, not cut"; 0.28.0's `storage-rewrite` removal deletes one);
`governance/access_record` → `logs/`, `duckdb/` (3); `governance/access_gates` → `entities/internal_types`
(1, take `AuthorizeTerm` along); `materialization/serve` → `query/query_router` (2); `versions/` →
`environment/version_slot` (2, SD-P3); `logs/builtin_environment` → `environment.ts` (1);
`connections/statement_cancel` → `query/query_concurrency` (1); `materialization/plan_lifecycle` →
`package/load/package_load_pool` (1).

### 5.2 Guards to rewrite before any move (phase A1)

| Guard | Names | Fails how after a move | Rewrite |
| --- | --- | --- | --- |
| CI path filters, `connection-integration-tests.yml` | 40 file/glob paths (each listed for push and PR), one already stale: `src/controller/legacy_report.controller.ts` | **silent**: the job stops triggering | delete the stale path; the move script rewrites every path from the mapping; the silent-guard spec checks each resolves |
| CI `run:` steps, same file | 33 `./src/…spec.ts` paths | silent when the filter above no longer triggers | same |
| `skills-npm.yml`, `store-migrations.yml` | `compare_text.ts`, `skills/skill_files.ts`, `storage/**` | none of them move | checked by the spec |
| R1, R4 | `from: ^service/` (and `retrieval/`) | **silent** for a file that leaves `service/` (`http_retry`, `duckdb_fatal`, `timeouts`, `run_model_query`, `connection_service`) | read module ids from one `MODULES` table; R1's `from` adds `usecases/` (it must not import controllers either) |
| R3, R7 | `m === "service/model"` | **silent** when `model.ts` moves | retarget to `service/package/model` in M2, via the table |
| R9 | `from: ^service/governance/` | **silent** for `ir/` once it is `model/ir/` | extend `from` to `service/model/ir/` in M3 |
| R16 | `SD_ADAPTER` + `SD_ROOT_ENTRY_POINTS` (8 bare root names) | **silent**: entry points leaving the root stop being adapters | add `boot/` to `SD_ADAPTER` in the same commit as M1's entry moves; rekey the 7 SD allowlist keys in M1 and M2 |
| H5, H7 (`logger`, `materialization_metrics`), H6 (`config`) | literal root ids | silent if either file moves; neither does | covered by the silent-guard spec |
| R5, R6 `TEXT_MAY_IMPORT`, R11 `READS_MAY_IMPORT`, R12 `MZ_MAY_IMPORT_EXTRACTS` | 1 + 8 + 5 literals, the `governance/ir` regex, 9 extract modules | loud (refuse the import), except a stale R12 entry | table-driven; prune the four R12 entries in M4 |
| R15 `isRootLeaf` | "no slash" | loud | amend now to admit `service/locks/` and `deprecations/**` (both leaves; needed by `background_work`, `package_load_deadline`, `annotation_reader`, `retired_preaggregate`) |
| `eslint.config.mjs` ignores | `src/package_load/test_fixtures/**` (4 entries) | lints the fixtures after M2 | table-driven |
| `tests/shard-timings.json` | spec paths | **silent**: shard balance degrades | regenerate after each move |
| `build.ts` entry points | `server.ts`, `instrumentation.ts`, `package_load_worker.ts`, the `dist/` renames | loud | edit in M1/M2; keep `dist/server.mjs` by name (it is linked by name outside this package) |
| Path-keyed lists | `IMPORT_DIRECTION_ALLOWLIST` (45 + 7), `MODULE_STATE_ALLOWLIST` (192), `driveless_file_url_baseline.mjs`, `materialization_allowlists.mjs` ratchets, `layer_rules.spec.ts` (`CONNECTION_MODULES`, `SHELLS`), 28 specs that read files by path, `scripts/generate-annotation-reference.ts` | loud (exact lists, or a missing file throws) | the move script rekeys them from the mapping |

---

## 6. The phased plan

Each PR is one item, one commit per directory, reviewed independently. (Superseded 2026-12-19: the
script makes one commit per phase.) Moves are generated by a
committed script (`git mv` from the TSV, then every relative specifier, rule key, allowlist key, CI path
and doc path re-resolved), so a rebase re-runs it instead of merging by hand.

### Pre-0.28.0 (no moves): after 0.27.1, alongside 0.28.0 development

| # | PR | Size | Cycle |
| --- | --- | --- | ---: |
| A1 | **Guards.** §5.2: the silent-guard spec; CI paths checked and the stale `legacy_report` path removed; rules read a `MODULES` table; R15 admits `locks/` and `deprecations/`; R1 covers `usecases/`. No behaviour change. | mech | 42 |
| A2 | **Headers** (§4.4). | mech | 42 |
| A3 | **Export trim + H4 ratchet**, one PR per clear directory (§4.1), skipping directories with an open 0.28.0 branch; the ratchet lands with the first. | mech | 42 |
| A4 | **De-duplication**, the 16 clear groups and clear halves (§4.3). | mech | 42 |
| A5 | **New lint rules in ratchet mode**: layer direction (49 allowlisted), `MODULE_PUBLIC` (today's surfaces), "no export without an importer". | mech | 42 |

Not allowed before 0.28.0, so it waits: the edge cuts (they move declarations between files, and two
touch `errors.ts`), every move, every split.

### Post-0.28.0 (moves and splits): one push in a quiet window after 0.28.0 ships

| # | PR | Prod files | Cycle |
| --- | --- | ---: | ---: |
| M1 | **The edge.** Edge cuts: `config.ts` → `retrieval/` (3; with the settings moves), `errors.ts` → `inputs/binding_check`, `inherited_filter_reasons` (2, type-only), `health.ts` → `instrumentation.ts` (inject), `httpMetricsMiddleware` → `http_metrics.ts`. Leaf moves `duckdb_fatal`, `source_identity`, `http_retry`, `unreturned_plan_findings`, `manifest_location`; settings moves; then `boot/`, `routes/`, the entry points and `SD_ADAPTER += boot/` **in one commit** (`boot/` without the entry points measures 43). | 37 | 31 |
| M2 | **The aggregates and the request path:** `server_root/` (+ `environment_writes` split), `environment/` (+ `binding/`), `package/` (+ `Model`, + `load/`), `compile/`, `query/`, `governance/`, `admin/`, `usecases/` merge. Retarget R3/R7; rekey R16 entries. | 102 | 28 |
| M3 | **The model layer and core:** `core/` (+ cuts `identity` → `versions/version_service`, `simulation` → `dialects/publisher`, `package_load_deadline` → `sessions/scope`), `core/annotations/`, `model/`, `model/ir/` (extend R9, retarget TEXT/READS), `reports/`. | 72 | 28 |
| M4 | **Connections:** `connections/` (+ `types/`, + `trino_describe` split), `duckdb/`, `connection_service` → `usecases/`, `dialects/sql` → `run/sql/`, extract grammars and staged read into materialization. | 85 | 28 |
| S1 | **Mechanical splits** (§4.2 "mech"), each in its new directory, one commit per file; `errors.ts` here. The directory pin must stay 28. | — | 28 |
| S2+ | **Design splits**, one per PR after the push: §4.1 coordinators (SD-P7), `VersionHost` ports, `EnvironmentView`, `ServedPackage`, `EnvironmentHooks` injection, `ModelView` host port. Then flip each ratchet to enforcing as its list empties. | — | ≤ 28 |

**Cycle trajectory:** 42 through A1–A5; then 31 → 28 → 28 → 28. It never rises, so the pin is lowered
in M1 and M2 and only asserted after, and no pin-policy decision is needed. The order matters: M1 must
carry `boot/` and the entry points together, and M2 must carry `environment/`, `governance/`, `query/`
and `compile/` together. Other measured orders peak at 34–41, and part 2's order peaked at 56. The
final 28 are `service/**` only (the domain's own cross-subdomain cycle, centred on `package/` ↔
`model/` ↔ `materialization/`). Every adapter, `boot/`, `settings/`, `storage/`, `deprecations/`, the
root, `core/`, `materialization/domain` and `skills/` are out. Part 2's target was 34.

**What 0.28.0's removals take off the moves' hands** (deprecation register, `removeIn: "0.28.0"`):

| Removal | Code it deletes | Effect here |
| --- | --- | --- |
| `storage-rewrite` (`storage=` → `#(extract)`) | `extracts/storage_rewrite.ts` (+4 specs); its readers in `compile_facts`, `extract_binding`, `extract_scan` | one fewer `model/` → `extracts/` upward edge |
| `persist-directive` (`#@ persist` refused) and `persist-origin` | the `#@ persist` branches in `annotation_reader`, `annotation_near_miss`, `motly`, `old_key_forms`, `materialization/plan/persist_*`, `persisted_*`, `materialization_metrics` | smaller `core/annotations/` and `model/` moves |
| `preaggregate-origin`, `entry-freshness-fields`, `stale-ok`, `freshness-check-warnings` | branches in `materialization/binding_lifecycle`, `domain/binding`, `plan/freshness_checks`, `plan/build_plan`, `package_manifest`, `annotation_reader`, `index_note`, `model_serving`, `environment.ts` | smaller `environment.ts` split and `core/` move |
| `extract-generation`, `build-instruction-destination`, `incremental-step-ledger-reasons` | branches in `materialization/run/materialization_service` and the ledger readers | smaller `materialization_service` split |
| `content-manifest-location` | the content-manifest read in `package_materialization`, `package_warnings`, `versions/version_service` | smaller `version_manifest.ts` split |
| The address flip (D6/D15), K-E, freshness enforcement | addressing and binding code in `materialization/`, `versions/`, `binding/`, `environment.ts`, `package.ts` | why those files are skipped before 0.28.0; the moves rebase on the flipped code |

---

## 7. Decisions for the maintainer

1. **`Model` class → `service/package/model.ts`, not `model/model.ts`.** *Recommend yes.* The Copy holds
   one Model per file. `model/` stays purely the model layer, the E.2(a) `./model` clash goes away, and
   there are 38 upward edges instead of 60. The cost: the class is not in the directory named after it.
   Its README points there.
2. **Server root → `service/server_root/`** (a departure from §4.1's flat files). *Recommend yes:*
   `service/` then holds only modules, and R16 is unaffected.
3. **`dialects/` → `connections/types/`, under the directory name `connections/`** (SD-P7 owns the name).
   *Recommend yes:* "dialects" is the connection-type registry, and its `sql/` half leaves for `run/sql/`.
4. **`package_load/` → `service/package/load/`.** *Recommend yes:* loading a Copy is domain. The cost is
   the `build.ts` worker entry and four eslint ignores, and it changes no cycle number.
5. **Public surfaces as a declared file set per module (R18's pattern), not new `index.ts` barrels,**
   with `core/`, `model/`, `governance/` and `reports/` as open libraries. *Recommend yes:* barrels in
   the directory cycle would create runtime module cycles.
6. **Export policy is H4's, tree-wide:** an export used only by specs is fine if its own file uses it
   (953 unit seams), but not if nothing else does (84). Separately, nothing may be exported with no
   importer at all (850). *Recommend yes.* The stricter alternative, splitting every unit-seam cluster
   into a pure module, is left to §4.2's judgment.
7. **Materialization-owned moves as one batch:** `dialects/sql` → `run/sql/` (with a ratchet exemption),
   `storage_table_load` → `admin/`, `live_big_integers` and `live_float4` → `query/`, the extract
   grammars, and the staged read. *Recommend approving them together for M2/M4.* Each has a single
   consumer outside the module that holds it.

## Decisions recorded (the maintainer, 2026-12-18)

- **D1 — `Model` class moves to `service/package/model.ts`.** Accepted.
- **D5 — module boundaries:** each module declares its public files (a list, enforced by a lint rule that fails on any import of a module's internals — the dependency-cruiser / eslint-plugin-boundaries / Nx module-boundary pattern, extending our import_direction rules). No new re-export `index.ts` barrels. A module MAY have one narrow facade file (`api.ts`/`public.ts`) that defines or wraps a small surface (as `materialization/index.ts` + `domain/` do today); a facade that re-exports everything counts as a barrel and is refused. Workspace packages with `package.json` `exports` are a later option for a layer that becomes truly separable.
- **D2–D4, D6, D7 accepted (2026-12-18):** the server root becomes `service/server_root/`; `dialects/` becomes `connections/types/`; `package_load/` becomes `service/package/load/`; the materialization export rule (H4) applies to the whole tree — every export has a non-spec importer or is a named test seam; materialization's internal moves are approved as one batch.
- All seven decisions are now taken.

## Decisions recorded (the maintainer, 2026-12-19)

The questions about running the plan as a script, answered:

- **The 22 files written after the plan was measured** are mapped by the agent, by the plan's rules
  (what each imports, who imports it), as rows in `scripts/reorg/mapping.tsv`. They include a new
  module, `service/syncs/`.
- **R21** (each module's declared public files) installs after M4, not before 0.28.0 in ratchet mode
  as A5 had it.
- **`storage/records/` is not public.** §2's purpose column names it as part of the port, but
  outside code reaches storage through `DatabaseInterface.ts`; the public files are the entry
  column's.
- **One commit per phase**, not one per directory as §6 had it.
- **The A1 guard edits** the moves need that are not paths (R15 admitting `service/locks/`,
  `deprecations/` and the hash primitives in `service/address/digest`, with the fixtures to match)
  are applied by the script with M1, so they ship in the reorganisation itself.
