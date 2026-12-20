// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Materialization's layer and documentation checks start from the violations
// the tree had when they were added. Each entry names the step of the plan
// (docs/materialization-v2-plan.md, section 3) whose change removes it. Every
// list only shrinks: src/import_direction.spec.ts and
// src/service/materialization/layer_rules.spec.ts fail on an entry whose
// violation is gone (delete it) and on a violation no entry names (fix it).

/** Import-direction pairs (R5 to R11, H5), "<importer> -> <module>": step. */
export const MATERIALIZATION_IMPORT_ALLOWLIST = {
   // R8: plan/, run/ and serve/ never import one another. run/ enters plan/
   // through run_plan.ts alone.
   "service/materialization/run/run_plan.ts -> service/materialization/plan/addressing":
      "2m",
   "service/materialization/run/run_plan.ts -> service/materialization/plan/build_file_generator":
      "2m",
   "service/materialization/run/run_plan.ts -> service/materialization/plan/build_plan":
      "2m",
   "service/materialization/run/run_plan.ts -> service/materialization/plan/build_plan_compile":
      "2m",
   "service/materialization/run/run_plan.ts -> service/materialization/plan/materialization_eligibility":
      "2m",
   "service/materialization/serve/served_copy_columns.ts -> service/materialization/plan/persist_dynamic_terms":
      "2m",
   "service/materialization/serve/served_copy_compiler.ts -> service/materialization/plan/persist_dynamic_terms":
      "2m",
   // R10: outside the module, only index.ts and domain/.
   "controller/materialization.controller.ts -> service/materialization/run/materialization_service":
      "2n",
   "boot/main_server.ts -> service/materialization/run/materialization_scheduler":
      "2n",
   "boot/main_server.ts -> service/materialization/run/materialization_service":
      "2n",
   "service/package/load/package_load_worker.ts -> service/materialization/plan/build_plan":
      "2n",
   // The barrel would load package_materialization, and with it db-duckdb,
   // which a worker thread must never open (duckdb_instance_sharing.spec.ts).
   // The same: the index reach the worker computes (BuildPlan.indexes).
   "service/package/load/package_load_worker.ts -> service/materialization/plan/index_upstreams":
      "2n",
   // The same: the load gate's text of a load the worker refuses.
   "service/package/load/load_refusal.ts -> service/materialization/plan/load_gate_text":
      "2n",
   "service/package/load/load_refusal.ts -> service/materialization/plan/persist_annotation_validation":
      "2n",
   "service/admin/catalog_admin.ts -> service/materialization/run/materialization_build_session":
      "2n",
   "service/admin/catalog_admin.ts -> service/materialization/run/storage_admin":
      "2n",
   // The admin API's table load, which left run/ for admin/ with its only
   // importer; the server structure plan's split of its SQL from its
   // execution removes both (docs/design/server-structure.md, section 4).
   "service/admin/storage_table_load.ts -> service/materialization/run/incremental_apply":
      "SS",
   "service/admin/storage_table_load.ts -> service/materialization/run/materialization_build_session":
      "SS",
   // R12: the staged origin read's Trino row stream, which moved into run/;
   // trino_describe's split removes it (the same plan, section 4).
   "service/materialization/run/trino_row_stream.ts -> service/extracts/trino_describe":
      "SS",
   "service/environment/environment.ts -> service/materialization/run/manifest_loader":
      "2n",
   "service/model/model_policy.ts -> service/materialization/serve/query_path":
      "2n",
   "service/package/model.ts -> service/materialization/plan/build_plan": "2n",
   "service/package/model.ts -> service/materialization/plan/persisted_view":
      "2n",
   "service/package/model.ts -> service/materialization/plan/rollup_plan": "2n",
   "service/package/model.ts -> service/materialization/serve/rollup_variants":
      "2n",
   "service/package/model.ts -> service/materialization/serve/serve_verdict":
      "2n",
   "service/package/model.ts -> service/materialization/serve/served_copy_serve":
      "2n",
   "service/package/model.ts -> service/materialization/serve/view_variants":
      "2n",
   "service/package/model.ts -> service/materialization/text/source_map": "2n",
   "service/package/package.ts -> service/materialization/package_materialization":
      "2n",
   "service/package/package.ts -> service/materialization/plan/incremental_policy":
      "2n",
   "service/package/package.ts -> service/materialization/plan/materialization_config_validation":
      "2n",
   "service/package/package.ts -> service/materialization/plan/persist_annotation_validation":
      "2n",
   "service/query/model_serving.ts -> service/materialization/serve/leg": "2n",
   "service/query/model_serving.ts -> service/materialization/serve/query_path":
      "2n",
   "service/query/model_serving.ts -> service/materialization/serve/served_copy_serve":
      "2n",
   "service/package/model.ts -> service/materialization/serve/leg": "2n",
   "service/query/query_serving.ts -> service/materialization/serve/read_admission":
      "2n",
   "service/query/query_serving.ts -> service/materialization/serve/leg": "2n",
   "service/query/query_serving.ts -> service/materialization/serve/query_path":
      "2n",
   "service/query/query_serving.ts -> service/materialization/serve/rollup_variants":
      "2n",
   "service/query/query_serving.ts -> service/materialization/serve/served_copy_serve":
      "2n",
   "service/query/query_serving.ts -> service/materialization/serve/view_variants":
      "2n",
   "service/query/query_serving.ts -> service/materialization/text/source_map":
      "2n",
   // H6: plan/, serve/, domain/ and text/ read no setting; the shell reads
   // the switches once and passes them down (2q, the domain model's switches).
   // H5: logger and metrics only in run/, the facade and the query pipeline.
   "service/materialization/serve/rollup_variants.ts -> logger": "2o",
   "service/materialization/serve/served_copy_serve.ts -> logger": "2o",
   "service/materialization/serve/view_variants.ts -> logger": "2o",
};

/** H1: modules with no header. None is allowed. */
export const MATERIALIZATION_HEADER_ALLOWLIST = {};

/** H2: ticket numbers, phase or step labels and dates in comments. None is allowed. */
export const MATERIALIZATION_HISTORY_ALLOWLIST = {};

/** H4: exports with no production use, "<file>#<name>": step. None is allowed. */
export const MATERIALIZATION_UNIMPORTED_EXPORTS = {};

/**
 * H4's test seams, "<file>#<name>": why. An export here exists only so specs
 * can reach module state (a hook, a counter, an override); production code
 * neither imports nor uses it. Keep it short: a real function a spec tests
 * through its export needs no entry, and dead code is deleted, not listed.
 */
export const MATERIALIZATION_TEST_SEAMS = {
   // Hooks and overrides on module state.
   "service/materialization/plan/addressing.ts#forceUnkeyableForTests":
      "forces a source unkeyable, a shape no fixture reaches",
   "service/materialization/plan/addressing.ts#setTestAddressForTarget":
      "pins a target's address so a spec can collide two",
   "service/materialization/run/column_contract_capture.ts#fakeContractReadsForTests":
      "replaces the contract capture's catalog reads",
   "service/materialization/serve/join_rollup.ts#allowGivenTermJoinsForTests":
      "lets the join branch over a given term run in specs",
   "service/materialization/serve/source_capability.ts#setCapabilityWaitMsForTests":
      "shortens the capability probe's wait",
   // Counters only specs read.
   "service/materialization/serve/query_walks.ts#queryWalks":
      "how many IR walks a query took, read by specs",
   "service/materialization/serve/query_walks.ts#clearQueryWalks":
      "resets that count between specs",
   "service/materialization/serve/scope_facts.ts#takeScopeFactWalksForTesting":
      "the scope-fact walks a query took, read by specs",
   // Spec and harness entry points over production code.
   "service/materialization/plan/build_plan_compile.ts#computePackageBuildPlan":
      "computeLoadPlan's package plan alone, for specs and the r4 and conformance harnesses",
   "service/materialization/run/column_contract_capture.ts#captureTableContract":
      "the contract of a table the conformance runner's stand-in build wrote",
   // Oracles and closed sets a spec holds production to.
   "service/query/live_float4.ts#float4AsLiveExact":
      "the exact oracle float4AsLive's fast path is checked against",
   "service/materialization/plan/materialize_plan.ts#GENERATOR_KEYS":
      "the generator's keys, held equal to the reader's closed set",
   "service/materialization/domain/source_decline.ts#SOURCE_DECLINE_REASONS":
      "every decline reason, held equal to the metric's label values",
};
/** Annotation payload reads outside plan/declaration.ts, per file. */
export const RATCHET_ANNOTATION_READS = {
   // EXTRACT_NOTE: a cheap whole-file test for an extract note in any
   // spelling, before a parse decides (declaresExtract).
   "service/extracts/extract_scan.ts": { count: 1, step: "table" },
};
/** Reads of `_modelDef`, `_query`, `_sourceDef` or `_explore` outside model/ir, per file. */
export const RATCHET_IR_READS = {};
/**
 * Walks over a compiled query or source outside model/ir and reads/,
 * per file: reads of a compiled `.pipeline` or `.structRef`, by a property
 * access or a destructuring (`const { structRef, pipeline } = query`). Frozen
 * (`table`): each is today's, and a new walk belongs in model/ir. A
 * compiled `.fields` is not counted: the word names too many other lists.
 */
export const RATCHET_IR_WALKS = {
   "service/extracts/extract_query_checks.ts": { count: 4, step: "table" },
   "service/extracts/extract_target_shape.ts": { count: 5, step: "table" },
   "service/query/live_float4.ts": { count: 6, step: "table" },
   "service/materialization/domain/upstream_schemas.ts": {
      count: 2,
      step: "table",
   },
   "service/materialization/plan/build_plan.ts": { count: 1, step: "table" },
   "service/materialization/plan/incremental_declaration.ts": {
      count: 1,
      step: "table",
   },
   // Destructured: const { structRef, pipeline } = query.
   "service/materialization/plan/persist_dynamic_terms.ts": {
      count: 2,
      step: "table",
   },
   "service/materialization/plan/persisted_view.ts": {
      count: 1,
      step: "table",
   },
   "service/materialization/plan/persisted_view_compile.ts": {
      count: 5,
      step: "table",
   },
   "service/materialization/serve/admission_lookup.ts": {
      count: 6,
      step: "table",
   },
   "service/materialization/serve/bind.ts": { count: 1, step: "table" },
   "service/materialization/serve/composite_member.ts": {
      count: 7,
      step: "table",
   },
   "service/materialization/serve/query_path.ts": { count: 3, step: "table" },
   "service/materialization/serve/query_variants.ts": {
      count: 3,
      step: "table",
   },
   "service/materialization/serve/read_admission.ts": {
      count: 5,
      step: "table",
   },
   "service/materialization/serve/rollup_gates.ts": {
      count: 2,
      step: "table",
   },
   "service/materialization/serve/rollup_variants.ts": {
      count: 7,
      step: "table",
   },
   "service/materialization/serve/served_copy_checks.ts": {
      count: 11,
      step: "table",
   },
   "service/materialization/serve/served_copy_pairs.ts": {
      count: 2,
      step: "table",
   },
   "service/materialization/serve/served_copy_serve.ts": {
      count: 5,
      step: "table",
   },
   "service/materialization/serve/view_variants.ts": {
      count: 4,
      step: "table",
   },
   "service/materialization/serve_verdicts.ts": { count: 1, step: "table" },
   "service/materialization/text/source_map.ts": { count: 19, step: "table" },
};
/** Clock reads in serve/ and domain/, per file. */
export const RATCHET_CLOCK_READS = {};
/**
 * Dialect literals, per file: every string literal that is exactly a
 * registered dialect, every bare object key that is one, and a dialect-named
 * value compared to any other string literal. Each entry is frozen
 * (`table`): a count that grows is reviewed. A dialect's own text lives in
 * its port row (service/materialization/run/sql/), outside this count.
 */
export const RATCHET_DIALECT_LITERALS = {
   // The dialect table itself: the DialectName union, its rows' keys and
   // STORAGE_DIALECT.
   "service/materialization/domain/dialect.ts": { count: 19, step: "table" },
   // The native type synonyms (SYNONYMS), keyed by dialect: one key per
   // dialect's table. Kept here, not as a dialect-table row: each row's cells
   // need engine evidence (dialect_evidence.ts), and a spelling table is
   // checked by contract_release.spec.ts, not by a probe. It is data keyed
   // by dialect, not a branch.
   "service/materialization/domain/native_synonyms.ts": {
      count: 9,
      step: "table",
   },
   // The storage destination types, whose `duckdb` shares a dialect's
   // spelling.
   "service/materialization/run/materialization_build_session.ts": {
      count: 1,
      step: "table",
   },
   // PASSTHROUGH_SOURCE_TYPES, connection types an extract build reads,
   // whose `postgres`, `snowflake` and `mysql` share a dialect's spelling.
   "service/materialization/domain/source_connection_type.ts": {
      count: 3,
      step: "table",
   },
   // The passthrough builds, keyed by a connection type whose `postgres` and
   // `snowflake` and `mysql` share a dialect's spelling.
   "service/materialization/run/passthrough_build.ts": {
      count: 3,
      step: "table",
   },
   // The package-local DuckDB connection, by its connection name.
   "service/materialization/run/reclaimer.ts": { count: 1, step: "table" },
   // The read-cost record's engine label, not a dialect.
   "service/materialization/run/build_read_cost.ts": {
      count: 2,
      step: "table",
   }, // The staged read, which joined run/ from service/extracts/: the staged
   // file read back on DuckDB, and its row streams keyed by origin type.
   "service/materialization/run/staged_origin_read.ts": {
      count: 6,
      step: "table",
   },
};
/**
 * Connection-type literals (a configured type spelled as a string literal or
 * an object key), per file, over materialization and the connection modules
 * the registry (service/connections/types/) absorbs: frozen at their count before the
 * branches move, each tagged with the step that moves them. `table`: no
 * branch, frozen: a list of types kept as data (PASSTHROUGH_SOURCE_TYPES,
 * STORAGE_DESTINATION_TYPES), a table keyed by
 * type, a type a refusal's message names, a record's engine label, or the
 * package sandbox's connection name.
 */
export const RATCHET_CONNECTION_TYPE_LITERALS = {
   // the staged read's row streams, keyed by the origin's connection type,
   // and the staged file read back on DuckDB.
   "service/materialization/run/staged_origin_read.ts": {
      count: 6,
      step: "table",
   },
   // a managed DuckLake connection's type, which builds its own tables.
   "service/materialization/run/managed_build.ts": { count: 1, step: "table" },
   // the package sandbox's connection name.
   "service/materialization/run/reclaimer.ts": { count: 1, step: "table" },
   // a refusal's message naming the destination type file cleanup applies to.
   "service/materialization/run/storage_admin.ts": { count: 1, step: "table" },
   // STORAGE_DESTINATION_TYPES, and a refusal's message naming a DuckLake
   // destination's type.
   "service/materialization/run/materialization_build_session.ts": {
      count: 3,
      step: "table",
   },
   // the read-cost record's engine label.
   "service/materialization/run/build_read_cost.ts": {
      count: 4,
      step: "table",
   },
   // the DuckLake catalog read of a database table's columns.
   "service/materialization/run/database_column_read.ts": {
      count: 3,
      step: "table",
   },
   // the passthrough builds, keyed by a connection type.
   "service/materialization/run/passthrough_build.ts": {
      count: 4,
      step: "table",
   },
   // CATALOG_CONNECTION_TYPE, the type whose registry entry carries a
   // destination.
   "service/materialization/domain/same_catalog_build.ts": {
      count: 1,
      step: "table",
   },
   // the dialect table, whose keys share a type's spelling.
   "service/materialization/domain/dialect.ts": { count: 15, step: "table" },
   // PASSTHROUGH_SOURCE_TYPES, the types whose registry entry carries a
   // passthrough.
   "service/materialization/domain/source_connection_type.ts": {
      count: 4,
      step: "table",
   },
   // the object-storage attachments, the DuckLake lookup and the connection
   // test.
   "service/connections/connection.ts": { count: 16, step: "D3" },
   // the DuckDB API surface, the proxy's postgres-only rule, the declarable
   // destination types and the package sandbox's name.
   "service/connections/connection_config.ts": { count: 11, step: "D3" },
   // the listings whose record members are already read (BigQuery's, a
   // remote Publisher's).
   "service/connections/db_utils.ts": { count: 2, step: "D3" },
   // the native type synonyms' table (SYNONYMS): its keys are dialects, 7
   // of whose names a connection type shares; no branch on a type. Frozen
   // for the reason its dialect-literal entry gives.
   "service/materialization/domain/native_synonyms.ts": {
      count: 7,
      step: "table",
   },
   // Malloy's SQL Server dialect, looked up by name.
   "service/core/quoting.ts": { count: 1, step: "table" },
   // the package sandbox's name, a DuckLake table path and a DuckDB
   // connection's Azure attachments.
   "controller/connection.controller.ts": { count: 12, step: "D3" },
};
/** Functions over 200 lines, "<file>#<function>": step. */
export const RATCHET_LONG_FUNCTIONS = {};
/** Switch reads outside config.ts, the facade and the query pipeline, per file. */
export const RATCHET_SWITCH_READS = {};
/** Choices between tiers, per file. There is one tier, so none is allowed. */
export const RATCHET_TIER_DECISIONS = {};
/** Table-name comparisons outside domain/physical_table.ts, per file. */
export const RATCHET_TABLE_IDENTITY = {
   "service/materialization/plan/eligibility_collect.ts": {
      count: 1,
      step: "2q",
   },
   "service/materialization/run/materialization_instructed_run.ts": {
      count: 1,
      step: "2q",
   },
   "service/materialization/run/reclaimer.ts": { count: 1, step: "2q" },
   "service/materialization/serve/query_path.ts": { count: 1, step: "2q" },
};
/** Stored-type regexes outside stored_column_types.ts, per file. */
export const RATCHET_STORED_TYPE_PATTERNS = {
   "service/materialization/domain/gate_policy.ts": { count: 1, step: "2r" },
   "service/materialization/serve/leg.ts": { count: 1, step: "2r" },
};
/**
 * SQL and connection reads in serve/, per file: the collation probe (behind
 * its port, a file move away from the shell) and the served copy's config.
 */
export const RATCHET_SERVE_IO = {
   "service/materialization/serve/collation/catalog_io.ts": {
      count: 1,
      step: "2r",
   },
   "service/materialization/serve/served_copy_config.ts": {
      count: 1,
      step: "2r",
   },
};
/** Gate-policy and admitRead imports outside their owner, "<file>#<name>": step. */
export const RATCHET_ADMISSION_IMPORTS = {
   // The plan's build-time gate rule reads the table rule directly.
   "service/materialization/plan/materialization_eligibility.ts#tableKeepsGates":
      "2r",
   "service/materialization/plan/rollup_plan.ts#tableKeepsGates": "2r",
};
/**
 * Unions and `as const` lists of kind, tier or leg words written out outside
 * domain/vocabulary.ts, per file: each derives from the vocabulary instead.
 */
export const RATCHET_VOCABULARY_UNIONS = {
   "materialization_metrics.ts": { count: 1, step: "2q" },
   "service/materialization/domain/gate_policy.ts": { count: 2, step: "2q" },
   "service/materialization/domain/table_plans.ts": { count: 3, step: "2q" },
   "service/materialization/plan/materialization_eligibility.ts": {
      count: 2,
      step: "2q",
   },
   "service/materialization/serve/leg.ts": { count: 1, step: "2q" },
   "service/materialization/serve/view_variants.ts": { count: 1, step: "2q" },
};
/**
 * Names docs/materialization-v2-plan.md says were deleted outright that the
 * tree still holds, name: the planned step that deletes them. A name kept for
 * good is not a deleted name and is not listed.
 */
export const DELETED_NAMES_PENDING = {};
