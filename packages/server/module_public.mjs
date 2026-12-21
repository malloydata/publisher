// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Each module's public files (decision D5, 2026-12-18; the entry column of the
// server structure plan, section 2). A file outside a module imports only the
// files listed for it; everything else in the module is its own. Lint rule
// R21 in eslint.config.mjs (`publisher/import-direction`) enforces it.
//
// - A module is a directory, src-relative. A file belongs to the longest
//   module whose directory contains it; a subdirectory with no entry of its
//   own is part of its parent.
// - An entry is a module id relative to the module, without extension:
//   `package_load_pool`, `load/package_load_pool`. `index` (or the directory
//   itself) is the module's index. An entry ending in `/` admits everything
//   under that subdirectory (`mappers/`).
// - `"open"` marks an open library: every file is public, held by the layer
//   rules instead (core/, model/, governance/, reports/, deprecated/,
//   controller/).
// - No re-export `index.ts` barrels: a module may have one narrow facade file
//   that defines or wraps a small surface; one that re-exports everything is
//   a barrel and is refused in review.
// - Two modules declare their surfaces in their own rules and are not listed
//   here: service/environment/ (R18) and service/materialization/ (R10).
//
// MODULE_PUBLIC_ALLOWLIST is R21's ratchet: the outside imports of a module's
// internals that stood when the rule was installed, one "<importer> ->
// <module>" pair each. It is R21's own, not part of IMPORT_DIRECTION_ALLOWLIST,
// so it never excuses a pair from another rule. It only shrinks:
// src/module_public.spec.ts fails on a stale entry.

export const MODULE_PUBLIC = {
   boot: ["server"],
   routes: ["main_app", "admin", "mcp", "app_services"],
   controller: "open",
   mcp: ["server"],
   usecases: ["query", "connections"],
   retrieval: ["service", "registry", "config"],
   "service/server_root": ["environment_store", "environment_ports"],
   "service/admin": ["catalog_admin"],
   "service/package": ["package", "model", "load/package_load_pool"],
   "service/compile": ["compile_source"],
   "service/query": [
      "model_serving",
      "query_concurrency",
      "query_request_timeout",
   ],
   "service/extracts": ["extract_types", "extract_binding", "extract_scan"],
   "service/inputs": ["contract", "binding_check"],
   "service/entities": ["plan", "extract", "to_api"],
   "service/versions": ["version_service"],
   // skill_sets joins when skills/package_workflows.ts is split (plan §4.2).
   "service/skills": ["package_skills"],
   "service/logs": ["builtin_environment", "log_store_exporter"],
   "service/deprecated": "open",
   "service/package_sources": ["index", "https_fetch"],
   "service/connections": [
      "connection",
      "connection_config",
      "connection_type",
      "query_metadata",
      "types",
   ],
   "service/duckdb": [
      "duckdb_lockdown",
      "duckdb_session_setup",
      "duckdb_instance_sharing",
   ],
   "service/sessions": ["broker", "scope"],
   "service/syncs": ["sync_service", "sync_schemas"],
   "service/model": "open",
   "service/governance": "open",
   "service/reports": "open",
   "service/core": "open",
   storage: [
      "DatabaseInterface",
      "StorageManager",
      "catalog_driver",
      "mappers/",
   ],
   settings: ["index", "external"],
   deprecations: ["registry", "deprecation_notes"],
   "service/locks": ["index"],
};

export const MODULE_PUBLIC_ALLOWLIST = {
   "boot/admin_server.ts -> service/server_root/health": "reorg",
   "boot/cli_args.ts -> settings/reference": "reorg",
   "boot/main_server.ts -> mcp/handler_utils": "reorg",
   "boot/main_server.ts -> service/duckdb/duckdb_hard_close": "reorg",
   "boot/main_server.ts -> service/duckdb/duckdb_instance_memory": "reorg",
   "boot/main_server.ts -> service/duckdb/duckdb_memory_release": "reorg",
   "boot/main_server.ts -> service/duckdb/statement_timing": "reorg",
   "boot/main_server.ts -> service/package/package_memory_governor": "reorg",
   "boot/main_server.ts -> service/server_root/health": "reorg",
   "boot/main_server.ts -> service/server_root/package_state_metrics": "reorg",
   "boot/main_server.ts -> service/server_root/theme_store": "reorg",
   "boot/server.ts -> deprecations/deprecated_usage_metrics": "reorg",
   "boot/server.ts -> settings/combinations": "reorg",
   "boot/server.ts -> settings/reference": "reorg",
   "config.ts -> retrieval/llm/openai_compatible": "reorg",
   "config.ts -> retrieval/llm/types": "reorg",
   "controller/compile.controller.ts -> service/compile/compile_document":
      "reorg",
   "controller/compile.controller.ts -> service/compile/request_overlay":
      "reorg",
   "controller/connection.controller.ts -> service/connections/connection_public_view":
      "reorg",
   "controller/connection.controller.ts -> service/connections/db_utils":
      "reorg",
   "controller/connection.controller.ts -> service/connections/managed_catalog_scope":
      "reorg",
   "controller/connection.controller.ts -> service/connections/statement_cancel":
      "reorg",
   "controller/connection.controller.ts -> service/connections/statement_usage":
      "reorg",
   "controller/connection.controller.ts -> service/connections/types/types":
      "reorg",
   "controller/connection.controller.ts -> service/duckdb/package_sandbox_use":
      "reorg",
   "controller/connection.controller.ts -> service/duckdb/single_select":
      "reorg",
   "controller/connection.controller.ts -> service/extracts/describe_extract":
      "reorg",
   "controller/connection.controller.ts -> service/extracts/describe_request":
      "reorg",
   "controller/connection.controller.ts -> service/extracts/extract_route_policy":
      "reorg",
   "controller/connection.controller.ts -> service/extracts/proxy_route":
      "reorg",
   "controller/connection.controller.ts -> service/query/json_utils": "reorg",
   "controller/connection.controller.ts -> service/query/query_cap_metrics":
      "reorg",
   "controller/connection.controller.ts -> service/query/query_timeout":
      "reorg",
   "controller/package.controller.ts -> deprecations/deprecated_usage_metrics":
      "reorg",
   "controller/package.controller.ts -> service/inputs/binding_record": "reorg",
   "controller/package.controller.ts -> service/inputs/contract_location":
      "reorg",
   "controller/package.controller.ts -> service/package/package_patch": "reorg",
   "controller/package.controller.ts -> service/package/publish_checks":
      "reorg",
   "controller/package.controller.ts -> service/package/versioned_patch":
      "reorg",
   "controller/package.controller.ts -> service/server_root/package_state_metrics":
      "reorg",
   "controller/package.controller.ts -> service/versions/manifest_location":
      "reorg",
   "controller/report.controller.ts -> service/compile/annotation_size":
      "reorg",
   "controller/skill.controller.ts -> service/skills/skill_files": "reorg",
   "controller/stream_helpers.ts -> service/query/json_utils": "reorg",
   "controller/stream_helpers.ts -> service/query/query_cap_metrics": "reorg",
   "controller/theme.controller.ts -> service/server_root/theme_store": "reorg",
   "controller/version.controller.ts -> service/inputs/binding_record": "reorg",
   "controller/version.controller.ts -> service/inputs/contract_location":
      "reorg",
   "controller/version.controller.ts -> service/versions/manifest_location":
      "reorg",
   "controller/watch-mode.controller.ts -> service/server_root/package_state_metrics":
      "reorg",
   "controller/watch-mode.controller.ts -> service/skills/package_workflows":
      "reorg",
   "errors.ts -> settings/errors": "reorg",
   "mcp/query_envelope.ts -> service/query/json_utils": "reorg",
   "mcp/query_envelope.ts -> service/query/model_limits": "reorg",
   "mcp/register_tool.ts -> service/logs/events": "reorg",
   "mcp/server.ts -> service/skills/build_skills_bundle": "reorg",
   "mcp/server.ts -> service/skills/skill_files": "reorg",
   "mcp/skills_extension.ts -> service/skills/skill_files": "reorg",
   "mcp/tools/docs_search_tool.ts -> retrieval/shared": "reorg",
   "mcp/tools/execute_query_tool.ts -> deprecations/filter_deprecation":
      "reorg",
   "mcp/tools/execute_query_tool.ts -> service/query/json_utils": "reorg",
   "mcp/tools/get_context_levels.ts -> retrieval/model/package_entities":
      "reorg",
   "mcp/tools/get_context_levels.ts -> retrieval/model/types": "reorg",
   "mcp/tools/get_context_request.ts -> retrieval/model/types": "reorg",
   "mcp/tools/get_context_tool.ts -> retrieval/model/package_entities": "reorg",
   "mcp/tools/get_context_tool.ts -> retrieval/model/types": "reorg",
   "mcp/tools/get_context_tool.ts -> retrieval/search/declared_inputs": "reorg",
   "mcp/tools/get_context_tool.ts -> retrieval/search/engine": "reorg",
   "mcp/tools/get_context_tool.ts -> retrieval/search/response": "reorg",
   "mcp/tools/get_skill_tool.ts -> service/skills/build_skills_bundle": "reorg",
   "mcp/tools/get_skill_tool.ts -> service/skills/skill_files": "reorg",
   "mcp/tools/report_app_tools.ts -> routes/route_params": "reorg",
   "mcp/tools/search_database_schema_tool.ts -> retrieval/index/schema_index":
      "reorg",
   "mcp/tools/search_database_schema_tool.ts -> retrieval/llm/embedding_provider":
      "reorg",
   "mcp/tools/search_database_schema_tool.ts -> service/connections/managed_catalog_scope":
      "reorg",
   "retrieval/config.ts -> settings/registry/retrieval_defaults": "reorg",
   "retrieval/index/catalog_store.ts -> storage/duckdb/DuckDBConnection":
      "reorg",
   "retrieval/index/doc_parts.ts -> storage/duckdb/DuckDBConnection": "reorg",
   "retrieval/index/engine_state.ts -> service/package/package_retrieval_settings":
      "reorg",
   "retrieval/index/index_build.ts -> service/package/package_retrieval_settings":
      "reorg",
   "retrieval/index/index_build.ts -> storage/duckdb/DuckDBConnection": "reorg",
   "retrieval/index/purge.ts -> storage/duckdb/DuckDBConnection": "reorg",
   "retrieval/index/questions.ts -> storage/duckdb/DuckDBConnection": "reorg",
   "retrieval/index/row_diff.ts -> storage/duckdb/DuckDBConnection": "reorg",
   "retrieval/index/schema_index.ts -> service/connections/record_column_type":
      "reorg",
   "retrieval/index/source_summaries.ts -> service/package/package_retrieval_settings":
      "reorg",
   "retrieval/index/source_summaries.ts -> storage/duckdb/DuckDBConnection":
      "reorg",
   "retrieval/index/values_index.ts -> service/duckdb/package_sandbox_use":
      "reorg",
   "retrieval/index/values_index.ts -> storage/duckdb/DuckDBConnection":
      "reorg",
   "retrieval/index/vectors.ts -> storage/duckdb/DuckDBConnection": "reorg",
   "retrieval/llm/embedding_http.ts -> settings/registry/retrieval_defaults":
      "reorg",
   "retrieval/llm/llm_cache.ts -> storage/duckdb/DuckDBConnection": "reorg",
   "retrieval/llm/types.ts -> settings/registry/provider_names": "reorg",
   "retrieval/search/authorize.ts -> service/package/package_retrieval_settings":
      "reorg",
   "retrieval/search/engine.ts -> settings/registry/retrieval_defaults":
      "reorg",
   "retrieval/service.ts -> storage/duckdb/DuckDBConnection": "reorg",
   "routes/admin.ts -> boot/instrumentation": "reorg",
   "routes/admin.ts -> service/server_root/health": "reorg",
   "routes/api.ts -> deprecations/filter_deprecation": "reorg",
   "routes/api.ts -> service/connections/destination_overlap": "reorg",
   "routes/api.ts -> service/inputs/contract_location": "reorg",
   "routes/app_services.ts -> service/server_root/theme_store": "reorg",
   "routes/legacy_package_name.ts -> deprecations/deprecated_usage_metrics":
      "reorg",
   "routes/main_app.ts -> boot/instrumentation": "reorg",
   "routes/main_app.ts -> service/compile/request_overlay": "reorg",
   "routes/main_app.ts -> service/server_root/health": "reorg",
   "routes/mcp.ts -> mcp/package_scope": "reorg",
   "routes/mcp.ts -> service/server_root/health": "reorg",
   "routes/server-old.ts -> deprecations/deprecated_usage_metrics": "reorg",
   "routes/server-old.ts -> service/inputs/contract_location": "reorg",
   "service/admin/catalog_admin.ts -> service/connections/destination_overlap":
      "reorg",
   "service/admin/catalog_admin.ts -> service/connections/gcs_s3_utils":
      "reorg",
   "service/admin/catalog_admin.ts -> service/connections/postgres_conninfo":
      "reorg",
   "service/admin/catalog_admin.ts -> service/connections/statement_usage":
      "reorg",
   "service/admin/catalog_admin.ts -> service/connections/types/ducklake":
      "reorg",
   "service/admin/catalog_admin.ts -> service/connections/types/ducklake_catalog":
      "reorg",
   "service/admin/catalog_admin.ts -> service/duckdb/single_select": "reorg",
   "service/admin/storage_table_load.ts -> service/connections/types/ducklake_catalog":
      "reorg",
   "service/compile/compile_source.ts -> service/duckdb/package_sandbox_use":
      "reorg",
   "service/compile/compile_source.ts -> service/extracts/extract_query_checks":
      "reorg",
   "service/compile/compile_source.ts -> service/extracts/extract_reroot_query":
      "reorg",
   "service/compile/compile_source.ts -> service/package/package_load_gates":
      "reorg",
   "service/compile/compile_source.ts -> service/query/query_execution":
      "reorg",
   "service/connections/connection.ts -> service/duckdb/destination_session_pool":
      "reorg",
   "service/connections/connection.ts -> service/duckdb/destination_sessions":
      "reorg",
   "service/connections/connection.ts -> service/duckdb/duckdb_hard_close":
      "reorg",
   "service/connections/connection.ts -> service/duckdb/duckdb_spill": "reorg",
   "service/connections/connection.ts -> service/duckdb/duckdb_statement_gate":
      "reorg",
   "service/connections/connection.ts -> service/duckdb/ducklake_catalog_unavailable":
      "reorg",
   "service/connections/connection.ts -> service/duckdb/storage_read": "reorg",
   "service/connections/connection.ts -> service/sessions/cap_findings":
      "reorg",
   "service/connections/connection.ts -> service/sessions/duckdb_attach":
      "reorg",
   "service/connections/connection.ts -> service/sessions/instance": "reorg",
   "service/connections/connection.ts -> service/sessions/postgres_sessions":
      "reorg",
   "service/connections/connection_config.ts -> settings/registry/timeouts":
      "reorg",
   "service/connections/managed_catalog_scope.ts -> service/duckdb/single_select":
      "reorg",
   "service/connections/sqlserver_connection.ts -> service/sessions/sqlserver_sessions":
      "reorg",
   "service/connections/statement_usage.ts -> service/duckdb/statement_timing":
      "reorg",
   "service/connections/types/bigquery.ts -> settings/types": "reorg",
   "service/connections/types/ducklake.ts -> service/duckdb/ducklake_catalog_unavailable":
      "reorg",
   "service/connections/types/postgres.ts -> service/sessions/duckdb_attach":
      "reorg",
   "service/connections/types/snowflake_session.ts -> service/extracts/describe_timeout":
      "reorg",
   "service/core/simulation.ts -> service/connections/types/publisher": "reorg",
   "service/deprecated/lints.ts -> deprecations/deprecated_usage_metrics":
      "reorg",
   "service/deprecated/manifest_keys.ts -> deprecations/deprecated_usage_metrics":
      "reorg",
   "service/duckdb/duckdb_lockdown.ts -> service/connections/managed_catalog_scope":
      "reorg",
   "service/duckdb/duckdb_statement_gate.ts -> service/connections/statement_cancel":
      "reorg",
   "service/environment/environment.ts -> service/compile/request_overlay":
      "reorg",
   "service/environment/environment.ts -> service/connections/connection_digest_peers":
      "reorg",
   "service/environment/environment.ts -> service/connections/connection_public_view":
      "reorg",
   "service/environment/environment.ts -> service/connections/destination_overlap":
      "reorg",
   "service/environment/environment.ts -> service/connections/types/ducklake_catalog":
      "reorg",
   "service/environment/environment.ts -> service/connections/types/ducklake_inlining":
      "reorg",
   "service/environment/environment.ts -> service/duckdb/duckdb_hard_close":
      "reorg",
   "service/environment/environment.ts -> service/extracts/describe_extract":
      "reorg",
   "service/environment/environment.ts -> service/inputs/binding_record":
      "reorg",
   "service/environment/environment.ts -> service/inputs/contract_location":
      "reorg",
   "service/environment/environment.ts -> service/inputs/inputs_metrics":
      "reorg",
   "service/environment/environment.ts -> service/inputs/refusal": "reorg",
   "service/environment/environment.ts -> service/inputs/verdict": "reorg",
   "service/environment/environment.ts -> service/logs/events": "reorg",
   "service/environment/environment.ts -> service/package/configured_publish_retry":
      "reorg",
   "service/environment/environment.ts -> service/package/package_lifecycle":
      "reorg",
   "service/environment/environment.ts -> service/package/package_load_gates":
      "reorg",
   "service/environment/environment.ts -> service/package/package_memory_governor":
      "reorg",
   "service/environment/environment.ts -> service/package/package_patch":
      "reorg",
   "service/environment/environment.ts -> service/package/transient_retry":
      "reorg",
   "service/environment/environment.ts -> service/versions/load_fault": "reorg",
   "service/environment/environment.ts -> service/versions/version_cache":
      "reorg",
   "service/environment/environment.ts -> service/versions/version_file_hashes":
      "reorg",
   "service/environment/environment.ts -> service/versions/version_owner":
      "reorg",
   "service/environment/environment.ts -> service/versions/version_store":
      "reorg",
   "service/environment/environment.ts -> storage/duckdb/DuckDBConnection":
      "reorg",
   "service/environment/plan_refresh_queue.ts -> service/package/configured_publish_retry":
      "reorg",
   "service/environment/version_slot.ts -> service/inputs/verdict": "reorg",
   "service/environment/version_slot.ts -> service/package/transient_retry":
      "reorg",
   "service/environment/version_slot.ts -> service/versions/version_owner":
      "reorg",
   "service/extracts/bigquery_describe.ts -> service/connections/bigquery_table_get":
      "reorg",
   "service/extracts/duckdb_describe.ts -> service/duckdb/single_select":
      "reorg",
   "service/extracts/extract_binding.ts -> service/connections/managed_catalog_scope":
      "reorg",
   "service/extracts/extract_binding.ts -> service/connections/same_catalog_tables":
      "reorg",
   "service/extracts/extract_binding.ts -> service/inputs/uncached_schema_read":
      "reorg",
   "service/extracts/extract_connection_identity.ts -> service/connections/connection_public_view":
      "reorg",
   "service/extracts/extract_connection_identity.ts -> service/connections/types/trino_session":
      "reorg",
   "service/extracts/mysql_describe.ts -> service/connections/types/mysql":
      "reorg",
   "service/extracts/snowflake_describe.ts -> service/connections/types/snowflake_session":
      "reorg",
   "service/extracts/trino_describe.ts -> service/connections/types/trino_session":
      "reorg",
   "service/governance/access_gates.ts -> service/entities/internal_types":
      "reorg",
   "service/governance/access_record.ts -> service/duckdb/storage_read":
      "reorg",
   "service/governance/access_record.ts -> service/logs/events": "reorg",
   "service/governance/access_record.ts -> service/logs/query_event": "reorg",
   "service/ingest/work_dir.ts -> service/syncs/sync_names": "reorg",
   "service/inputs/contract.ts -> service/versions/package_content_hash":
      "reorg",
   "service/inputs/contract_location.ts -> service/package_sources/azure_blob":
      "reorg",
   "service/materialization/binding_lifecycle.ts -> service/connections/connection_digest_peers":
      "reorg",
   "service/materialization/binding_lifecycle.ts -> service/extracts/extract_pin":
      "reorg",
   "service/materialization/package_materialization.ts -> service/extracts/extract_pin":
      "reorg",
   "service/materialization/package_warnings.ts -> service/connections/types/ducklake_inlining":
      "reorg",
   "service/materialization/plan_lifecycle.ts -> service/extracts/extract_stored_upstreams":
      "reorg",
   "service/materialization/run/build_failure_class.ts -> service/duckdb/duckdb_spill":
      "reorg",
   "service/materialization/run/databricks_origin_read.ts -> service/connections/types/databricks":
      "reorg",
   "service/materialization/run/ducklake_metadata.ts -> service/connections/types/ducklake_catalog":
      "reorg",
   "service/materialization/run/ducklake_metadata.ts -> service/connections/types/postgres":
      "reorg",
   "service/materialization/run/ducklake_table_stats.ts -> service/connections/types/ducklake":
      "reorg",
   "service/materialization/run/extract_build.ts -> service/connections/managed_catalog_scope":
      "reorg",
   "service/materialization/run/extract_build.ts -> service/extracts/extract_rename":
      "reorg",
   "service/materialization/run/extract_origin_read.ts -> service/connections/types/databricks":
      "reorg",
   "service/materialization/run/extract_origin_read.ts -> service/connections/types/duckdb":
      "reorg",
   "service/materialization/run/extract_origin_read.ts -> service/connections/types/mysql":
      "reorg",
   "service/materialization/run/extract_origin_read.ts -> service/connections/types/postgres":
      "reorg",
   "service/materialization/run/extract_origin_read.ts -> service/connections/types/snowflake":
      "reorg",
   "service/materialization/run/extract_origin_read.ts -> service/connections/types/sqlserver":
      "reorg",
   "service/materialization/run/extract_origin_read.ts -> service/connections/types/trino":
      "reorg",
   "service/materialization/run/managed_build.ts -> service/connections/managed_catalog_scope":
      "reorg",
   "service/materialization/run/managed_build.ts -> service/connections/same_catalog_tables":
      "reorg",
   "service/materialization/run/managed_build.ts -> service/connections/types/ducklake":
      "reorg",
   "service/materialization/run/managed_build.ts -> service/duckdb/single_select":
      "reorg",
   "service/materialization/run/manifest_loader.ts -> service/package_sources/azure_blob":
      "reorg",
   "service/materialization/run/materialization_build_session.ts -> service/connections/types/postgres":
      "reorg",
   "service/materialization/run/materialization_build_session.ts -> service/connections/types/types":
      "reorg",
   "service/materialization/run/materialization_build_session.ts -> service/duckdb/duckdb_hard_close":
      "reorg",
   "service/materialization/run/materialization_build_session.ts -> service/duckdb/duckdb_instance_caps":
      "reorg",
   "service/materialization/run/materialization_build_session.ts -> service/duckdb/duckdb_open_transaction":
      "reorg",
   "service/materialization/run/materialization_build_session.ts -> service/duckdb/duckdb_statement_gate":
      "reorg",
   "service/materialization/run/materialization_service.ts -> storage/duckdb/MaterializationRepository":
      "reorg",
   "service/materialization/run/mysql_origin_read.ts -> service/connections/types/mysql":
      "reorg",
   "service/materialization/run/orphan_statements.ts -> service/sessions/postgres_sessions":
      "reorg",
   "service/materialization/run/run_lifecycle.ts -> storage/duckdb/run_lease":
      "reorg",
   "service/materialization/run/run_telemetry.ts -> service/logs/events":
      "reorg",
   "service/materialization/run/sql/bigquery.ts -> service/connections/types/types":
      "reorg",
   "service/materialization/run/sql/duckdb.ts -> service/connections/types/duckdb":
      "reorg",
   "service/materialization/run/sql/duckdb.ts -> service/connections/types/motherduck":
      "reorg",
   "service/materialization/run/sql/port.ts -> service/connections/types/types":
      "reorg",
   "service/materialization/run/sql/postgres.ts -> service/connections/types/types":
      "reorg",
   "service/materialization/run/sqlserver_origin_read.ts -> service/connections/types/sqlserver":
      "reorg",
   "service/materialization/run/storage_admin.ts -> service/admin/storage_table_load":
      "reorg",
   "service/materialization/run/stored_table_facts.ts -> service/duckdb/storage_read":
      "reorg",
   "service/materialization/run/table_metadata_read.ts -> service/connections/bigquery_table_get":
      "reorg",
   "service/materialization/run/table_metadata_read.ts -> service/connections/types/ducklake":
      "reorg",
   "service/materialization/run/table_metadata_read.ts -> service/connections/types/types":
      "reorg",
   "service/materialization/run/trino_origin_read.ts -> service/connections/types/trino":
      "reorg",
   "service/materialization/run/trino_row_stream.ts -> service/connections/types/trino_session":
      "reorg",
   "service/materialization/run/trino_row_stream.ts -> service/extracts/trino_describe":
      "reorg",
   "service/materialization/serve/collation/bigquery.ts -> service/connections/types/types":
      "reorg",
   "service/materialization/serve/collation/catalog_io.ts -> service/connections/bigquery_table_get":
      "reorg",
   "service/materialization/serve/leg.ts -> service/duckdb/ducklake_catalog_unavailable":
      "reorg",
   "service/materialization/serve/leg.ts -> service/query/query_router":
      "reorg",
   "service/materialization/serve/query_path.ts -> service/query/query_router":
      "reorg",
   "service/materialization/serve/served_copy_config.ts -> service/extracts/extract_rerooter":
      "reorg",
   "service/materialization/serve/served_copy_serve.ts -> service/duckdb/ducklake_catalog_unavailable":
      "reorg",
   "service/materialization/serve/served_copy_serve.ts -> service/extracts/extract_rerooter":
      "reorg",
   "service/materialization/simulated_build.ts -> service/connections/types/publisher":
      "reorg",
   "service/materialization/simulation_facts.ts -> service/connections/db_utils":
      "reorg",
   "service/materialization/simulation_facts.ts -> service/connections/types/ducklake":
      "reorg",
   "service/materialization/simulation_facts.ts -> service/connections/types/publisher":
      "reorg",
   "service/materialization/subselect.ts -> service/connections/types/sqlserver":
      "reorg",
   "service/model/compile_facts.ts -> service/entities/dim_index_entity_id":
      "reorg",
   "service/model/compile_facts.ts -> service/extracts/storage_rewrite":
      "reorg",
   "service/model/model_runtime.ts -> service/extracts/extract_rerooter":
      "reorg",
   "service/model/model_runtime.ts -> service/package/load/notebook_cell_wire":
      "reorg",
   "service/package/load/package_load_pool.ts -> service/duckdb/package_sandbox_use":
      "reorg",
   "service/package/load/package_load_pool.ts -> service/inputs/uncached_schema_read":
      "reorg",
   "service/package/load/package_load_pool.ts -> service/package_sources/types":
      "reorg",
   "service/package/load/package_load_worker.ts -> service/inputs/contract_schemas":
      "reorg",
   "service/package/load/package_load_worker.ts -> service/inputs/release":
      "reorg",
   "service/package/load/package_load_worker.ts -> service/skills/package_workflows":
      "reorg",
   "service/package/load/protocol.ts -> service/skills/package_workflows":
      "reorg",
   "service/package/load/protocol.ts -> service/versions/package_content_hash":
      "reorg",
   "service/package/load/served_content_sha.ts -> service/skills/package_workflows":
      "reorg",
   "service/package/load/served_copy_compile.ts -> service/extracts/extract_rerooter":
      "reorg",
   "service/package/model.ts -> service/compile/compile_restriction": "reorg",
   "service/package/model.ts -> service/extracts/extract_name": "reorg",
   "service/package/model.ts -> service/extracts/extract_reroot_query": "reorg",
   "service/package/model.ts -> service/extracts/extract_result_metadata":
      "reorg",
   "service/package/model.ts -> service/inputs/refusal": "reorg",
   "service/package/model.ts -> service/query/model_limits": "reorg",
   "service/package/model.ts -> service/query/model_query_compile": "reorg",
   "service/package/model.ts -> service/query/model_query_request": "reorg",
   "service/package/model.ts -> service/query/query_serving": "reorg",
   "service/package/model.ts -> service/query/query_target": "reorg",
   "service/package/package.ts -> service/connections/connection_digest_peers":
      "reorg",
   "service/package/package.ts -> service/duckdb/duckdb_hard_close": "reorg",
   "service/package/package.ts -> service/duckdb/package_sandbox_use": "reorg",
   "service/package/package.ts -> service/entities/explore_walk": "reorg",
   "service/package/package.ts -> service/entities/index_reach_record": "reorg",
   "service/package/package.ts -> service/entities/internal_types": "reorg",
   "service/package/package.ts -> service/extracts/describe_extract": "reorg",
   "service/package/package.ts -> service/extracts/extract_query_checks":
      "reorg",
   "service/package/package.ts -> service/extracts/extract_status_cache":
      "reorg",
   "service/package/package.ts -> service/extracts/extract_stored_upstreams":
      "reorg",
   "service/package/package.ts -> service/inputs/check_file": "reorg",
   "service/package/package.ts -> service/inputs/inputs_metrics": "reorg",
   "service/package/package.ts -> service/inputs/refusal": "reorg",
   "service/package/package.ts -> service/inputs/verdict": "reorg",
   "service/package/package.ts -> service/package_sources/github_url": "reorg",
   "service/package/package.ts -> service/sessions/cap_findings": "reorg",
   "service/package/package.ts -> service/skills/package_workflows": "reorg",
   "service/package/package.ts -> service/versions/package_content_hash":
      "reorg",
   "service/package/package.ts -> service/versions/version_file_hashes":
      "reorg",
   "service/package/stored_address_files.ts -> service/versions/package_content_hash":
      "reorg",
   "service/package/stored_address_files.ts -> service/versions/version_file_hashes":
      "reorg",
   "service/package/stored_address_port.ts -> service/connections/secret_free_digest":
      "reorg",
   "service/package_sources/gcs_source.ts -> service/connections/google_credentials":
      "reorg",
   "service/package_sources/git_source.ts -> service/connections/db_utils":
      "reorg",
   "service/query/model_serving.ts -> service/connections/statement_usage":
      "reorg",
   "service/query/model_serving.ts -> service/duckdb/ducklake_catalog_unavailable":
      "reorg",
   "service/query/model_serving.ts -> service/extracts/extract_pin": "reorg",
   "service/query/model_serving.ts -> service/extracts/extract_query_checks":
      "reorg",
   "service/query/model_serving.ts -> service/extracts/extract_result_metadata":
      "reorg",
   "service/query/model_serving.ts -> service/inputs/inputs_metrics": "reorg",
   "service/query/model_serving.ts -> service/inputs/refusal": "reorg",
   "service/query/query_execution.ts -> service/connections/statement_cancel":
      "reorg",
   "service/query/query_execution.ts -> service/connections/statement_usage":
      "reorg",
   "service/query/query_execution.ts -> service/duckdb/duckdb_spill": "reorg",
   "service/query/query_execution.ts -> service/duckdb/statement_timing":
      "reorg",
   "service/query/query_execution.ts -> service/duckdb/storage_read": "reorg",
   "service/query/query_timeout.ts -> service/connections/statement_cancel":
      "reorg",
   "service/server_root/environment_ports.ts -> storage/duckdb/DuckDBConnection":
      "reorg",
   "service/server_root/environment_store.ts -> service/connections/connection_public_view":
      "reorg",
   "service/server_root/environment_store.ts -> service/connections/db_utils":
      "reorg",
   "service/server_root/environment_store.ts -> service/duckdb/destination_sessions":
      "reorg",
   "service/server_root/environment_store.ts -> service/duckdb/duckdb_memory_budget":
      "reorg",
   "service/server_root/environment_store.ts -> service/duckdb/duckdb_memory_release":
      "reorg",
   "service/server_root/environment_store.ts -> service/inputs/inputs_metrics":
      "reorg",
   "service/server_root/environment_store.ts -> service/package/configured_publish_retry":
      "reorg",
   "service/server_root/environment_store.ts -> service/package/package_memory_governor":
      "reorg",
   "service/server_root/environment_store.ts -> service/package/publish_checks":
      "reorg",
   "service/server_root/environment_store.ts -> service/package/transient_retry":
      "reorg",
   "service/server_root/environment_store.ts -> service/sessions/instance":
      "reorg",
   "service/server_root/environment_store.ts -> service/versions/version_store":
      "reorg",
   "service/server_root/environment_store.ts -> storage/duckdb/DuckDBConnection":
      "reorg",
   "service/server_root/environment_store.ts -> storage/duckdb/schema": "reorg",
   "service/server_root/environment_store.ts -> storage/unusable_store":
      "reorg",
   "service/server_root/health.ts -> boot/instrumentation": "reorg",
   "service/server_root/store_rows_missing.ts -> service/versions/version_store":
      "reorg",
   "service/sessions/broker.ts -> service/connections/statement_cancel":
      "reorg",
   "service/sessions/duckdb_attach.ts -> service/connections/postgres_conninfo":
      "reorg",
   "service/sessions/postgres_sessions.ts -> service/connections/postgres_conninfo":
      "reorg",
   "service/sessions/sqlserver_sessions.ts -> settings/registry/timeouts":
      "reorg",
   "service/syncs/sync_schemas.ts -> service/connections/destination_overlap":
      "reorg",
   "service/syncs/sync_service.ts -> service/connections/connection_public_view":
      "reorg",
   "service/versions/manifest_location.ts -> service/package_sources/azure_blob":
      "reorg",
   "service/versions/version_file_hashes.ts -> service/extracts/glob_re":
      "reorg",
   "service/versions/version_service.ts -> service/inputs/binding_record":
      "reorg",
   "service/versions/version_service.ts -> service/package_sources/https_archive_source":
      "reorg",
   "service/versions/version_service.ts -> storage/duckdb/DuckDBConnection":
      "reorg",
   "service/versions/version_service.ts -> storage/postgres/catalog_health":
      "reorg",
   "usecases/connections.ts -> service/connections/connection_public_view":
      "reorg",
   "usecases/connections.ts -> service/connections/destination_overlap":
      "reorg",
   "usecases/query.ts -> service/compile/annotation_size": "reorg",
   "usecases/query.ts -> service/query/query_target": "reorg",
   "usecases/run_model_query.ts -> service/query/model_query_request": "reorg",
   "usecases/run_model_query.ts -> service/query/query_timeout": "reorg",
   "usecases/run_model_query.ts -> settings/registry/timeouts": "reorg",
};

const MODULES = Object.keys(MODULE_PUBLIC).sort((a, b) => b.length - a.length);
const moduleOf = (id) =>
   MODULES.find((m) => id === m || id.startsWith(`${m}/`));

/** True when `m` (a src-relative module id) is a module's internal file. */
export function isModuleInternal(m) {
   const mod = moduleOf(m);
   if (mod === undefined) return false;
   const entries = MODULE_PUBLIC[mod];
   if (entries === "open") return false;
   const rel = m === mod ? "index" : m.slice(mod.length + 1);
   return !entries.some((e) =>
      e.endsWith("/") ? rel.startsWith(e) : rel === e,
   );
}

/** R21, in IMPORT_DIRECTION_RULES' shape. */
export const MODULE_PUBLIC_RULE = {
   id: "R21",
   from: () => true,
   // `opts.ignoreAllowlist`: the ratchet's own spec asks whether a listed
   // pair still violates the rule.
   to: (m, f, _names, opts) => {
      if (
         !opts?.ignoreAllowlist &&
         Object.hasOwn(MODULE_PUBLIC_ALLOWLIST, `${f} -> ${m}`)
      )
         return false;
      const mod = moduleOf(m);
      if (mod === undefined) return false;
      // Inside its own module a file imports anything there.
      if (f.startsWith(`${mod}/`)) return false;
      return isModuleInternal(m);
   },
   allowTypeImports: false,
   message:
      "import a module through its public files (module_public.mjs), never its internals",
};
