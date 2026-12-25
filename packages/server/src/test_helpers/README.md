# test_helpers

## Purpose

Shared support for the server's tests: the `bun test` preloads, harnesses
that stand up real pieces of the server, fixture packages and models, fakes
for databases and network services, and small assertion helpers. Specs
under `src/` and the component and integration tests under
`packages/server/tests/` import from here.

Production code never imports it. It is not where test data lives
(`src/testdata/` and `packages/server/tests/fixtures/`), and it does not hold
the specs themselves, which sit beside the code they test. The materialization
conformance runners are in [`conformance/`](conformance/README.md). The
testing approach is in [testing-design.md](../../../../docs/testing-design.md).

## Interface

Every file exports helpers for specs; there is no index. The main groups:

**Preloads**, run before every spec by `packages/server/bunfig.toml`:

- [`duckdb_test_threads.ts`](duckdb_test_threads.ts): caps each DuckDB
  instance's thread pool, so a serial `bun test ./src` does not run out of
  threads.
- [`lock_order_checks.ts`](lock_order_checks.ts): turns on the lock-order
  check of `service/locks/` ([its README](../service/locks/README.md)), so a
  spec fails an out-of-order acquire. Production never loads it.
- [`prototype_leak_checks.ts`](prototype_leak_checks.ts): fails the spec
  that leaves a restored spy behind on a shared prototype.

**Server and app harnesses:**

- [`route_app.ts`](route_app.ts): the production main app
  (`createMainApp`) over controllers a test supplies; an unstubbed method
  throws.
- [`mcp_services.ts`](mcp_services.ts): the real controllers MCP takes,
  over a fake store.
- [`domain_harness.ts`](domain_harness.ts): a real `EnvironmentStore` over a
  temp root with a lock recorder, for the `domain_*_characterize` specs.
- [`storage_manager_stub.ts`](storage_manager_stub.ts),
  [`in_memory_version_registry.ts`](in_memory_version_registry.ts),
  [`store_fakes.ts`](store_fakes.ts),
  [`started_store.ts`](started_store.ts),
  [`temp_storage.ts`](temp_storage.ts),
  [`version_slots.ts`](version_slots.ts),
  [`version_slot_state.ts`](version_slot_state.ts),
  [`test_retrieval.ts`](test_retrieval.ts): stand-ins and accessors for an
  `EnvironmentStore`, its storage and its version slots.
- [`settings_env.ts`](settings_env.ts) and
  [`settings_probes.ts`](settings_probes.ts): one startup's settings
  sources, and how the settings contract table observes each setting.
- [`server_program.ts`](server_program.ts): the production sources as one
  type-checked TypeScript program, for the architecture specs that decide
  by type.

**Packages and models:**

- [`temp_package.ts`](temp_package.ts): a package on disk loaded through
  `Package.create` and the load worker pool, over an in-memory DuckDB.
- [`memory_duckdb.ts`](memory_duckdb.ts), [`test_file_url.ts`](test_file_url.ts),
  [`entities_support.ts`](entities_support.ts),
  [`serving_identity.ts`](serving_identity.ts),
  [`attached_cells.ts`](attached_cells.ts),
  [`text_address_packages.ts`](text_address_packages.ts).
- Governance: [`authorize_fixture.ts`](authorize_fixture.ts),
  [`governor.ts`](governor.ts),
  [`gate_shape_fixtures.ts`](gate_shape_fixtures.ts),
  [`gate_policy_frozen_rows.ts`](gate_policy_frozen_rows.ts).
- Retrieval and MCP: [`fcj_fixture.ts`](fcj_fixture.ts),
  [`fcj_index_fixture.ts`](fcj_index_fixture.ts),
  [`get_context_join_fixture.ts`](get_context_join_fixture.ts),
  [`get_context_llm_harness.ts`](get_context_llm_harness.ts),
  [`skill_tool_harness.ts`](skill_tool_harness.ts),
  [`skill_directory_replies.ts`](skill_directory_replies.ts), and
  `value_embeddings_fixture.json` (recorded embedding vectors for
  `retrieval/index/values_index.spec.ts`).

**Materialization:**
[`materialization_fixture.ts`](materialization_fixture.ts),
[`materialization_service_harness.ts`](materialization_service_harness.ts),
[`materialization_test_fixtures.ts`](materialization_test_fixtures.ts),
[`incremental_test_harness.ts`](incremental_test_harness.ts),
[`persist_corpus.ts`](persist_corpus.ts), [`corpus_plan.ts`](corpus_plan.ts),
[`persisted_result_fixture.ts`](persisted_result_fixture.ts),
[`extract_builds.ts`](extract_builds.ts), [`extract_lake.ts`](extract_lake.ts),
[`extract_query.ts`](extract_query.ts),
[`contract_fixture.ts`](contract_fixture.ts),
[`host_manifest.ts`](host_manifest.ts),
[`readable_table_name.ts`](readable_table_name.ts),
[`legacy_table_names.ts`](legacy_table_names.ts),
[`rollup_entity_ids.ts`](rollup_entity_ids.ts),
[`string_capability.ts`](string_capability.ts),
[`binary_collation_runtime.ts`](binary_collation_runtime.ts),
[`admission_io_spy.ts`](admission_io_spy.ts),
[`dialect_evidence.ts`](dialect_evidence.ts) (what backs each cell of the
dialect capability table).

**Fakes for databases and the network:**
[`fake_snowflake.ts`](fake_snowflake.ts),
[`bigquery_dry_run_stand_in.ts`](bigquery_dry_run_stand_in.ts) (with
`bigquery_dry_run_fixtures.json`), [`ducklake_fake.ts`](ducklake_fake.ts),
[`duckdb_fatal_fake.ts`](duckdb_fatal_fake.ts),
[`held_down_connection.ts`](held_down_connection.ts),
[`liveness_state.ts`](liveness_state.ts),
[`duckdb_prototype_spy.ts`](duckdb_prototype_spy.ts),
[`session_totals.ts`](session_totals.ts),
[`write_failure.ts`](write_failure.ts),
[`pre_ledger_store.ts`](pre_ledger_store.ts),
[`closing_listener.ts`](closing_listener.ts), [`stub_s3.ts`](stub_s3.ts),
[`signed_archive_server.ts`](signed_archive_server.ts),
[`ssh_tunnel_harness.ts`](ssh_tunnel_harness.ts),
[`fetch_stub.ts`](fetch_stub.ts), [`stored_zip.ts`](stored_zip.ts).

**Child-process fixtures**, run as a separate process because a case can
abort it: [`fatal_session_fixture.ts`](fatal_session_fixture.ts),
[`load_fixture.ts`](load_fixture.ts),
[`open_transaction_close_fixture.ts`](open_transaction_close_fixture.ts).

**Assertions and utilities:**
[`expect_refused.ts`](expect_refused.ts),
[`expect_warning.ts`](expect_warning.ts) (match a warning by `code` and
subject, never by its sentence), [`log_lines.ts`](log_lines.ts),
[`poll.ts`](poll.ts), [`restored_spies.ts`](restored_spies.ts),
[`rolled_back_transaction.ts`](rolled_back_transaction.ts),
[`metrics_harness.ts`](metrics_harness.ts) (an in-memory OpenTelemetry
meter), [`link_text.ts`](link_text.ts), [`thread_count.ts`](thread_count.ts).

A few helpers have their own specs here (`expect_refused.spec.ts`,
`expect_warning.spec.ts`, `log_lines.spec.ts`,
`rolled_back_transaction.spec.ts`, `server_program.spec.ts`); they run with
`bun run test:unit`.

## Domain model

None of its own. The helpers build or fake the server's own types
(`EnvironmentStore`, `Package`, `Model`, connections, version slots,
materialization plans) for specs to drive.

## Architecture

Most helpers prefer the real production path over hand-built objects:
`temp_package.ts` loads through the worker pool, `route_app.ts` mounts the
production app, `mcp_services.ts` uses the real controllers. Fakes are
narrow: a stub omits what it does not need, so an unexpected call fails
loudly.

ESLint exempts `test_helpers/` from the layer import-direction rule and the
module-state rule, and applies the no-drive-less-file-URL rule to it (build
file URLs with `test_file_url.ts`). Coverage ignores it (`bunfig.toml`). Its
place in the directory layout is in
[server-structure.md](../../../../docs/design/server-structure.md).

Imports in: anything in `src/`. Imported by: specs in `src/`, the tests
under `packages/server/tests/`, and
`packages/server/scripts/v1-cutover-conformance.ts` (through
`conformance/`).

## Where to start reading

1. `packages/server/bunfig.toml` and the three preloads it names.
2. [`temp_package.ts`](temp_package.ts): a real package for a spec.
3. [`route_app.ts`](route_app.ts): the REST app for a route spec.
4. [`expect_warning.ts`](expect_warning.ts): how specs assert on warnings.
