# run

## Purpose

Makes the tables a run's instructions name and records what it made. A run
claims its tables, builds each one (a stored table in the source's own
warehouse, an extract generation in its DuckLake destination), runs the key
checks, commits one manifest and reclaims what no manifest holds. This
directory also holds the module's warehouse SQL dispatch, the run store
access, the scheduler, and materialization's metrics and logs.

It does not decide what to build or where: that is the plan, in
[`../plan/`](../plan/). It does not answer queries from what it built: that is
[`../serve/`](../serve/) and the facade
([`../binding_lifecycle.ts`](../binding_lifecycle.ts),
[`../package_materialization.ts`](../package_materialization.ts)). The shared
vocabulary (mechanism, tier, address, generation, binding store) is defined in
[`../README.md`](../README.md) and [`../domain/README.md`](../domain/README.md);
the user contracts are [`docs/materialization.md`](../../../../../../docs/materialization.md)
and [`docs/extracts.md`](../../../../../../docs/extracts.md).

Two rules hold across the directory:

- Every log line carries an error by its code (`errorCodeOf`, in
  [`src/error_code.ts`](../../../error_code.ts)), never its message.
  [`../never_log_rule.spec.ts`](../never_log_rule.spec.ts) reads every logger
  call in the module and holds that.
- Every session on a storage destination is locked down to the destination's
  own data path (`lockDownDestinationSession`, in
  [`materialization_build_session.ts`](./materialization_build_session.ts))
  before any of its SQL runs.

## Interface

**Public files:** none; outside code enters through the parent module's public
files.

Outside `materialization/`, the server reaches `run/` through the barrel
[`../index.ts`](../index.ts) (lint rule R10). What the barrel re-exports from
here:

- [`materialization_service.ts`](./materialization_service.ts):
  `MaterializationService`, the run's front door: create a run (self-instructed
  or host-instructed), status, cancel, drop, and the load-time reclaim and
  resume. Called by the materialization controller,
  [`boot/main_server.ts`](../../../boot/main_server.ts) and the scheduler.
- [`materialization_scheduler.ts`](./materialization_scheduler.ts):
  `MaterializationScheduler`, which fires each package's declared schedules.
  Started by `boot/main_server.ts`.
- [`reclaimer.ts`](./reclaimer.ts): `Reclaimer`, `keptTablesResolverFor`.
- [`manifest_loader.ts`](./manifest_loader.ts): a fetched build manifest,
  split by tier, read from a file, GCS or S3 location within its bound. Also
  read by [`environment/environment.ts`](../../environment/environment.ts).
- [`run_history.ts`](./run_history.ts): `runStoreBindingResolverFor`, used by
  `server_root/environment_store.ts`.
- [`table_metadata_read.ts`](./table_metadata_read.ts),
  [`ducklake_table_stats.ts`](./ducklake_table_stats.ts): column metadata and
  table stats for the connection resource.
- [`upstream_schema_read.ts`](./upstream_schema_read.ts): a load's read of the
  native column types of the tables its sources read, used by `Package` and
  the package-load pool.
- [`live_upstream_types.ts`](./live_upstream_types.ts): the upstream types an
  incremental refresh compares, read live, used by `Package`.
- [`target_container_read.ts`](./target_container_read.ts): whether a table's
  container (dataset, schema) exists.
- [`cron_evaluator.ts`](./cron_evaluator.ts), `parseOwnedTableComment`
  ([`table_mark_sql.ts`](./table_mark_sql.ts)), `createStorageSchemas`
  ([`storage_admin.ts`](./storage_admin.ts)), `removeStaleBuildDirs`
  ([`materialization_build_session.ts`](./materialization_build_session.ts)),
  `snapshotsChangingTables` ([`extract_catalog.ts`](./extract_catalog.ts)),
  and a few statement builders from [`warehouse_sql.ts`](./warehouse_sql.ts).

Direct imports that bypass the barrel are allowlisted in
[`materialization_allowlists.mjs`](../../../../materialization_allowlists.mjs)
with the step that removes each: the controller and `main_server.ts` import
the service and scheduler; `service/admin/` imports the build session,
`storage_admin.ts` and `incremental_apply.ts`.

Inside `materialization/`, the facade and the simulated build read run
modules directly: `binding_lifecycle.ts` and `package_materialization.ts`
(manifest split, freshness index, schedule eligibility, column reads,
incremental upstreams), `simulated_build.ts` and `simulation_facts.ts`
(`run_plan.ts`, `run_instructions.ts`, key-check predictions, probes), and
`plan_lifecycle.ts` (`run_telemetry.ts`).

## Domain model

The records a run owns, persisted in the server's store
(`MaterializationRepository`, `MaterializationTargetRepository` in
[`storage/duckdb/`](../../../storage/duckdb/)):

- **Run** (a `materializations` row). Its status moves
  `PENDING → MANIFEST_ROWS_READY → MANIFEST_FILE_READY`, and any active status
  may go to `FAILED` or `CANCELLED`
  ([`run_status.ts`](./run_status.ts), `VALID_TRANSITIONS`). At most one run
  is active per package, or per version when the run writes only that
  version's tables (`lockVersion`), so versions build side by side (a
  unique index on `active_key`, `activeKeyFor` in
  `storage/duckdb/MaterializationRepository.ts`). A
  run is either self-instructed (a standalone run derives its own
  instructions, [`run_instructions.ts`](./run_instructions.ts)) or
  host-instructed (a host sends `buildInstructions`,
  [`materialization_instructed_run.ts`](./materialization_instructed_run.ts)).
  A running run keeps a lease alive; a run whose lease lapses is swept.
- **Target** (a `materialization_targets` row,
  [`target_checkpoints.ts`](./target_checkpoints.ts)): one per table the run
  builds. Phases `planned → building → built → swapping → swapped`, or
  `failed`; `parked` records a swap cut short. Each phase is written before the
  warehouse step it guards, so a later boot knows what an interrupted run left.
- **Manifest** ([`manifest_committer.ts`](./manifest_committer.ts)): one per
  run, the entries the run built or carried, committed and then bound for
  serving.
- **Resume** ([`run_resume.ts`](./run_resume.ts)): a standalone run a crash or
  shutdown interrupted is resumed once, as a new run linked by
  `metadata.resumeOf` / `resumedBy`. `swapped` targets are kept; the rest are
  repaired, then built. A host-instructed run is never resumed: the host
  re-sends it. See [`docs/local-state.md`](../../../../../../docs/local-state.md).
- **Ownership mark** ([`table_mark_sql.ts`](./table_mark_sql.ts),
  [`table_ownership.ts`](./table_ownership.ts)): the comment on a table an
  auto-run writes at an author's name, so a package only drops what it proves
  is its own.
- **Ledgers**: the incremental bound ledger
  ([`incremental_build.ts`](./incremental_build.ts)) and the key-check ledger
  that skips a proven repeat ([`inline_uniqueness.ts`](./inline_uniqueness.ts)).

## Architecture

### Components

One row per module, by area. A new mechanism is one more `MechanismBuilder`
in the run's walk, not a new pass; a new tier would sit beside `DatabaseTier`
with the same build, drop and key check.

#### Run orchestration

| Module                              | Responsibility                                                                                                                                           |
| ----------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `materialization_service.ts`        | The run's front door: create, status, stop, drop, the load-time reclaim and resume; takes its collaborators (`RunCollaborators`) through its constructor |
| `materialization_instructed_run.ts` | A run over host-sent instructions: resolving each instruction, the refusals, the gate each source was cleared by                                         |
| `input_refusals.ts`                 | What a run may not build because an input is refused, decided before it claims a table, and the entries that stay for it                                 |
| `run_instructions.ts`               | The instructions a self-instructed run derives, and its table names                                                                                      |
| `skip_unchanged_inputs.ts`          | Which due tables are built only from stored tables with no new data, and the skip reason                                                                 |
| `carried_hold.ts`                   | A standalone run's pre-run contract read: which tables it reads and when the run is derived again                                                        |
| `freshness_stamp.ts`                | Declared freshness windows stamped on a standalone run's entries, and which carried tables are past theirs                                               |
| `run_plan.ts`                       | `RunPlan`, the run's compiled view of a package's plan; the one module that imports `../plan/`                                                           |
| `run_lifecycle.ts`                  | A run's life in this process: every status write, the lease, cancellation, a background run's settle                                                     |
| `run_status.ts`                     | The run state machine as data: statuses, admitted transitions, a thrown run's outcome                                                                    |
| `run_resume.ts`                     | Resuming, once, a standalone run a crash or shutdown interrupted, and which tables the resume keeps                                                      |
| `run_history.ts`                    | The unbounded read of a package's run history, and `runStoreBindingResolverFor`                                                                          |
| `resolve_environment.ts`            | An environment's name resolved to its stored id                                                                                                          |
| `materialization_scheduler.ts`      | Fires each package's declared schedules                                                                                                                  |
| `schedule_eligibility.ts`           | Which versions a package's schedule arms, shared by the scheduler and status                                                                             |
| `cron_evaluator.ts`                 | Evaluates a 5-field cron expression in UTC                                                                                                               |

#### The walk and the database tier

| Module                       | Responsibility                                                                                                                                                          |
| ---------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `run_walk.ts`                | The run's one walk of its build graph: each table after the run's tables it reads, handed to its mechanism's `MechanismBuilder`; a cancel stops it before the next node |
| `instructed_build.ts`        | `InstructedBuild`: the stored tables' builder and the run's walk, settled into entries and failures                                                                     |
| `tier.ts`                    | The database build's request and site, and the table it drops and key it checks (`DatabaseTier`)                                                                        |
| `source_build.ts`            | One source's build: render, classify its stored upstreams, then the database tier                                                                                       |
| `build_upstreams.ts`         | What a build needs about its stored upstreams, and the refusal of one at the wrong tier                                                                                 |
| `database_build_strategy.ts` | The database tier: a delta, else a staging CTAS and swap in the source's warehouse; a table's drop and key check                                                        |
| `managed_build.ts`           | The database tier's build on a managed DuckLake connection, in a build-scoped read-write session                                                                        |
| `already_built.ts`           | A re-sent instruction for a build that already happened: its entry from the run store or the table's build stamp                                                        |
| `cut_swap.ts`                | Settling a two-rename swap cut short at a table                                                                                                                         |
| `fence_in_place.ts`          | The host's fence at an in-place write on Postgres or DuckDB: makes the schema's fence table and runs its statements first inside the write's own transaction            |
| `build_table_names.ts`       | The staging and backup names a build writes beside its table, and an auto-run's table name                                                                              |
| `database_column_read.ts`    | Batched, bounded, timed reads of each table's columns from its warehouse                                                                                                |
| `database_schema_capture.ts` | The `schema` a built or carried database entry carries                                                                                                                  |
| `database_native_types.ts`   | A database table's columns as the warehouse's catalog types them                                                                                                        |
| `column_contract_capture.ts` | A built table's column contract, read over the table its build wrote                                                                                                    |
| `upstream_schema_read.ts`    | A load's read of the native column types of the tables its sources read, kept until a reload or publish                                                                 |
| `target_container_read.ts`   | Whether a table's container (dataset, schema) exists, per dialect, failing open                                                                                         |

#### Incremental

| Module                          | Responsibility                                                                         |
| ------------------------------- | -------------------------------------------------------------------------------------- |
| `incremental_build.ts`          | The run-level half of incremental materialization: seed or delta, and the bound ledger |
| `incremental_apply.ts`          | Generating and applying a delta: bounds, probes, range replace and merge               |
| `incremental_delta_strategy.ts` | A database incremental table's bounded delta, or `undefined` for a full rebuild        |
| `incremental_upstream.ts`       | An incremental extension table's refresh over its parent's table                       |
| `live_upstream_types.ts`        | The upstream column types a refresh compares with those its last full build recorded   |

#### Extracts

| Module                        | Responsibility                                                                                                                               |
| ----------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------- |
| `extract_build.ts`            | An extract's generations and the extract mechanism's builder (`extractBuilder`): each written once, full or chained, or committed as a delta |
| `extract_auto_orders.ts`      | A standalone run's extract orders: each extract's next generation, extended or full                                                          |
| `extract_catalog.ts`          | The commit protocol on a DuckLake destination: site, head table, write-once, tagged commit, confirming a commit                              |
| `extract_delta.ts`            | An incremental generation's commit: head checked, mark derived, delta merged or range-replaced                                               |
| `extract_build_errors.ts`     | How an extract build fails, and the `SourceFailure` each error becomes                                                                       |
| `extract_origin_read.ts`      | Which origins an extract reads, and each origin's exact read and checks                                                                      |
| `origin_read_checks.ts`       | What every exact read shares: check columns, BIGINT bounds, the `extract-precision-lost` finding                                             |
| `duckdb_origin_read.ts`       | DuckDB's exact read: values the copy cannot hold flagged by a failing check                                                                  |
| `snowflake_origin_read.ts`    | Snowflake's exact read: timestamps via epoch microseconds, a sub-microsecond check                                                           |
| `mysql_origin_read.ts`        | MySQL's exact read: utf8mb4 text, widened DECIMALs, zero-date and backslash checks                                                           |
| `databricks_origin_read.ts`   | Databricks' exact read: exact types written as text at the origin                                                                            |
| `sqlserver_origin_read.ts`    | SQL Server's exact read: exact text for decimals, money, bigint, dates; a sub-microsecond check                                              |
| `trino_origin_read.ts`        | Trino's exact read: zoned timestamps to UTC, cast rows, a sub-microsecond check                                                              |
| `extract_staged_build.ts`     | A generation from an origin with no passthrough: described, staged, checked, written once or as a delta                                      |
| `staged_origin_read.ts`       | The staged read: origin rows streamed to newline-delimited JSON and read back with described types                                           |
| `staged_origin_refusal.ts`    | A staged read the origin's configuration refuses, reported as a refusal                                                                      |
| `trino_row_stream.ts`         | A Trino origin's rows, page by page, numbers as source text                                                                                  |
| `databricks_build_session.ts` | The session a build reads a Databricks origin on, checked to be in UTC                                                                       |
| `stored_table_facts.ts`       | An extract table's live files and bytes after its build                                                                                      |
| `ducklake_metadata.ts`        | Reading a DuckLake catalog's metadata tables: a live table's id                                                                              |
| `ducklake_table_stats.ts`     | A DuckLake table's stats from its catalog's metadata, never a count                                                                          |

#### Build sessions and cost

| Module                             | Responsibility                                                                                              |
| ---------------------------------- | ----------------------------------------------------------------------------------------------------------- |
| `materialization_build_session.ts` | Build-scoped DuckDB sessions on a destination, each locked down to its data path (`withDestinationSession`) |
| `passthrough_build.ts`             | Each passthrough source type's part in an extract build, by connection type                                 |
| `build_query_tag.ts`               | The query metadata a build's and a run's statements carry                                                   |
| `build_read_cost.ts`               | What a build read from the warehouse, from session history                                                  |
| `billed_read_error.ts`             | The failure of an extract build whose billed read was not captured (`billed_read_lost`)                     |
| `build_session_wait.ts`            | How long a build statement waits for a session of its connection's `build` pool                             |

#### Key checks

| Module                 | Responsibility                                                               |
| ---------------------- | ---------------------------------------------------------------------------- |
| `inline_uniqueness.ts` | The join_one and pair key checks, and the ledger that skips a proven repeat  |
| `rollup_key_checks.ts` | Which key checks a rollup's build runs, shared with the simulated build      |
| `key_type_probe.ts`    | A described (never run) key type probe: mixed `HUGEINT` / `UHUGEINT` keys    |
| `pair_leaf_gate.ts`    | Refusing a view or query over a pair table whose leaf key check did not pass |

#### Commit, claims, ownership and reclaim

| Module                   | Responsibility                                                                                       |
| ------------------------ | ---------------------------------------------------------------------------------------------------- |
| `manifest_committer.ts`  | A run's manifest, from commit to serving                                                             |
| `omitted_in_run.ts`      | What a run's `metadata` lists of the files it went without and the sources its plan lost             |
| `left_out.ts`            | The model files a run goes without: who declares each table, and the tables kept for them            |
| `manifest_loader.ts`     | A fetched build manifest split by tier, read from a file, GCS or S3 location within its bound        |
| `target_checkpoints.ts`  | The run's `materialization_targets` rows: planned, then each phase written before its warehouse step |
| `target_repair.ts`       | What an interrupted run left in its warehouse, settled from its targets before its reclaim           |
| `orphan_statements.ts`   | Finding and cancelling warehouse statements a dead process left running                              |
| `table_claims.ts`        | Which tables an active run writes, so two runs never write one at once (the table lock)              |
| `table_ownership.ts`     | Who owns a table an auto-run writes at an author's name (the owned-name lock)                        |
| `table_mark_sql.ts`      | The ownership mark on a table, and reading it back                                                   |
| `stamped_generations.ts` | A standalone run's generations minted past the build stamps on the tables it replaces                |
| `table_site.ts`          | Where a table's marks are read: its connection, or a session on its destination                      |
| `reclaimer.ts`           | Dropping tables no manifest holds, applying the table ledger's rules                                 |
| `storage_admin.ts`       | A destination's tables outside a build: drop, schema listing, DuckLake file cleanup                  |
| `table_metadata_read.ts` | The connection resource's column metadata and table stats                                            |

#### Shared leaves

| Module                    | Responsibility                                                                                           |
| ------------------------- | -------------------------------------------------------------------------------------------------------- |
| `warehouse_sql.ts`        | Dispatches dialect-specific SQL text to the dialect rows in `sql/`                                       |
| `run_telemetry.ts`        | Every run and build event and counter (lint rule H7: no other run module imports the metrics)            |
| `build_failure_class.ts`  | Whether retrying a failed build could succeed                                                            |
| `real_columns_record.ts`  | Records with a build which columns of the tables it read are stored columns, as read before and after it |
| `connection_redaction.ts` | An error message with its connections' credential values removed                                         |

### Subdirectories

- [`passthrough/README.md`](./passthrough/README.md): each passthrough source
  type's engine-specific part in an extract build (BigQuery, Snowflake,
  Postgres), reached through `passthrough_build.ts`.
- [`sql/README.md`](./sql/README.md): one row of pure SQL-text functions per
  warehouse dialect, indexed by `sqlOf` and dispatched by `warehouse_sql.ts`.
  Adding a dialect starts there and in
  [`../domain/dialect.ts`](../domain/dialect.ts).

### Concurrency

Runs execute in the background; cancellation is
cooperative through an `AbortController`. Run code takes its locks in rank
order ([`service/locks`](../../locks/README.md); the full order is
[`docs/design/server-domain.md` §2](../../../../../../docs/design/server-domain.md#2-locks)):
the package lock, then the version lock (and its files and placement locks),
then the table lock (`TableClaims.withTableLock`, rank `tableSet`, per
package), then the owned-name lock (`withOwnedNameLock` in
`table_ownership.ts`, rank `tableName`, per table). While an owned-name lock is held,
neither the table lock nor another owned-name lock may be taken
(`assertNoOwnedNameHeld`; the build's own SQL still runs under it); a caller's drop uses `withOwnedNameLockOrRefuse` so a
long build never stalls it. The version reclaim, its retry
(`retryVetoedReclaims`) and the owed reclaim release the table lock before
their DROPs (`TableClaims.withDropClaims`); the other reclaims drop under every
lock they hold.

### Dependencies

In: `../domain/`, `../text/`, `../host.ts`, and `../plan/` through
`run_plan.ts` alone (rule R8: `plan/`, `run/` and `serve/` never import one
another; the exceptions are allowlisted). Outside the module it uses the
store (`storage/`), connections, sessions, locks, DuckDB helpers, the logger
and metrics. Out: the barrel `../index.ts`, the facade, the simulated build,
and the allowlisted callers named under Interface.

## Where to start reading

1. [`materialization_service.ts`](./materialization_service.ts): the class
   comment and `RunCollaborators`.
2. [`instructed_build.ts`](./instructed_build.ts) with
   [`run_walk.ts`](./run_walk.ts): how one run builds its tables.
3. [`target_checkpoints.ts`](./target_checkpoints.ts) and
   [`run_resume.ts`](./run_resume.ts): what a run records and how a crash is
   recovered.
4. [`reclaimer.ts`](./reclaimer.ts): what happens to tables no manifest holds.
