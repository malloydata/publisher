# duckdb

## Purpose

Publisher's own DuckDB instances, the ones behind package sandboxes,
environment `duckdb`/`ducklake`/`motherduck` connections, storage
destinations and builds. This directory decides how they run: one instance
per database file, the lockdown every instance runs under, what each session
is set up with, one statement at a time per connection, memory accounting and
release, closing a retired instance at once, and what a query read from a
storage destination.

It does not build connections or decide which ones exist; that is
[`connections/`](../connections/README.md), whose `connection.ts` installs the
patches defined here. It is not the catalog store's DuckDB driver, which is
`storage/duckdb/`. Per-type attach logic (DuckLake, Postgres) lives in
[`connections/types/`](../connections/types/README.md).

## Interface

**Public files:** `duckdb_file_names.ts`, `duckdb_instance_sharing.ts`,
`duckdb_lockdown.ts`, `duckdb_old_sql_forms.ts`, `duckdb_schema_names.ts`,
`duckdb_session_setup.ts`, `duckdb_star_pattern.ts`, `duckdb_type_names.ts`,
`idle_instance.ts` and `no_duckdb_here.ts`.

Other files are imported from outside only on allowlisted edges.

- [`duckdb_lockdown.ts`](./duckdb_lockdown.ts): the option sets an instance
  opens with (`sandboxedDuckDBOptions`, `localLockedDuckDBOptions`,
  `networkedDuckDBOptions`), `installDuckDBStatementLockdown`, and temp and
  secret directory cleanup. Used by `package/` (the sandbox),
  `connections/` and `connections/types/`, `admin/`, `extracts/`,
  `logs/`, `materialization/run/`, `materialization/serve/collation/` and
  `boot/`.
- [`duckdb_old_sql_forms.ts`](./duckdb_old_sql_forms.ts): `duckDBOldForms`,
  where SQL uses a form that DuckDB 2 reads as 1.5 did only under Publisher's
  options. Used by `model/` for its warnings.
- [`duckdb_star_pattern.ts`](./duckdb_star_pattern.ts): `fewerColumnsNote`
  and `unnamedColumnNote`, what a load error adds for SQL that picks columns
  by a pattern or leaves an expression unnamed. Used by `model/` and
  `inputs/`.
- [`duckdb_session_setup.ts`](./duckdb_session_setup.ts):
  `applySessionResourceLimits`, `applyExtensionSessionSettings`,
  `installAndLoadExtension`, `escapeSQL`, `runSQLRows`. Used by
  `connections/`, `connections/types/`, `admin/`, `package/`,
  `materialization/run/` and `materialization/run/passthrough/`.
- [`duckdb_instance_sharing.ts`](./duckdb_instance_sharing.ts):
  `installDuckDBInstanceSharing`, `withDuckDBIsolationScope`,
  `retireDuckDBFile`, `canonicalDuckDBFile`. Used by `connections/`,
  `package/`, `environment/`, `server_root/`, `materialization/run/` and
  `boot/`.
- [`duckdb_type_names.ts`](./duckdb_type_names.ts): `renamedTypes`,
  `renamedColumnsOf`, the column types DuckDB 2.0 names otherwise than 1.x.
  Used by `inputs/`.
- [`duckdb_schema_names.ts`](./duckdb_schema_names.ts):
  `installDuckDBTypeNames`, a schema read's types as 1.x named them. Used by
  `connections/`.
- [`duckdb_file_names.ts`](./duckdb_file_names.ts): `namesFile`,
  `isTableHandle`, `hasUrlScheme`. Used by `extracts/`, `inputs/` and
  `materialization/run/`.
- Also imported from outside (directories, production code):
   - `single_select.ts` (`assertSingleSelect`): `admin/`, `connections/`,
     `controller/`, `extracts/`, `materialization/run/`.
   - `storage_read.ts` (`beginStorageRead`): `connections/`, `governance/`,
     `materialization/run/`, `query/`.
   - `duckdb_hard_close.ts`: `boot/`, `connections/`, `environment/`,
     `package/`, `materialization/run/`.
   - `duckdb_spill.ts`: `connections/`, `materialization/run/`, `query/`.
   - `duckdb_statement_gate.ts`: `connections/`, `materialization/run/`.
   - `statement_timing.ts`: `boot/`, `connections/`, `query/`.
   - `package_sandbox_use.ts`: `compile/`, `controller/`, `package/`,
     `package/load/`, `retrieval/index/`.
   - `ducklake_catalog_unavailable.ts`: `connections/`, `connections/types/`,
     `materialization/serve/`, `query/`.
   - `destination_session_pool.ts`: `connections/`; `destination_sessions.ts`:
     `connections/`, `server_root/`.
   - `duckdb_memory_budget.ts`: `server_root/`; `duckdb_memory_release.ts`:
     `server_root/`, `boot/`; `duckdb_instance_memory.ts`: `boot/`.

## Domain model

- **Instance** (`DuckDBActiveInstance`): one native DuckDB database. There is
  one per database file per process. Opening a file that an instance holds
  for another environment, package or connection, or with different
  open-time settings, is refused (`DuckDBFileScopeConflictError`,
  `DuckDBInstanceSettingsChangedError`).
  An instance moves from open, to retired (draining in-flight calls), to
  closed by `disconnectSync` (`HardCloseOutcome`, `DeadInstanceOutcome`).
- **Isolation scope** (`DuckDBIsolationScope`): the scope a connection opens
  its instance under, carried by `withDuckDBIsolationScope`.
- **Lockdown tier**: sandboxed (`securityPolicy: "sandboxed"`), local locked,
  or networked (`NetworkedDuckDBKind`), chosen by what an instance needs. See
  [`docs/security-posture.md`](../../../../../docs/security-posture.md).
- **Destination session pool** (`DestinationSessionPool`): several sessions on
  one storage destination's instance, so reads over it run side by side.
- **Memory**: each instance's `memory_limit` cap
  ([`duckdb_instance_caps.ts`](./duckdb_instance_caps.ts)), their sum against
  the ceiling (`DuckDBMemoryCommitment`, `DuckDBMemoryOvercommit`), the
  buffer manager's own reading (`DuckDBMemorySnapshot`), and the allocator's
  flush while queries run (`startPeriodicDuckDBFlush`).
- **Statement timing** and **storage read** (`StatementTiming`,
  `StorageRead`): where a metered statement's time went, and the bytes, files
  and row groups a query read from a destination, for the
  [access record](../../../../../docs/access-record.md).
- **Package sandbox use** (`PackageSandboxOpenTrigger`): why a package's
  sandbox opened, and when it last served a query. Telemetry only.

## Architecture

| Group                | Files                                                                                                                                                                                                                                  |
| -------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Instances            | [`duckdb_instance_sharing.ts`](./duckdb_instance_sharing.ts), [`duckdb_hard_close.ts`](./duckdb_hard_close.ts)                                                                                                                         |
| Security             | [`duckdb_lockdown.ts`](./duckdb_lockdown.ts), [`duckdb_introspection.ts`](./duckdb_introspection.ts) (names caller SQL may not use), [`single_select.ts`](./single_select.ts)                                                          |
| Sessions             | [`duckdb_session_setup.ts`](./duckdb_session_setup.ts), [`duckdb_statement_gate.ts`](./duckdb_statement_gate.ts), [`duckdb_spill.ts`](./duckdb_spill.ts), [`statement_timing.ts`](./statement_timing.ts)                               |
| Storage destinations | [`destination_session_pool.ts`](./destination_session_pool.ts), [`destination_sessions.ts`](./destination_sessions.ts), [`storage_read.ts`](./storage_read.ts), [`ducklake_catalog_unavailable.ts`](./ducklake_catalog_unavailable.ts) |
| Memory               | [`duckdb_instance_caps.ts`](./duckdb_instance_caps.ts), [`duckdb_memory_budget.ts`](./duckdb_memory_budget.ts), [`duckdb_instance_memory.ts`](./duckdb_instance_memory.ts), [`duckdb_memory_release.ts`](./duckdb_memory_release.ts)   |
| Sandbox telemetry    | [`package_sandbox_use.ts`](./package_sandbox_use.ts)                                                                                                                                                                                   |
| Idle close           | [`idle_instance.ts`](./idle_instance.ts): closes a package's own instance five minutes after its last use.                                                                                                                             |

**Patches.** Five modules wrap `@malloydata/db-duckdb`'s connection, each
with an `install…` function that `connections/connection.ts` calls at import,
in this order: instance sharing, statement gate, hard close, statement
lockdown, spill marking. The gate goes before the hard close so a queued
statement counts as in flight; spill marking goes last so it sees the error
the caller gets.

**Concurrency.** Three lock kinds from [`locks/`](../locks/README.md):
`duckdbInstance` (rank 93, per instance, in `duckdb_lockdown.ts`), which
serializes an instance's lockdown and attach steps; `duckdbSetup` (rank 94, per
instance, in `duckdb_instance_sharing.ts`), which runs the setups of the
connections on an instance Malloy locks one at a time, so the second finds it
locked and joins it; and `statementGate` (rank
96, per connection, in `duckdb_statement_gate.ts`), which holds each
statement, and each stream to its end, behind the one before it. The other
module state is weak maps keyed by instance or connection, and process-wide
maps of open files and pending moves in `duckdb_instance_sharing.ts`.
`statement_timing.ts` and `package_sandbox_use.ts` carry context in
`AsyncLocalStorage`. Every blocking DuckDB call runs on the process's native
pool; `destination_sessions.ts` warns when destination sessions could exceed
it.

**Persistence.** No catalog-store records. It touches files: each instance's
temp and secret directories (created, removed when abandoned or retired), and
the move-aside of a deleted connection's DuckDB file, which
`retireDuckDBFile` orders against the instance that holds it.

**Dependencies in:** `locks/`, `connections/` (`connection_type`,
`managed_catalog_scope`, `statement_cancel`), `core/` (`quoting`,
`bounded_sql`), `model/author_sql_inventory`, `address/digest`, the `src/`
root (logger, errors, config, settings, telemetry), `@malloydata/db-duckdb`
and `@duckdb/node-api`.

## Where to start reading

1. [`duckdb_instance_sharing.ts`](./duckdb_instance_sharing.ts): one instance
   per file.
2. [`duckdb_lockdown.ts`](./duckdb_lockdown.ts): the policies an instance runs
   under.
3. [`duckdb_statement_gate.ts`](./duckdb_statement_gate.ts) with
   [`statement_timing.ts`](./statement_timing.ts): one statement at a time.
4. [`duckdb_hard_close.ts`](./duckdb_hard_close.ts): retiring an instance.
