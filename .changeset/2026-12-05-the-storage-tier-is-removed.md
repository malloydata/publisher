---
"@malloy-publisher/server": minor
---

The storage tier is removed: a stored table builds only in its source's own connection

Publisher no longer builds or serves a table in a storage destination, except an extract's. A
`storage=` declaration is rewritten into an extract (see the entry above), and every other stored
table (`#@ persist`, `#(materialize)`, a rollup, a persisted view or named query) is built in its
source's own connection and served from there. A storage destination now holds only extracts, and
backs managed DuckLake catalogs.

**What breaks, and what a host must change.**

- **`BuildInstruction.destination` on a stored table is refused.** A build instruction that names
  `destination` for a source that is not an extract answers 400 `BUILD_INSTRUCTIONS_INVALID`, and
  its message names `BuildInstruction.destination`. Omit `destination`: the source builds in its own
  connection. An extract's instruction still names the storage destination over its target
  catalog, as before.
- **A persist source on a managed database is a database build.** A host that sent
  `destination=<the managed database>` for a `#@ persist` or `#(materialize)` source whose own
  connection is that managed database (a same-catalog build into its `materialized` schema) must
  now send no `destination`. The table is built in the source's own connection, at the name the
  plan gives it, like any database table.
- **`LedgerEntry.storageDestinationName` and `ManifestReference.storageDestinationName` are
  refused**, each with a 400 naming the field, and `ManifestReference.schema` is gone. Omit them.
- **A manifest entry for a stored table that names a storage destination is not bound.** Such an
  entry, written by an earlier release's storage build, serves nothing: its source answers live
  until the host builds it in its own connection and binds the new entry. Extract entries are bound
  as before.
- **The `DELETE …/storageDestinations/{destinationName}/schemas/{schemaName}/tables/{tableName}`
  route (`delete-storage-destination-table`) is removed.** Drop a destination's table through the
  admin API (`DELETE /catalogs/{catalog}/schemas/{schema}/tables/{table}`), or an extract
  generation through `drop-storage-materialized-table`.
- **Wire values removed:** the `storage` tier (on `RefusedSource.tier`, `MaterializationItem.tier`,
  the `/status` digest and the path report's server), `Package.storageServeBindings` and
  `PackageServingState.storageServeBindings` (and the `StorageServeBinding` schema), and
  `PersistSourcePlan.joinedTerms` (only a `storage=` table read it; a join to a given-scoped source
  is still served from the database table, with the joined source's givens applied per caller at
  read, as live applies them).
  An extract's refusal reports `RefusedSource.tier` `extract`.
- **In the v1 API, `PersistedSource.destinationName` is removed**, with the `storage` value of the
  tier enums (the served answer's tier and `RefusedSource.tier`). A persisted source builds in its
  own connection, so there is no destination to report. `TableAddress.destinationName` stays, and
  now names only an extract's table.
- **Refusal reason `storage_source_unsupported` is renamed `managed_author_sql`.** It is the reason
  a source on a `managed` DuckLake connection that carries author SQL (an `.sql()` source, a `sql_*`
  expression, or a file or URL read as a table) is refused, on `RefusedSource.reason` and the
  `publisher_materialization_eligibility_refused_total` metric's `reason` label. A client that
  switches on the old value should switch on the new one; which sources are refused is unchanged.
- **The `PUBLISHER_PERSIST_ADDRESS_INCLUDES_DESTINATION` setting** (`persist.addressIncludesDestination`)
  is retired: it is ignored, with a startup warning.

**Behaviour that changes with it.**

- **Incremental refresh on DuckDB.** An incremental `#@ persist` or `#(materialize)` source on a
  DuckDB connection is built and served in that connection, a full build then deltas, with
  `merge_key=`, `lookback=`, late-row checks and `--reseed` as on Postgres. It was refused at plan
  as `incremental_unsupported`.
- **An incremental pair table rebuilds in full.** A pair table (`inline=` on a join_many) has no
  incremental delta in a database table: its `refresh="incremental"` is accepted, the table is
  rebuilt in full on each refresh and served, and `materialize-pair-full-refresh` says so.

Tables an earlier release built in a storage destination are not dropped by Publisher. Reclaim them
through the admin API once nothing binds them.
