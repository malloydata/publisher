<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.28

0.28.0 is a breaking minor. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses or warns.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request shapes and response fields.
3. [Operators](#3-operators): settings, startup, logs and metrics.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change. Most rows below are deprecations that reached their `removeIn` in
the [deprecation register](deprecations.md); each was counted by
`publisher_deprecated_usage_total` on 0.27.x.

## 1. Package authors (models)

## 2. API clients and hosts

| Field                                                                                                                                                                        | 0.27.x                                                                                | 0.28.0                                                                                                                                                                                                                                                                      | What to do                                                                                                                                                                                                     |
| ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A stored table's build instruction (`POST …/packages/{pkg}/materializations`) with no top-level `generation`                                                                 | Accepted from 0.27.2, optional; an entry without one was written                      | 400 `BUILD_INSTRUCTIONS_INVALID`, as an extract's without one is                                                                                                                                                                                                            | Send `generation` on every instruction: an integer of 1 or more, your number for this build, monotonic per the address the table is built at                                                                   |
| `generation` on the manifest entry a stored build writes                                                                                                                     | The instruction's, written back; none for an incremental refresh that applied nothing | The build that last wrote the table: a refresh that applied nothing, a carried and a reused entry keep the previous one; a delta is a new one. A standalone run mints its own, one past the largest its run store knows at the address                                      | Do not expect every instructed address to report the number you sent. A stored entry's generation names a build, not a table to roll back to: binding an older stored entry again reads the newer build's rows |
| Which build of a stored table the wire names: `builtFrom[]`, an extract's stored `extract.upstreams[]` entry, the serve verdict's `table`, the incremental ledger's `parent` | `builtAt`                                                                             | Also `generation` (written whenever the entry read names one); `builtAt` is optional on `ExtractUpstreamStoredTable`, and provenance only                                                                                                                                   | Compare builds by `(builtAddress, generation)`, never by `builtAt`; generations of different addresses are never compared                                                                                      |
| `generation` on a `referenceManifest` entry                                                                                                                                  | Accepted, carried, read for nothing                                                   | Carried onto the run's manifest, and named in the `builtFrom` of a build over it                                                                                                                                                                                            | Echo it on every reference whose entry carries one: one without it costs its readers a rebuild, never a wrong row                                                                                              |
| A bound stored table's manifest entry with no top-level `generation` (one written before 0.28.0)                                                                             | Valid                                                                                 | Still read, as a build of its own (never the same build as an entry that names one); counted (`stored_entry_without_generation`) and logged once per package and address (`deprecated-stored-entry-without-generation`). Refused in 0.29.0, with the stale-generation fence | Bind the entries 0.28.0 builds write, each with its generation, and keep `generation` on every stored entry you store and echo                                                                                 |
| `targets` on `GET …/materializations/{materializationId}`                                                                                                                    | Absent                                                                                | Each table the run builds and how far its build got (`phase`, `address`, `generation`, `stagingTableName`, `statementHandles`, `deltaRange`, and the `entry` once `swapped`); host-only, absent from a listing, `[]` for a run recorded before 0.28.0                       | Nothing; read it to see which tables an interrupted run left part-built                                                                                                                                        |
| `reused` on a manifest entry                                                                                                                                                 | Absent                                                                                | `already_built` when the run built nothing because the same generation of the same address into the same table was already built: the recorded build's entry, or one read back from the table its build stamp proves (`buildDurationMs`, `queryCostBytes` null)             | Treat it as the build you asked for, already done; do not count it as a rebuild                                                                                                                                |
| A re-sent instruction for an incremental table that only the table's stamp proves was built                                                                                  | Rebuilt or advanced as the echoed ledger said                                         | Rebuilt in full (`refresh: "full"`): its boundary cannot be proven from the table                                                                                                                                                                                           | Nothing; expect a reseed where you re-send to another runner                                                                                                                                                   |
| A delta whose echoed ledger describes an older build than the table's build stamp names                                                                                      | Applied from the echoed boundary                                                      | Rebuilt in full (`refresh: "full"`, step reason `table_rebuilt_since_ledger`)                                                                                                                                                                                               | Echo the ledger of the newest entry you received; `builtGeneration` is a new opaque ledger key, echoed with the rest                                                                                           |

## 3. Operators

### The run store

| Change                                         | 0.28.0                                                                                                                                                                                                                                                               | What to do                                                                                                                             |
| ---------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------- |
| Store migration `0030_materialization_targets` | A new table, applied at boot on `publisher.db` and on a catalog on Postgres: a run records each table it builds there, each phase before the warehouse step it guards. A phase the store cannot take fails that table's build, with the previous table still serving | Nothing; 0.27.x ignores the table, so a rollback opens the store. See [local-state.md](local-state.md#what-a-run-records-as-it-builds) |

### Warehouse tables

| Change                                                                           | 0.28.0                                                                                                                                                                               | What to do                                                                                                                    |
| -------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------- |
| A stored table's ownership mark (its comment, or a BigQuery table's description) | Also names the build that wrote it: `build=<address, 12 characters>:<generation>[:r]`                                                                                                | Nothing. 0.27.x reads such a mark as no mark, so do not roll back to 0.27.x: 0.28.0 is a no-rollback release (a cold rebuild) |
| A stored build's staging table name                                              | `<name>_<address, 8 characters>g<generation, 3 base-36 characters>` (0.27.x: `<name>_<address, 12 characters>`), the same length                                                     | A tool that recognizes staging tables by name needs the new pattern                                                           |
| A swap cut short between its two renames (off Postgres and DuckDB)               | Repaired at the package's next load or run: the previous table goes back under its name                                                                                              | Nothing                                                                                                                       |
| A build statement a dead process left running                                    | Cancelled at the package's next load or run (Postgres, BigQuery with a `location`, Snowflake), its staging table dropped only once nothing runs; elsewhere the staging table is kept | On BigQuery, set the connection's `location` so its jobs can be found                                                         |

### Metrics

| Metric                                                                                  | 0.28.0                                                                                                    |
| --------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------- |
| `publisher_deprecated_usage_total{feature="stored_entry_without_generation"}`           | New: a bound stored entry that names no generation, per bind                                              |
| `publisher_materialization_incremental_step_total{reason="table_rebuilt_since_ledger"}` | New `reason`: a delta rebuilt in full because the table's build stamp names a newer build than its ledger |

### Rolling back

0.28.0 is a no-rollback release: rolling back is a cold rebuild. 0.27.x reads a stored table's mark
that carries a build stamp as no mark at all. A host that sends `generation` on stored instructions
rolls back no further than 0.27.2: before it, the field is a 400. Generations restart per address at 0.28.0, since every stored table is
re-addressed; never compare one across the upgrade.

## 4. Check before you upgrade

- Hosts: send `generation` on every stored build instruction before you upgrade (0.27.2 accepts it),
  and echo it on every `referenceManifest` entry.

- On 0.28.x, read `publisher_deprecated_usage_total{feature="stored_entry_without_generation"}`
  before 0.29.0: a label that is not zero names a host still binding a stored entry with no
  generation, which 0.29.0 refuses.
