<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.27

0.27.0 is a breaking minor. This guide lists every change by who has to act:

2. [Operators](#2-operators): the incremental step counter, the retired ledger table.
3. [API clients and hosts](#3-api-clients-and-hosts): where an incremental boundary comes from.
4. [Check before you upgrade](#4-check-before-you-upgrade).

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change.

## 2. Operators

### Metrics

| Metric                                             | 0.26.x                                                                                                                       | 0.27.0                                                                                                                                                                                                                                                                                                    | What to do                                                                                                           |
| -------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------- |
| `publisher_materialization_incremental_step_total` | Labels `step`, `reason`; stored tables only                                                                                  | **Breaking:** a third label, `mechanism` (`stored` or `extract`), and an incremental extract's steps are counted too: a full generation when it is decided, a delta once it commits. One `reason` vocabulary covers both, with two new values for an extract, `head_mismatch` and `base_snapshot_missing` | A query or alert that sums the counter now counts extracts as well: add `mechanism="stored"` to keep its old meaning |
| `reason` `ledger_unreadable`, `ledger_unheld`      | Counted when the per-process ledger could not be read, or recorded a boundary on a table the run's pre-run read did not hold | Never counted (the ledger is retired, below); the values stay known for this release and are removed in 0.28.0                                                                                                                                                                                            | Drop them from dashboards and alerts                                                                                 |

### The incremental ledger table

The `incremental_ledger` table in the catalog database is no longer read or written. It is left in
place, dormant, for this release, so a server rolled back to 0.26.x finds the rows it wrote; a later
release drops it. Deleting a package or version no longer touches it.

## 3. API clients and hosts

### Where an incremental boundary comes from

| Configured                                                                                | 0.26.x                                                              | 0.27.0                                                                                                                                                                                                                                                                     | What to do                                                                                                                                                                                       |
| ----------------------------------------------------------------------------------------- | ------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| A standalone run (no `buildInstructions`) of a `refresh="incremental"` source             | Read its boundary from a per-process ledger in the catalog database | **Breaking:** reads it from the `ledger` on the newest manifest entry the package's runs committed for the table, through the same supersession as its other reads: a table another version rebuilt since, with different SQL, rebuilds in full rather than taking a delta | Nothing. The first run after upgrading reads the boundary from the bound manifest, so nothing reseeds; a source whose newest entry predates the `ledger` object (written before 0.17) seeds once |
| A run that committed its delta to the table and then failed before its manifest committed | Its boundary took force from the ledger                             | The boundary stays where the last committed manifest put it; the next delta reads that range again, which is safe because a delta's range is idempotent                                                                                                                    | Nothing                                                                                                                                                                                          |
| A host run with no `buildInstructions.ledger`                                             | Read the bound manifest's ledger, else the worker's own store       | Reads the bound manifest's ledger alone                                                                                                                                                                                                                                    | Echo `buildInstructions.ledger` if your workers are interchangeable ([supplying the ledger yourself](materialization.md#supplying-the-ledger-yourself))                                          |
| A host run with `buildInstructions.ledger`                                                | The whole ledger for the run                                        | Unchanged: the whole ledger, never merged per table. Omitting a table's entry forces it to reseed, even when the bound manifest records a boundary for it                                                                                                                  | Nothing                                                                                                                                                                                          |
| A full rebuild of an incremental table                                                    | Staging and swap                                                    | Unchanged, and now load-bearing: the boundary in force through a rebuild is the last committed one, so the served name holds the old table or the new one at every step                                                                                                    | Nothing                                                                                                                                                                                          |

## 4. Check before you upgrade

- **Dashboards on the step counter.** Find every query on
  `publisher_materialization_incremental_step_total`. One that sums it without a `mechanism` filter
  counts extract steps from 0.27.0; one that matches `ledger_unreadable` or `ledger_unheld` reads
  zero.
- **Pre-0.17 incremental tables.** A source whose newest manifest entry carries no `ledger` object
  rebuilds once on its first run after the upgrade. To see which, read the package's bound manifest
  and look for incremental entries without `ledger`.
- **Rolling back.** A 0.26.x server reads the dormant `incremental_ledger` table as it left it, so a
  boundary any 0.27.0 run advanced is stale there. A delta from a lagging boundary is safe, since
  its range is idempotent; it re-reads rows it already holds.
