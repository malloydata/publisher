<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.27

0.27.0 is a breaking minor. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses or warns.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request shapes and response fields.
3. [Operators](#3-operators): settings, startup, logs and metrics.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change.

## 1. Package authors (models)

| Situation | 0.26.x | 0.27.0 | What to do |
| --------- | ------ | ------ | ---------- |

## 2. API clients and hosts

| Field                                                                             | 0.26.x                                                                                                                | 0.27.0                                                                                                                                                                                                                                                                                                     | What to do                                                                                                                                                                                              |
| --------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A host run of a `refresh="incremental"` source with no `buildInstructions.ledger` | Read each boundary from the worker's own `incremental_ledger` store alone; the bound manifest's `ledger` was not read | **Breaking:** reads each boundary from the `ledger` on the bound manifest's entries; the worker keeps no store. A host that echoes nothing now deltas from the manifest it bound. A host whose bound entries carry `ledger: null` gives the run no boundary, so each incremental source seeds on every run | Echo `buildInstructions.ledger` ([supplying the ledger yourself](materialization.md#supplying-the-ledger-yourself)), or bind manifests whose entries keep the `ledger` Publisher reported, never `null` |
| A host run with `buildInstructions.ledger`                                        | The whole ledger for the run                                                                                          | Unchanged: the whole ledger, never merged per table. Omitting a table's entry forces it to reseed, even when the bound manifest records a boundary for it                                                                                                                                                  | Nothing                                                                                                                                                                                                 |

## 3. Operators

### Behavior

| Configured                                                                                | 0.26.x                                                                                   | 0.27.0                                                                                                                                                                                                                                                                                                                                                                                                                                                                       | What to do                                                                                                                                                                                                  |
| ----------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A standalone run (no `buildInstructions`) of a `refresh="incremental"` source             | Read its boundary from the per-process `incremental_ledger` in the catalog database      | **Breaking:** reads it from the `ledger` on the newest manifest entry the package's runs committed for the table, through the same supersession as its other reads: a table another version rebuilt since, with different SQL, rebuilds in full rather than taking a delta                                                                                                                                                                                                   | Nothing. The first run after upgrading reads the boundary from the newest committed manifest, so nothing reseeds; a source whose newest entry predates the `ledger` object (written before 0.17) seeds once |
| A run that committed its delta to the table and then failed before its manifest committed | Its boundary took force from the ledger                                                  | The boundary stays where the last committed manifest put it; the next delta reads that range again, which is safe because a delta's range is idempotent                                                                                                                                                                                                                                                                                                                      | Nothing                                                                                                                                                                                                     |
| A full rebuild of an incremental table                                                    | Staging and swap; the local ledger's boundary was deleted before the rebuild started     | Staging and swap, now load-bearing: the boundary in force through a rebuild is the last committed one, so the served name holds the old table or the new one at every step. Just before the swap the run records the rebuild on its own run record (`reseededTables`), so a run that swapped and then stopped before its manifest committed is followed by a full rebuild, never a delta from the older boundary                                                             | Nothing                                                                                                                                                                                                     |
| The `incremental_ledger` table in the catalog database                                    | Read and written by every incremental run; cleared when a package or version was deleted | Neither read nor written, and left in place, dormant, for this release so a server rolled back to 0.26.x finds it; a later release drops it                                                                                                                                                                                                                                                                                                                                  | Nothing                                                                                                                                                                                                     |
| Rolling back to 0.26.x after 0.27.0 ran incremental builds                                | —                                                                                        | Safe, but costlier: 0.26.x reads the dormant `incremental_ledger` as it left it, a boundary that lags every run 0.27.0 made. A lagging delta re-reads rows it already holds. Each incremental extension rebuilds in full once, since the ledger 0.26.x reads records none of the parent builds 0.27.0 made. On Snowflake, a merge table 0.27.0 reseeded over a repeated key can take one MERGE that rewrites rows below its range before 0.26.x's merge-key probe reseeds it | Before rolling back, plan for one full rebuild of each incremental extension; on Snowflake, check each `merge_key=` source for `mergeKeyNotUnique` on its newest entry and reseed it on 0.26.x first        |

### Metrics

| Metric                                                                                               | 0.27.0                                                                                                                                                                                                                                                                                                    | What to do                                                                                                           |
| ---------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------- |
| `publisher_materialization_incremental_step_total`                                                   | **Breaking:** a third label, `mechanism` (`stored` or `extract`), and an incremental extract's steps are counted too: a full generation when it is decided, a delta once it commits. One `reason` vocabulary covers both, with two new values for an extract, `head_mismatch` and `base_snapshot_missing` | A query or alert that sums the counter now counts extracts as well: add `mechanism="stored"` to keep its old meaning |
| `publisher_materialization_incremental_step_total`, `reason` `ledger_unreadable` and `ledger_unheld` | Never counted (the ledger is retired, above); the values stay known for this release and are removed in 0.28.0                                                                                                                                                                                            | Drop them from dashboards and alerts                                                                                 |

## 4. Check before you upgrade

- **Hosts that echo no ledger.** Read the manifest you bind for each package with incremental
  sources. Entries whose `ledger` is `null` make every run seed from 0.27.0: keep the `ledger`
  Publisher reported, or echo `buildInstructions.ledger`.
- **Dashboards on the step counter.** Find every query on
  `publisher_materialization_incremental_step_total`. One that sums it without a `mechanism` filter
  counts extract steps from 0.27.0; one that matches `ledger_unreadable` or `ledger_unheld` reads
  zero.
- **Pre-0.17 incremental tables.** A source whose newest manifest entry carries no `ledger` object
  rebuilds once on its first run after the upgrade. To see which, read the package's bound manifest
  and look for incremental entries without `ledger`.
- **Rolling back.** Rolling back to 0.26.x is safe but costlier. 0.26.x reads the boundary 0.26.x
  last wrote, so each incremental extension rebuilds in full once. On Snowflake, find each
  `merge_key=` source whose newest manifest entry carries `mergeKeyNotUnique` and reseed it on
  0.26.x (`reseed: true`) before its next scheduled run: until then, its first MERGE can rewrite
  rows below its range.
