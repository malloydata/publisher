<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.26.0

0.26.0 is a breaking minor. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses or warns.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses and response fields.
3. [Operators](#3-operators): configuration, startup and metrics.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change.

## 1. Package authors (models)

Nothing yet.

## 2. API clients and hosts

### `/status` per version

| Reads | 0.25.x | 0.26.0 | What to do |
| --- | --- | --- | --- |
| A version entry with `loaded: false` | Said nothing more: a version whose load failed read like one not loaded yet | Carries `notLoadedReason` (`not_requested`, `memory_unloaded`, `load_failed`, `bind_failed`, `archived`) and `notLoadedMessage`; so does `GET …/packages/{packageName}/status` | `not_requested`, `memory_unloaded`: loads on its next request. `load_failed`, `bind_failed`: the last attempt failed (`notLoadedMessage` says why); send requests with backoff, and the reason clears when one succeeds. `archived`: does not load. Read an unknown value as `load_failed` |
| A version entry's `status.loading` | **Breaking:** `true` on every version of a package while any of them published or loaded | `true` only for a load of that version, or of the whole package | Read `loading` per version |
| `loadErrors` for a version's rebind or manifest bind a transient error stopped | Merged into the package's one stale entry; the version named only in `message`; dropped once the version's copy was gone | **Breaking:** one entry per version, with `versionId`; kept without `stale` after the version stops serving, until it loads or binds again | Join on `versionId`, not on `message` |
| A held version missing from `environments` | Could mean its rows were not read yet, or that describing it threw | `versionsUnread` names the environment or package whose rows are not read; an entry that threw is listed with `describeError` | Treat a version missing where `versionsUnread` names it as unknown, not deleted |

### Materialized table drops

| Route                                                                                                                                                                             | 0.25.x                                                               | 0.26.0                                                                                                                                                                                                                                      | What to do                                                                                                                                                                |
| --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `DELETE …/storageDestinations/{destinationName}/materializedTables/{tableName}` (`drop-storage-materialized-table`), retried for a table only a failed run's recorded writes name | 404 `TABLE_NOT_FOUND`                                                | 204 once the table is gone (read on a read-only session with a deadline). A table still there, or one whose state cannot be read, still answers 404 `TABLE_NOT_FOUND` and is not dropped; a table no run record names answers 404 as before | A client that treated 404 as "already gone" on a retry gets 204 now; treat both as done. Dropping a failed run's table that is still there needs a committed run's record |
| `DELETE …/connections/{connectionName}/materializedTables/{tableName}` (`drop-materialized-table`) and `drop-storage-materialized-table`                                          | Each route refused `TABLE_IN_USE` for a binding of its own kind only | Either route refuses `TABLE_IN_USE` while a loaded copy is bound to the table in either kind (a host manifest's database binding or an extract's storage-destination binding)                                                               | Nothing, unless a drop relied on the other kind's binding being ignored: unbind first                                                                                     |

## 3. Operators

Nothing yet.
