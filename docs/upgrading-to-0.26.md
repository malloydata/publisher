<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.26.0

0.26.0 is a breaking minor. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses or warns.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request shapes and response fields.
3. [Operators](#3-operators): configuration, startup and metrics.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change.

## What 0.26.0 includes

Every change below has merged to `main` and ships in 0.26.0. Each row cites the pull request that
made it: #2603. Until the release, the [Next release](https://github.com/malloydata/publisher/issues/2227)
issue lists every merged change, including those that need no action.

## 1. Package authors (models)

Nothing yet.

## 2. API clients and hosts

### Table drops

| Request                                                                                                                                                                                                                                                                                                           | 0.25.x                                                                 | 0.26.0                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | What to do                                                                                                                  | PR   |
| ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------- | ---- |
| **[breaking]** `drop-materialized-table` or `drop-storage-materialized-table` of a table a build manifest of a registered version on this server names, while that version is not loaded (after a memory unload or a restart), or the manifest an unversioned package's `publisher.json` `manifestLocation` names | Dropped; the version's next load bound a manifest whose table was gone | `409 TABLE_IN_USE`, nothing dropped. The worker reads the current bytes of every registered version's manifest in the environment, of every package, loaded or not (an archived version's only for a connection's table, as its runs hold), before the drop's locks; bytes rewritten at the same location during the drop are judged as read. A manifest it cannot read, or one rebound while the drop was checked, refuses too: a timeout or server error says to retry, a location with no usable manifest says to fix or remove that version | Delete or rebind a version before dropping the tables its manifest names (archiving it is enough only for a storage destination's table); retry a manifest that could not be read on the same server, never on another replica | #2603 |
| **[breaking]** `drop-storage-materialized-table` of a generation an archived version's `scope: package` run recorded, while an unarchived version with no newer run of its own would serve that run (loaded or not)                                                                                               | Dropped; that version's next load bound the run's missing generation   | `409 TABLE_IN_USE`, `heldBy.via: run`, naming the version that would serve it                                                                                                                                                                                                                                                                                                                                                                                                                                                                   | Archive or delete that version, or build it again, before the drop                                                          | #2603 |
| Any `TABLE_IN_USE` from either drop route                                                                                                                                                                                                                                                                         | `reason` and a message                                                 | Also `heldBy`, `{packageName, versionId?, loaded, via}` (`via`: `run`, `binding` or `manifest`), naming what on this server holds the table; absent when nothing here is named (dependent objects, or a registry that could not be listed)                                                                                                                                                                                                                                                                                                                                              | Nothing; read `heldBy` to find the holder when it is present, and the message otherwise                                                            | #2603 |

## 3. Operators

Nothing yet.
