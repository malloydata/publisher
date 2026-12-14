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

## 1. Package authors (models)

Nothing yet.

## 2. API clients and hosts

### Table drops

| Request                                                                                                                                                                                                                                                                                                           | 0.25.x                                                                 | 0.26.0                                                                                                                                                                                                                                                                                                                        | What to do                                                                                                                                                   |
| ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| **[breaking]** `drop-materialized-table` or `drop-storage-materialized-table` of a table a build manifest of a registered version on this server names, while that version is not loaded (after a memory unload or a restart), or the manifest an unversioned package's `publisher.json` `manifestLocation` names | Dropped; the version's next load bound a manifest whose table was gone | `409 TABLE_IN_USE`, nothing dropped. The worker reads the current bytes of every registered version's manifest in the environment, of every package, loaded or not (an archived version's only for a connection's table, as its runs hold). A manifest it cannot read, or one rebound while the drop was checked, refuses too | Archive, delete or rebind a version before dropping the tables its manifest names; retry a refusal for an unreadable manifest here, never on another replica |
| Any `TABLE_IN_USE` from either drop route                                                                                                                                                                                                                                                                         | `reason` and a message                                                 | Also `heldBy`, `{packageName, versionId?, loaded, via}` (`via`: `run`, `binding` or `manifest`), naming what on this server holds the table; absent when nothing here is named (dependent objects)                                                                                                                            | Nothing; read `heldBy` instead of the message to find the holder                                                                                             |

## 3. Operators

Nothing yet.
