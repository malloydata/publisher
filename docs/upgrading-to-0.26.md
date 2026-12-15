<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.26

0.26.0 is a breaking minor. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses or warns.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, materialization values and response fields.
3. [Operators](#3-operators): configuration, metrics, storage and reclaim.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change.

## What 0.26.0 includes

Each row cites the pull request that made it. Until the release, the
[Next release](https://github.com/malloydata/publisher/issues/2227) issue lists every merged
change, including those that need no action.

## 1. Package authors (models)

Nothing yet.

## 2. API clients and hosts

Nothing yet.

## 3. Operators

### Extract storage and reclaim

| Configured | 0.25.x | 0.26.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| A standalone (`auto` mode) package with an `#(extract)` that builds in full on each run (any extract without `refresh="incremental"`, and since 0.25.1 every chained one), such as one on `materialization.schedule` | Every generation table, with its snapshots, kept until the version is archived or deleted; an unversioned package's never | Once a run commits and binds, each extract keeps its bound generation and the one before it. Older generation tables of the same serving line are dropped and their snapshots expired, unless a committed run off that serving line (another version's own, or an orchestrated run), an active run, a loaded copy or a registered manifest names them; an older run on the same line does not keep its generation. An incremental extract's old table goes too, once a full rebuild has superseded its chain. A host-owned version, and a slot bound to a host manifest, are unchanged: their superseded generations are logged for the host to drop | Roll back by deleting only the newest run: deleting more names a generation that may be gone, and a loaded copy keeps serving the newer one it served last until the next run builds again. When a run reclaims a generation (one superseded longer ago than the longest query timeout, at least an hour), expect `publisher_materialization_drop_tables_total{tier="extract",occasion="reclaim"}` (one per table) and the `Reclaimed a superseded extract generation` log line (one per generation); a run with nothing past that delay emits neither. A `Could not expire dropped extract generations' snapshots` warning means those snapshots stay until expired in the catalog. Run the storage file cleanup to free the files ([docs/extracts.md](extracts.md#manifest-entries)) | #2604 |

## 4. Check before you upgrade

1. **Find standalone packages that roll back extracts by deleting runs** (section 3): a rollback
   now reaches back one generation; further back, the copy keeps serving the newer generation it
   served last. Keep the run you would roll back to as the newest but one, or rebuild.
