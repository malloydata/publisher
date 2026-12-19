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
the full note for each change.

## 1. Package authors (models)

| Situation                                                                                                                                                                                                                             | 0.27.x                                                                        | 0.28.0                                                                                                                                                                                                                                                                                                                                                                                                                                                                  | What to do                                                                                         |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------- |
| A `#(materialize)` or `#@ persist` query source whose input refines a `#@ persist` source in place (`source: pq is pa extend { … } -> { … }`), including each link of a chain of them (`pa is py extend { … } -> { … }`, `py` stored) | `pa` recomputed inside `pq`'s build, from the warehouse; no edge between them | **Breaking:** `pq`'s build reads `pa`'s table, as `pq is pa -> { … }` does: `pq` depends on `pa` and builds after it. Its address does not move, so its own table is not rebuilt; a run that builds `pq` alone now also builds `pa` when `pa` has no usable table. Its rows are `pa`'s last build, not the live warehouse, and its `dataAsOf` is `pa`'s, so its freshness window counts from `pa`'s build; a standalone run rebuilds `pa` when it is past `pq`'s window | An orchestrating host keeps `pa` built as often as `pq` needs; check a plan diff for the new edges |

## 2. API clients and hosts

| Field                                                                                                                      | 0.27.x                                                                                     | 0.28.0                                                                                                                                                                                                  | What to do                                                                                                               |
| -------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| `dependsOn` of a stored query source whose input refines a `#@ persist` source in place (`pq is pa extend { … } -> { … }`) | Without `pa`, and without any stored source `pa` is built on: `pq`'s build recomputed them | Names `pa`, and may also name the stored sources `pa` is built on (`pq <- pa, py`). Such an ancestor only orders the run unless `pq`'s input also joins it, in which case the build reads its table too | A host that supplies exactly the listed upstreams supplies `pa`'s table too; a rerun's upstream closure now reaches `pa` |

## 3. Operators

Nothing in this release yet.

## 4. Check before you upgrade

- **Hosts that orchestrate builds.** Compare a package's build plan (`dependsOn`) before and after
  the upgrade. Each stored query source that refines a `#@ persist` source in place gains an edge
  to it; supply that table, and the table of every stored source its input joins, to its build.
