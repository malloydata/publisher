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

| Situation                                                                                                                                                                                                                                   | 0.27.x                                                                                | 0.28.0                                                                                                                                                                                                                                                               | What to do                                   |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------- |
| A `#(materialize)` or `#@ persist` query source whose input refines a `#@ persist` query source in place (`source: pq is pa extend { … } -> { … }`), including each link of a chain of them (`pa is py extend { … } -> { … }`, `py` stored) | `pa`'s query recomputed inside `pq`'s build, from the warehouse; no edge between them | **Breaking:** `pq`'s build reads `pa`'s table, as `pq is pa -> { … }` does: `pq` depends on `pa` and builds after it. Its address does not move, so nothing rebuilds. Its rows can shift slightly, because it reads `pa`'s stored snapshot rather than its live rows | Nothing; check a plan diff for the new edges |

## 2. API clients and hosts

| Field                                                                                                                      | 0.27.x                                                                                     | 0.28.0                                                                                                       | What to do                                                                                                               |
| -------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------ |
| `dependsOn` of a stored query source whose input refines a `#@ persist` source in place (`pq is pa extend { … } -> { … }`) | Without `pa`, and without any stored source `pa` is built on: `pq`'s build recomputed them | Names `pa`, and may also name the stored sources `pa` is built on (`pq <- pa, py`), which only order the run | A host that supplies exactly the listed upstreams supplies `pa`'s table too; a rerun's upstream closure now reaches `pa` |

## 3. Operators

Nothing in this release yet.

## 4. Check before you upgrade

- **Hosts that orchestrate builds.** Compare a package's build plan (`dependsOn`) before and after
  the upgrade. Each stored query source that refines a `#@ persist` source in place gains an edge
  to it; supply that table to its build.
