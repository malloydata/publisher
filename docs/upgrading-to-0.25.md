<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.25.0

0.25.0 is a breaking minor. This guide lists every change by who has to act:

- [Package authors](#1-package-authors-models): what a model now builds or refuses differently.
- [Operators](#3-operators): rebuilds.

Each row cites the pull request that made the change. The release notes on the
[GitHub Release](https://github.com/malloydata/publisher/releases) carry the full note for each.

## What 0.25.0 includes

Every change below ships in 0.25.0. Each row cites the pull request that made it: #2480.

## 1. Package authors (models)

### A rollup reads only the stored sources its SQL reads (#2480)

A `#(rollup)` built over stored tables records as its upstreams, and needs, only the stored sources
its build SQL reads. A stored source its base declares (a join, say) that no field of the rollup's
build reads is no longer one of them. A source the build reads only through its base's `where:` is
still one.

| Written | 0.24.x | 0.25.0 | What to do |
| --- | --- | --- | --- |
| A rollup over a source that joins a stored source none of its grain, measures or `where:` reads (`source: both is orders extend { join_one: r is regions on … }` with `#(rollup) grain=["cat"]`) | `regions` an upstream of the rollup: the rollup waited on `regions`' table, was rebuilt when `regions` was, and was not built when `regions`' table was missing (or a host's manifest did not carry it) | `orders` its only upstream: the rollup is built from `orders`' table whether or not `regions` has one, and a plan edge, `builtFrom` and the tables a host must carry name `orders` alone | Nothing |

The rollup's own content address does not move: it is computed from its rows' SQL, which a join no
field reads leaves unchanged. A rollup table built on 0.24.x keeps its address and keeps serving.

## 3. Operators

### Rebuilds

- **Rollups over a joined stored source they do not read** (#2480) keep their content address, so
  nothing rebuilds on upgrade. A rollup table built on 0.24.x still records the unread source in
  its `builtFrom`, so if that source is rebuilt before the rollup is, the rollup rebuilds once more
  with it. Its next build records only what it reads, and it stops following that source.
