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

| Field | 0.26.x | 0.27.0 | What to do |
| ----- | ------ | ------ | ---------- |
| A manifest bind (`PUT …/versions/{v}/manifest`), or a placement of a version already published, naming a `manifestLocation` and no `contractLocation`, on a version whose copy is held to a contract this server captured (published standalone, then bound) | Bound in place and still checked against the capture until the version's next load (a reload, an eviction, a restart), which reported `load-contract-absent` (`capture_set_aside`); until then `GET …/contract` answered 404 while the copy was checked against the capture, and replicas could differ | The bind (or placement) loads the version again, live, and serves that copy: `/status` reports `load-contract-absent` (`capture_set_aside`) when it answers, and a retyped column reads as it is now. Only the replica the bind reaches does so: a replica agrees once the host sends the bind to it, and one whose load again fails keeps the capture until its next load. The stored capture is kept. A load that fails (`503` for memory, a model that no longer compiles) leaves the copy bound in place, as in 0.26.x, logged with its `code`; the bind answers as before, never a new refusal. Such a bind now takes as long as a package load | Send `contractLocation` on the bind to keep the version checked |

## 3. Operators

### Behavior

| Configured | 0.26.x | 0.27.0 | What to do |
| ---------- | ------ | ------ | ---------- |
| A stored table built in a DuckLake catalog by the database tier (a `#(materialize)` source on a DuckDB or DuckLake connection whose table is in a DuckLake catalog) with a column DuckDB computes as a 128-bit integer, such as a `sum()` over a `BIGINT` | Stored as `HUGEINT`, which DuckLake writes to Parquet as a `DOUBLE`: every digit past 2^53 lost, the contract read it `gateExact: false`, and the served copy left the column out, so a query reading it was answered live | Stored as `DECIMAL(38,0)`, every digit kept, as an extract build already stored it: the contract and `nativeSchema` read `DECIMAL(38,0)`, `gateExact: true`, and the served copy answers the column as live does. A value past 38 digits is built with the computed type, as before. A plain DuckDB target and other dialects are unchanged | Nothing for a source rebuilt in full: its next build stores it so. An incremental source built before 0.27.0 stays lossy until a full rebuild, because a delta merges into the column's existing type: rebuild it in full |
| "Upstream relation could not be described" (warn), once per attempt of a DuckDB describe | `code` only | `packageName`, `connectionName`, `table` and `attempt` (1 to 3) beside `code` | Nothing; filter on the new fields |
| "Upstream table's columns could not be read; …" (warn), once per table | `connectionName`, `table`, `reason`, and the driver's message as `detail`, not redacted for a DuckDB describe | `packageName`, and the error's `code` for a DuckDB describe, beside `connectionName`, `table` and `reason`; no `detail`. The message stays on the reading a check or a response carries, redacted of the connection's credentials | A log query that read `detail` reads `code` |

### Metrics

| Metric | 0.27.0 | What to do |
| ------ | ------ | ---------- |

## 4. Check before you upgrade

1. If a log query or alert reads `detail` from "Upstream table's columns could not be read", read
   `code` instead.
2. If a host binds a manifest to a version published standalone without naming a
   `contractLocation`, expect `load-contract-absent` (`capture_set_aside`) on `/status` as the bind
   answers, and the bind to take as long as a package load; send `contractLocation` to keep it
   checked.
