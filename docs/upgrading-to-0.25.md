<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.25.0

0.25.0 is a breaking minor. Some defaults change: a configuration that loaded on 0.24.x still loads,
but what it does under memory pressure differs. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now reports differently.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request parameters and response fields.
3. [Operators](#3-operators): defaults that changed.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

Each row cites the pull request that made the change. The release notes on the
[GitHub Release](https://github.com/malloydata/publisher/releases) carry the full note for each.

## What 0.25.0 includes

Every change below has merged to `main` and ships in 0.25.0. Each row cites the pull request that
made it: #2483.

## 1. Package authors (models)

Nothing a model reports changes. A model that loads on 0.24.x loads on 0.25.0, with one exception: on a server with `duckdb.memoryLimit` unset, every DuckDB instance now has a derived limit (at least `128MiB`), and that includes a connection's `setupSQL` and the schema reads a package load makes. A setup that builds a large table, or a load that reads a large file, can fail with a DuckDB out-of-memory error where it ran before. Set `duckdb.memoryLimit` higher, or `off`, for such a server (see [Defaults that changed](#defaults-that-changed)).

## 2. API clients and hosts

Request and response schemas are unchanged, except that `/status` gains `duckdbMemoryOvercommit`,
present only when the DuckDB instances' memory limits add up to more than the process's memory
ceiling (#2483); a client that ignores unknown fields needs nothing. **One answer changes:** on a
server with `duckdb.memoryLimit` unset, a query that needs more memory than the derived limit now fails
with a DuckDB out-of-memory error, where it used to run (or take the process down). See the first row
under [Defaults that changed](#defaults-that-changed).

## 3. Operators

### Defaults that changed

| Configured | 0.24.x | 0.25.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `duckdb.memoryLimit` unset | A warning at boot; each DuckDB instance sized its own `memory_limit` at about 80% of the container, so N instances could commit N times that | Derived: half the memory ceiling (`memory.maxBytes`, else the tightest cgroup limit on the process, a container's or a systemd unit's `MemoryMax`, else the host's memory) divided by `duckdb.memoryBudgetInstances` (default `8`), at least `128MiB`, on every instance; a storage destination may hold the whole half, and an admin load keeps `admin.memoryLimit`. A query that needs more fails with a DuckDB out-of-memory error instead of the pod being killed | Nothing, or set `duckdb.memoryLimit` (and `duckdb.destinationMemoryLimit`) to choose it; `off` restores DuckDB's per-instance default. Watch `/status` `duckdbMemoryOvercommit` and the boot warning | #2483 |
| Package sandboxes, and environment `duckdb` connections locked as they open | DuckDB's 512 MiB `allocator_bulk_deallocation_flush_threshold` | `duckdb.bulkDeallocationFlushThreshold` (64MB), as every other session | Nothing | #2483 |
| The memory governor (`memory.maxBytes`) under pressure | Refused loads and queries until RSS fell on its own | Also gives memory back: flushes DuckDB's allocator and squeezes idle unlocked instances when it activates and every 30 s after; after 60 s of pressure, unloads the least recently used idle version that is not its package's `latest` (it loads again on its next request) | Nothing. `publisher_memory_releases_total{action}` counts what it released | #2483 |

## 4. Check before you upgrade

1. **Find where `duckdb.memoryLimit` is unset** (`PUBLISHER_DUCKDB_MEMORY_LIMIT`, `--duckdb-memory-limit`,
   or `duckdb.memoryLimit` in `publisher.config.json`): those servers now derive a limit from the memory
   ceiling. Set it, or `off`, to keep choosing it yourself.
2. **After the upgrade, read the boot log and `/status`** for `duckdbMemoryOvercommit`: it names the
   instance count, the sum of their limits and the ceiling, whether the limit was set or derived.
