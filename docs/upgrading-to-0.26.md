<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.26.0

0.26.0 is a breaking minor: Publisher runs on DuckDB 2.0.1, adopting DuckDB 2.0's own defaults, so
some DuckDB SQL answers differently, and a few safeguards Publisher kept for DuckDB 1.5 are gone.
This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): `.sql()` and raw DuckDB SQL that answers differently.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses that changed.
3. [Operators](#3-operators): the engine, its files, threads, extensions and rollback.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

Each row cites the pull request that made the change. The release notes on the
[GitHub Release](https://github.com/malloydata/publisher/releases) carry the full note for each.

## What 0.26.0 includes

The DuckDB engine moves from 1.5.5 to 2.0.1 (`@duckdb/node-api` 2.0.1-r.1), in the server, the Docker
image's DuckDB CLI and the extensions it bakes (#TBD).

## 1. Package authors (models)

Malloy's own queries are unchanged. What changes is DuckDB SQL an author writes by hand: a
`.sql()` source, a `connection.sql(...)` string, a raw SQL query on a DuckDB or DuckLake connection,
and a DuckDB connection's `setupSQL`. Publisher adopts DuckDB 2.0's defaults rather than setting
the 1.x behaviour back.

| Written | 0.25.x (DuckDB 1.5) | 0.26.0 (DuckDB 2.0) | What to do |
| --- | --- | --- | --- |
| `a ~ 'pattern'` (regular-expression match) | A full match: `'abc' ~ 'b'` is false | A partial match, as in Postgres: `'abc' ~ 'b'` is true | Anchor the pattern (`'^b$'`) where a full match is meant, or use `regexp_full_match(a, 'pattern')` |
| A single-arrow lambda, `list_transform(xs, x -> x + 1)` | Ran | Refused: `Binder Error: Deprecated lambda arrow (->) detected` | Write `lambda x: x + 1` |
| Integer division `//` or modulo `%` by zero, `1 // 0`, `1 % 0` | `NULL` | Refused: `Invalid Input Error: Division by zero in expression`. `/` by zero still answers `Infinity`, as before | Guard the divisor (`NULLIF(d, 0)`), or wrap the expression in `TRY(...)` |
| An untyped `NULL` (`SELECT NULL AS a`, `error(...)`) | Typed `INTEGER` | Its own type, `"NULL"`, which `DESCRIBE` and a schema read show as such. An extract stores such a column as `INTEGER`, as before | Cast it where a type matters (`NULL::VARCHAR`) |
| A row value with unnamed fields, `(1, 'a')` or `row(1, 'a')` | An unnamed `STRUCT`, read back as an object whose fields all have the empty name (`{"": "a"}`, losing all but the last) | A `TUPLE`, read back as an array (`[1, "a"]`) | Name the fields (`{'n': 1, 's': 'a'}`) where a struct is meant |
| A transaction in a materialization build's own SQL that hits a `Catalog Error` (a missing table) and goes on | The transaction stayed open, and its `COMMIT` committed | DuckDB 2.0 aborts the transaction; the build session refuses its `COMMIT` (`The build session's transaction was aborted by an earlier error and can only be rolled back`) and nothing is written | Do not rely on a statement failing inside a transaction |
| A DuckDB connection's `setupSQL` that leaves a transaction open (a `BEGIN` with no `COMMIT` or `ROLLBACK`); only where `PUBLISHER_ALLOW_DUCKDB_SETUP_SQL` is set | Refused at open (since 0.24.1): `leaves a transaction open` | Opens again, and holds the transaction for the connection's life, as before 0.24.1. The refusal guarded a DuckDB 1.5 abort that 2.0 fixed (duckdb/duckdb#26869) | Nothing; end every transaction the `setupSQL` begins if you did not mean to hold one |

## 2. API clients and hosts

| Request | 0.25.x | 0.26.0 |
| --- | --- | --- |
| An admin `POST /catalogs` that loses a race to create the same DuckLake catalog (two creates of one name at once, on one server or several) | `409 CATALOG_EXISTS`, when DuckLake's own create failed | `409 CATALOG_EXISTS`, always: creates of one name are serialized by a Postgres advisory lock on the catalog database, and the one that finds it held or the catalog there is refused. DuckDB 2.0's DuckLake no longer fails the slower create (duckdb/ducklake#1595); it would have opened the other's catalog |
| A query on a DuckDB connection whose instance died of a fatal error while it held an attached catalog (a DuckLake, a Postgres or other `ATTACH`, a MotherDuck open) | `503 CONNECTION_UNRECOVERABLE` until a restart for a file-backed connection, or past four such deaths | `503 CONNECTION_REPLACING` (retry), then answered: the instance is closed and the connection reopens, as a plain DuckDB file's always did |

## 3. Operators

### The engine and its files

| What | 0.25.x | 0.26.0 | What to do |
| --- | --- | --- | --- |
| DuckDB engine | 1.5.5 | 2.0.1, in the server and the Docker image's CLI | Nothing |
| Extension directory | `~/.duckdb/extensions/v1.5.5/` | `~/.duckdb/extensions/v2.0.1/`. The image bakes its extensions there | A deployment that pre-installs extensions or mirrors them (`extensionFetchPolicy`, an offline host) installs the v2.0.1 builds before upgrading; the v1.5.5 directory is no longer read |
| Async I/O threads | DuckDB 1.5 had none | DuckDB 2.0 starts an async I/O pool per instance, four per CPU by default (72 on an 18-core host). Publisher caps it at each instance's `threads` (`duckdb.threads`, `4` or fewer by default), so that setting bounds both; measured on 2.0.1, an instance that reads a Parquet file grows the process by about 3 threads capped, against about 73 at DuckDB's default. Under `duckdb.threads=off` both stay at DuckDB's defaults | Count both into the thread budget (`pids.max`) when you raise `duckdb.threads`, or set it `off` |
| Abandoned DuckDB instances | Every fatal error on an instance that had attached a catalog abandoned it (`publisher_duckdb_instance_abandons_total{cause="catalog"}`) | Such an instance is closed and its connection reopens. An instance is still abandoned when a disconnect or close of it fails (`failed_disconnect`, `failed_close`), with the same cap of four and hold-down; the `catalog` cause is gone | Drop alerts or dashboards that filter on `cause="catalog"` |
| Log codes | `duckdb_stream_drain_incomplete` | Removed: a stream cut short now closes its DuckDB result outright | Drop alerts on it |

### Rollback to 0.25.x

0.26.0 writes its own DuckDB files in a format DuckDB 1.5 still reads, for this release only:
`storage_compatibility_version` is pinned to `v1.5.0` on `publisher.db` and on every DuckDB instance
Publisher opens for a connection, so a 0.25.x server opens them after a rollback (storage version 68;
DuckDB 2.0's own default writes 999, which 1.5.5 refuses). A file an instance `ATTACH`es takes the
pin too. Not covered:

- **A DuckLake catalog kept in a DuckDB file** (a `ducklake:` path to a local `.ducklake` file): its
  DuckLake extension writes it in 2.0's format regardless.
- **A DuckLake catalog 0.26.0 creates** (an admin `POST /catalogs`, or a first build into a
  destination with no catalog yet) is created at DuckLake catalog format 1.1, which 0.25.x's DuckLake
  (format 1.0) does not attach. A catalog 0.25.x created stays at 1.0: 0.26.0 attaches it as it is
  and does not migrate it.
- **A file a `setupSQL` or a `.sql()` creates with its own `STORAGE_VERSION`**, or after
  `SET storage_compatibility_version`.

So before relying on a rollback, keep 0.26.0 from creating DuckLake catalogs, or be ready to recreate
them. A later release drops the pin and adopts DuckDB's `latest`.

## 4. Check before you upgrade

1. **Find `~` in hand-written DuckDB SQL** (`.sql()`, raw queries, `setupSQL`) and anchor each
   pattern meant as a full match.
2. **Find single-arrow lambdas** (`->` inside `list_transform`, `list_filter` and the like) and
   rewrite them as `lambda x: …`.
3. **Find integer `//` and `%`** whose divisor can be zero, and guard them.
4. **Re-bake or re-mirror DuckDB extensions** for v2.0.1 where the server cannot fetch them.
5. **Check the thread budget** where `duckdb.threads` is raised: each instance now runs up to twice
   that many threads.
6. **Decide the rollback plan** for DuckLake catalogs (see above) before 0.26.0 creates any.
