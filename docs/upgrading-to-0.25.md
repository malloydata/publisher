<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.25.0

This guide lists every change in 0.25.0 that someone has to act on, grouped by who acts:

1. [Package authors](#1-package-authors-models): what a model now reports differently.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request parameters and response fields.
3. [Operators](#3-operators): settings, and how Postgres sessions are sized.
4. [Check before you upgrade](#4-check-before-you-upgrade): what to look at first.

Each row cites the pull request that made the change. The release notes on the
[GitHub Release](https://github.com/malloydata/publisher/releases) carry the full note for each.

## What 0.25.0 includes

Each row below cites the pull request that made it: #2461, #2473.

## 1. Package authors (models)

No model is validated or reported differently on 0.25.0. A load that took longer than four minutes on
0.24.x, counting its fetch and its waits for the package's lock and for a worker, now fails with 504
`PACKAGE_LOAD_TIMEOUT` at the default `packageLoad.timeoutMs`: raise the setting for such a package
([section 3](#3-operators)).

## 2. API clients and hosts

### HTTP statuses and request shapes

| Request | 0.24.x | 0.25.0 | PR |
| --- | --- | --- | --- |
| A statement that finds no free Postgres session | Waited up to 30 s, then `503 CONNECTION_POOL_EXHAUSTED` | Waits up to 10 s (`sessions.waitMs`), then `503 CONNECTION_POOL_EXHAUSTED` with a `Retry-After` and a `pool` body field saying why | #2461 |
| A package load whose schema read waits out every session this server may open on the database | `503 DATABASE_BUSY` | `503 CONNECTION_POOL_EXHAUSTED`; `DATABASE_BUSY` stays for the database's own refusals | #2461 |
| A statement whose own login to the database is still running when `sessions.waitMs` runs out | — | `502 CONNECTION_FAILED`, "Connection '…' did not finish logging in to its database within 10 s (sessions.waitMs)" | #2461 |
| A query request (REST body or MCP `execute_query`) with `timeoutMs` | — | New, optional: the query's own timeout, up to `query.maxTimeoutMs`. A value over the cap, or not a whole number of milliseconds, answers 400 (MCP `InvalidParams`) | #2461 |
| A package load that runs out of time: a publish, a dry run or a reload (REST, the legacy `/projects` routes, MCP `reload_package`) whose compile ran past twice `packageLoad.jobTimeoutMs`, or now one that runs past the new `packageLoad.timeoutMs` | 503 `ADMISSION_REFUSED`, `Retry-After: 5` | 504 `PACKAGE_LOAD_TIMEOUT`, no `Retry-After`; the message names the phase the load was in and the setting. A boot or watch load's `/status` `loadErrors` entry carries the code `package-load-timeout`. Nothing is committed, so the package serves what it served before, with one exception: publishing a version the server already holds with a new `manifestLocation` records the location before the version loads, and a load that then runs out of time leaves it recorded (the message says so). If that version is already loaded, a bind that runs out of time is not a 504: as any bind failure, the publish answers 200 with `manifestBindingStatus: bind_failed`. Treat it as a failure of that request, and do not retry it automatically or at once: the same load usually meets the same bound. A retry later can succeed when the time went to waiting (another operation held the package, a database was slow). If loads legitimately take longer, raise `packageLoad.timeoutMs` (or `packageLoad.jobTimeoutMs` when the message names the compile) | #2473 |

### Response fields

| Field | 0.24.x | 0.25.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `GET /api/v0/status` `databases` | — | New: one entry per physical Postgres database, with its sessions, its cap and `connections: [{ environment, connection }]` | Read it to size the database ([connections.md](connections.md#sizing-the-session-budget)) | #2461 |
| A build's `SourceFailure` (and an extract's) that the session broker refused | `code` absent | `code: "connection_pool_exhausted"`, `retryAfterSeconds` and `pool`, `retryable: true` (v1 `reason` `CONNECTION_POOL_EXHAUSTED`) | Retry the build after `retryAfterSeconds` | #2461 |
| A connection's `sessionLimit`, `pooler` and `buildStatementTimeoutMs` | — | New, optional connection fields | Nothing, unless you need them | #2461 |

## 3. Operators

### Postgres sessions

| Setting | 0.24.x | 0.25.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `postgres.poolMax` (`PUBLISHER_POSTGRES_POOL_MAX`, `--postgres-pool-max`) | The most sessions each Postgres connection opened | A deprecated alias of `sessions.perDatabase`: the most sessions this server opens on one database, shared by every connection and environment that reaches it. Three connections to one database at 5 each used to open up to 15; now they share 5 | Size each database for its servers: the cap times the servers that reach it, plus build runners and headroom, under `max_connections` and the role's `CONNECTION LIMIT`. Raise `sessions.perDatabase` if one database served several busy connections | #2461 |
| The wait for a free session | 30 s | 10 s (`sessions.waitMs`) | Raise `sessions.waitMs` if callers relied on the longer wait | #2461 |
| A statement's timeout on the database | The connection's own `statementTimeoutMilliseconds`, if any | A query's is 30 s under `query.timeoutMs` (270 s at the default), a catalog read's 30 s, a build statement's 60 min (`sessions.buildStatementTimeoutMs`, or a connection's `buildStatementTimeoutMs`); a connection's own `statementTimeoutMilliseconds` still wins when lower | Raise `query.timeoutMs` or `sessions.queryStatementTimeoutMs` if long queries now time out | #2461 |
| New settings | — | `sessions.perDatabase`, `sessions.total`, `sessions.waitMs`, `sessions.queueMax`, `sessions.idleMs`, `sessions.maxLifetimeMs`, `sessions.loginsPerSecond`, `sessions.loginBurst`, `sessions.statementsPerDatabase`, `sessions.breaker`, `sessions.queryStatementTimeoutMs`, `sessions.metadataStatementTimeoutMs`, `sessions.buildStatementTimeoutMs` and `query.maxTimeoutMs` ([configuration.md](configuration.md)) | Nothing; the defaults hold | #2461 |
| A DuckDB connection's attached Postgres database | Opened sessions outside any cap | Holds one query session of its database, from those above the query floor only; one past that room is refused at load (`sessions-cap-too-small`) | Raise `sessions.perDatabase` to the cap the warning names | #2461 |

### Package loads

| Setting | 0.24.x | 0.25.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `packageLoad.timeoutMs` (`PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS`, `--package-load-timeout-ms`) | None: only a load's compile was bounded, at twice `packageLoad.jobTimeoutMs`; its fetch, its waits and the work after the compile were not | One deadline per package load, until it commits: from a request's arrival for a publish, a dry run or a reload, and from when a worker takes its job for a boot, watch or background load. At the deadline the load is cancelled (its fetch, its worker job, its Postgres statements) and answers 504 `PACKAGE_LOAD_TIMEOUT`. Defaults to twice `packageLoad.jobTimeoutMs` (4 minutes) | Nothing at the default. Raise it if packages legitimately take longer to load, a fetch from a slow location or a database slow to answer schema reads, say ([deployment.md](deployment.md#a-load-that-runs-out-of-time)) | #2473 |

## 4. Check before you upgrade

1. **Find databases several connections reach.** Each one now shares one cap of `sessions.perDatabase`
   (default 5) across those connections, where each connection used to have its own `postgres.poolMax`.
   Raise `sessions.perDatabase`, or set a connection's `sessionLimit`, so that the sum over your
   servers stays under the database's `max_connections`.
2. **Find DuckDB connections with attached Postgres databases.** At the default cap of 5, one such
   attach fits per database; more are refused at load with `sessions-cap-too-small`, which names
   the cap that would hold them.
3. **Update clients** that read `503 DATABASE_BUSY` from a package load, or that retried after 30 s:
   see [section 2](#2-api-clients-and-hosts).
4. **Update clients** that retry a 503 from a publish or a reload: a load timeout is now a 504, a
   failure of that request not to retry automatically or at once (a retry later can succeed when
   the time went to waiting).
