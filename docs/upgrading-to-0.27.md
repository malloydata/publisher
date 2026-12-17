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

Postgres and SQL Server sessions are now pooled per connection, no longer per database, so a
database's session total changes: read [Session totals change first](#session-totals-change-first)
before you upgrade. The session design is in [database-sessions.md](database-sessions.md); sizing
is in [connections.md](connections.md#sizing-database-sessions).

## 1. Package authors (models)

| Situation | 0.26.x | 0.27.0 | What to do |
| --------- | ------ | ------ | ---------- |

## 2. API clients and hosts

| Field | 0.26.x | 0.27.0 | What to do |
| ----- | ------ | ------ | ---------- |
| `pool` on `503 CONNECTION_POOL_EXHAUSTED` (and on a build failure's `connection_pool_exhausted`) | `connection`, `lane`, the database's `cap` | `class` (`query` or `build`) and, for a catalog read, `catalogConnection: true`, beside `lane` (kept for 0.27, `metadata` for a catalog read); `cap` is that pool's size in force, or the login burst on a connection test's refusal | Read `class` and `catalogConnection`; stop reading `lane` before the next minor |
| `pool.cause` | `queue_full`, `cap`, `breaker`, `lane`, `statements`, `login_rate`, `total` | `lane` and `statements` are no longer sent (still listed in the schema for 0.27, removed after) | Treat `cap` as "the connection's pool is full" |
| `GET /api/v0/status` `connections` | — | One entry per connection, `{ environment, connection, sessions }`: its `query` and `build` pools (`open`, `inUse`, `waiting`, `size`, `sizeEffective`), its breaker, and its catalog connection's `query` pool and breaker | Read it in place of `databases` |
| `GET /api/v0/status` `databases` | One entry per database, every connection that reached it | Still served, deprecated: one entry per connection, its catalog connection counted in | Move to `connections` |

## 3. Operators

### Session totals change first

0.25 put every Postgres and SQL Server session of a database in one budget, shared by every
connection and environment that reached it. Its upgrade guide said so: three connections to one
database at 5 each used to open up to 15; "now they share 5"
([upgrading-to-0.25.md](upgrading-to-0.25.md#postgres-sessions-2461)). **0.27.0 reverses that.**
The connection is the unit of isolation: each connection has its own pools, nothing is shared per
database, and one connection's traffic never waits on another's, within `sessions.total` (64 by
default): when that backstop is reached with no idle session to close, a statement of any
connection waits, `pool.cause` `total`.

Each Postgres or SQL Server connection now holds, per server, at most:

- its `query` pool: `sessions.queryPoolSize` (default 4), or the connection's own `queryPoolSize`;
- its `build` pool: `sessions.buildPoolSize` (default 2), or the connection's own `buildPoolSize`;
- its catalog connection's `query` pool, the same size as its own `query` pool. The catalog
  connection is a second set of sessions on the same login that carries the connection's schema,
  catalog and collation reads and its connection tests, so they never wait behind queries or
  builds. It opens no build sessions.

That is 4 + 2 + 4 = **10 sessions per connection per server at the defaults**, plus each connection
test in flight: a test is a fresh login outside every pool, bounded only by `sessions.total`. A
federated build's attach is inside the `build` pool. A database's total
follows from connections × servers × pool sizes: a database reached by N connections from R
servers can hold up to 10·N·R, where 0.26 held at most `sessions.perDatabase` (5 by default) per
server in total. During an edit that changes a connection's session group (its login, host, port,
database or SSL settings, or its `setupSQL`, `pooler` or `buildStatementTimeoutMs`), that connection
may hold twice its sizes until its old statements finish; they are never cancelled.

**What to set.** Size each connection's pools against the database's `max_connections` and each
role's `CONNECTION LIMIT`, with the servers that reach it (the peak during a rollout), build
runners, and headroom for the database's other clients. When a database runs short, lower
`PUBLISHER_SESSIONS_QUERY_POOL_SIZE` and `PUBLISHER_SESSIONS_BUILD_POOL_SIZE` (every connection), or
a connection's `queryPoolSize` and `buildPoolSize`, or run fewer connections to it. Publisher makes
no database-wide check, and nothing is translated from the retired settings: a deployment that set
`PUBLISHER_POSTGRES_POOL_MAX` or `PUBLISHER_SESSIONS_PER_DATABASE` gets the default pools, 10 per
connection per server, with a startup warning naming the setting, until it sets the new ones.

The retired settings go through Publisher's list of retired settings (warned and ignored). They
move into the deprecation register, and are refused at startup, in the minor after 0.27.

### New settings and connection fields

| Name | Default | Meaning |
| --- | --- | --- |
| `sessions.queryPoolSize` (`PUBLISHER_SESSIONS_QUERY_POOL_SIZE`, `--sessions-query-pool-size`) | 4 | Each connection's `query` pool, and its catalog connection's |
| `sessions.buildPoolSize` (`PUBLISHER_SESSIONS_BUILD_POOL_SIZE`, `--sessions-build-pool-size`) | 2 | Each connection's `build` pool |
| Connection field `queryPoolSize` | the setting | This connection's `query` pool, and its catalog connection's; at least 1 |
| Connection field `buildPoolSize` | the setting | This connection's `build` pool; at least 1 |

`sessions.total` (default 64) stays: the most sessions one server holds across every connection,
catalog connections and DuckDB attaches included. `sessions.waitMs`, `sessions.queueMax`,
`sessions.idleMs`, `sessions.maxLifetimeMs`, `sessions.loginsPerSecond`, `sessions.loginBurst` and
`sessions.breaker` keep their names and defaults, and now apply per connection (and per catalog
connection): a queue per pool, a login bucket and a breaker per connection.

### Behavior

| Configured | 0.26.x | 0.27.0 | What to do |
| ---------- | ------ | ------ | ---------- |
| Sessions a database sees from one Postgres or SQL Server connection | At most `sessions.perDatabase` (5 by default) per database per server (worker), shared by every connection that reached it | Up to 10 per connection per server (worker) at the defaults: its `query` pool (4), its `build` pool (2) and its catalog connection's `query` pool (4), plus connection tests in flight; a database reached by N connections from R servers can hold up to 10·N·R | Check each database's `max_connections` and each role's `CONNECTION LIMIT` against that sum before you upgrade; lower the pool sizes where it does not fit |
| `sessions.perDatabase` (`PUBLISHER_SESSIONS_PER_DATABASE`, `--sessions-per-database`), and its old names `postgres.poolMax` (`PUBLISHER_POSTGRES_POOL_MAX`, `--postgres-pool-max`) | The most sessions this server opened on one database, shared by every connection that reached it (default 5) | Warned at startup and ignored: it sizes nothing, and nothing is translated from it. Refused in a later release | Set `sessions.queryPoolSize` and `sessions.buildPoolSize` (or each connection's fields) for the total you want: per connection per server, query + build + query |
| `sessions.statementsPerDatabase` (`PUBLISHER_SESSIONS_STATEMENTS_PER_DATABASE`) | Statements in flight per database | Warned at startup and ignored: a pool's size is its statement limit. Refused in a later release | Remove it; size the pools instead |
| A connection's `sessionLimit` | Lowered its database's cap | Accepted and ignored, with a warning at load naming the connection, `queryPoolSize` and `buildPoolSize`. Refused in a later release | Replace it with the connection's `queryPoolSize` and `buildPoolSize` |
| Several connections to one database | One cap, shared; one connection's queries could wait behind another's | Each connection its own pools, login rate and refusal breaker | Count every connection in the database's total |
| Catalog reads (schema, catalog and collation reads, a package load's reads, a bind's reads, the `.sql()` schema read) | A `metadata` lane of the database's cap, at most 2 at once per database | The connection's catalog connection, its `query` pool sized like the connection's (4 at the default), so up to 4 per connection per server. A database that refused catalog work for lock or shared memory (`53200`) under many connections sees more of it at once | Lower `queryPoolSize` for connections to such a database, or run fewer connections to it |
| A login the database refuses for lack of connections (`53300`; SQL Server 17809, 10928, 10929, 10936) | Lowered the database's cap, for every connection that reached it | Lowers that connection's two pools in proportion, never past the lowered cap together; another connection to the same database is untouched until it meets the refusal itself | Nothing |
| A package load's, publish's or bind's catalog read waiting for a session | Up to `sessions.waitMs` (10 s), then the load stopped `503 CONNECTION_POOL_EXHAUSTED` | Until the load's, publish's or bind's own deadline, where a load or publish stops `504 PACKAGE_LOAD_TIMEOUT`; an interactive caller still waits `sessions.waitMs` | Nothing |
| A connection test | One test at a time per database, on a probe allowance under the cap | A fresh login on the connection's catalog connection's login token, outside every pool: never waits behind queries, builds or catalog reads; with no token left, `503 CONNECTION_POOL_EXHAUSTED` at once, `pool.cause` `login_rate`, and `pool.cap` is the burst. `POST /connections/test` names no environment, so each test gets a throwaway catalog connection and bucket: tests at once are bounded by `sessions.total`, not the burst. Tests get no budget or setting of their own: they are headroom inside `sessions.total`, by decision, to revisit in `/api/v1` | Retry a `login_rate` test after its `Retry-After`; count tests in flight in a database's headroom |
| A federated build (an extract or materialization over a Postgres source, read through DuckDB) | Needed a database cap of 4 | Holds two slots of its source connection's `build` pool (its attach and its own statement): one runs per connection at the default of 2, a second waits; at a pool of 1 it is refused at once, `sessions-cap-too-small` naming `buildPoolSize` | Keep `buildPoolSize` at 2 or more on a connection that federated builds read |
| A DuckDB connection's attached Postgres database | One query session of the database, above the query floor; refused past the room the cap left | One session per host under the DuckDB connection's own name, held only to `sessions.total`; refused at load (`sessions-cap-too-small`, naming `sessions.total`) only when the total has no room | Nothing, unless the warning names `sessions.total` |
| Idle sessions of two connections with the same login | Lent to each other | Never lent across connections | Nothing |
| A connection edit | Shared the database's cap while the old pool drained | Keeps the pools when only its pool sizes or description change; any other change to its session group (login, host, port, database, SSL, `setupSQL`, `pooler`, `buildStatementTimeoutMs`) opens full pools at once, the old one's statements finishing uncancelled (up to twice the sizes meanwhile; a second such edit during the drain waits on the first's statements) | Leave headroom for an edit's drain |
| `application_name` of a catalog read's Postgres session (and SQL Server `CONTEXT_INFO`) | `malloy-publisher/metadata/<path>` | `malloy-publisher/catalog/<path>` | Update monitoring that matches on the old name |

### Metrics

The `publisher_db_session*` instruments keep their names; their labels change.

| Metric | 0.27.0 | What to do |
| ------ | ------ | ---------- |
| `publisher_db_session*` label `connection` | The connection's own name (0.26.x: the first connection that reached the database) | Nothing, unless a dashboard sums by database |
| `publisher_db_session*` label `class` (new) | `query` or `build` (a catalog read's is `query`) | Nothing |
| `publisher_db_session*` label `catalog` (new) | `true` for the catalog connection's sessions, else `false` | Nothing |
| `publisher_db_session*` label `lane` | Kept beside `class` and `catalog` for 0.27; `metadata` for the catalog connection | Move a filter on `lane="metadata"` to `catalog="true"` before the next minor |
| `publisher_db_sessions_cap_effective` | Each pool's size in force, labelled `connection`, `class`, `catalog` (0.26.x: one per database) | Expect four series per connection where there was one per database |
| `publisher_db_sessions_open` | Labelled by `connection` and `catalog` | Update panels that grouped by database |

## 4. Check before you upgrade

- Find every place that sets `PUBLISHER_POSTGRES_POOL_MAX`, `PUBLISHER_SESSIONS_PER_DATABASE`,
  `postgres.poolMax`, `sessions.perDatabase`, `sessions.statementsPerDatabase` or a connection's
  `sessionLimit`, and replace each with `sessions.queryPoolSize`, `sessions.buildPoolSize` or the
  connection's `queryPoolSize` and `buildPoolSize`.
- For each database, count the connections that reach it and the servers that run them, multiply
  by query + build + query, and check the sum (plus build runners and headroom) against
  `max_connections` and each role's `CONNECTION LIMIT`.
- Update dashboards and alerts that filter the `lane` label or read `/status` `databases`.
