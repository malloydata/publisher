# Database sessions: one budget per database, and pressure that backs off

> **Status: proposed. A design; nothing in it ships.** Every setting, code, metric and route below
> is a sketch until it is built. It says how Publisher opens, shares, limits and gives back the
> sessions it holds against a customer database, and how it behaves when that database is under
> pressure. Where Publisher runs behind a host that places, rolls out and scales servers, this page
> says what Publisher does and what it asks of the host.

## 1. The problem and the rule

**What went wrong.** The failures we have seen were not a database running out of connection slots.
They were a burst of logins and statements against one database:

- A release made each package load open about ten times as many short-lived sessions. Collation
  reads ran one statement per session, because every pooled Postgres session is destroyed after
  one use, so one load logged in about 300 times instead of about 30.
- A rollout then cold-loaded many versions over the same databases at once. The database reported
  `out of shared memory`, not "too many connections". Publisher's own pool for each connection
  timed out waiting for a free session.
- Load workers were held table by table on the busy database, and retries and re-sends from clients
  multiplied the load.
- Earlier, a catalog connection with no connect timeout hung, and clients retried into it.

Each of these is fixed on main ([§2](#2-today)). None of them came from the per-connection
session count. A database or role connection limit (`53300`) has never been hit in production;
tests guard against it. Nothing shows sessions held idle for long. So the risks, in order:

| Risk | What drives it |
| --- | --- |
| Login rate and churn | one session per statement; every pod cold-loading at once |
| Concurrent statements on one database | many loads reading the catalog at once, which can exhaust locks or shared memory |
| Per-pod caps multiplied across a fleet | a rollout runs old and new pods together |
| Retry amplification | a failed read logs in again, and clients re-send |
| Concurrent session count | the secondary guard: a hard ceiling under all of the above |

**The rule.** Publisher holds one budget per database, not per connection or per environment.
Every session it opens against that database, for any purpose, counts against it. Sessions are
reused, logins are rate-limited, statements are admitted by lane, and pressure is met by waiting
in a bounded queue, never by logging in again.

| Term | Meaning |
| --- | --- |
| **Database** | one database on one server: host, port and database name. Two connections, in one environment or two, that name the same database share its budget |
| **Session** | one open server connection to the database (one Postgres backend) |
| **Login** | opening a session: a TCP and TLS handshake, authentication, and the connection's setup SQL |
| **Statement** | one SQL statement in flight on a session |
| **Lane** | the kind of work a statement does: `query` (a user's query), `metadata` (schema, catalog and collation reads, connection tests) or `build` (materialization and extract builds) |
| **Cap** | the most sessions this server may hold open on one database, across every lane and path |
| **Broker** | the process-wide component that owns every pool, the caps, the lanes and the login rate |

## 2. Today

The Postgres path, on main:

- `EnvironmentPooledPostgresConnection` (`packages/server/src/service/connection.ts:1372`) opens a
  pg-pool with `max` set to `postgres.poolMax` (default 5) and `maxUses: 1` (the constant at
  `connection.ts:1361`, set at `:1387`), so every query logs in, runs one statement and closes. The
  pool waits 30 s for a free session, then fails with `503 CONNECTION_POOL_EXHAUSTED`. A
  connection's own `statementTimeoutMilliseconds` becomes a `SET statement_timeout` in its setup
  SQL (`connection.ts:1559`-`1565`).
- An SSH-proxied Postgres connection gets the same pool, over a local tunnel endpoint
  (`proxyConnectionCache`, `connection.ts:1847`).
- There is one pool per connection name per environment config generation (the
  `postgresConnectionCache` at `connection.ts:1851`). Two environments over one database hold two
  pools and two caps. A connection edit makes a new generation and a new pool beside the old one
  until it drains.
- Load workers read schemas over RPC to the main thread
  (`packages/server/src/package_load/package_load_pool.ts:1538`, `:1687`), so their reads go
  through these pools.
- Collation reads hold one session for a load
  (`packages/server/src/service/materialization/serve/collation/catalog_io.ts`): it is given back
  after 1 s idle (`SESSION_IDLE_MS`, `:188`) and handed to a waiting query after a 250 ms slice
  (`SESSION_SLICE_MS`, `:200`). Given back means destroyed (`release(true)`, `:256`), so the waiter
  logs in again.
- Other reads run on the same pools with their own concurrency: upstream schema reads
  (`materialization/run/upstream_schema_read.ts`), bind and catalog reads
  (`materialization/run/database_column_read.ts`, `BIND_READ_CONCURRENCY = 4` at `:56`) and schema
  search (`service/db_utils.ts`, `SCHEMA_READ_CONCURRENCY = 8` at `:39`).
- DuckDB opens Postgres sessions itself, from its own pool inside the `postgres` extension, outside
  `postgres.poolMax`, in five places:
  - a `TYPE postgres` attach of a Postgres connection (`service/dialects/postgres.ts`);
  - a DuckLake catalog whose metadata lives in Postgres (`service/dialects/ducklake.ts:697`);
  - the DuckLake catalog read attach (`service/dialects/ducklake.ts:418`);
  - the admin API's `admin_pg` attach (`service/catalog_admin.ts:2142`);
  - storage-destination attaches (`service/postgres_conninfo.ts:979`-`1007`).

  None sets a pool limit. On the pinned DuckDB the extension's acquire mode defaults to `force`,
  which ignores the limit, and a parallel scan can open more sessions than the pool holds.
- The admin API's DuckLake write holds a Postgres advisory lock on the table
  (`CatalogAdmin.withTableLock`, `service/catalog_admin.ts:1127`-`1156`; `pg_advisory_lock` at
  `:1202`). It is one unpooled node-pg session (`connectPgClient`, `service/postgres_conninfo.ts`)
  on the admin catalog's database, not on a connection's.
- Timeouts that race a promise stop waiting but do not cancel the statement on the server.
- `query.maxConcurrent` (default 32) caps in-flight work per process, across every database.

Fixes already on main: a held catalog session per load (`catalog_io.ts`); a load that stops at a
busy database's first schema read with `503 DATABASE_BUSY` (#2058); a bounded, jittered retry of a
refused read (#2081); the `postgres_session_budget` integration spec, which counts logins from the
database's own connection log (#2090); and transient errors classified so one never takes a version
out of service (#2177). A connect timeout and a non-retryable error fixed the hung catalog
connection.

Other drivers:

- Snowflake keeps a pool with keep-alive (`service/snowflake_connection.ts:98`): `min` 1 and `max`
  20, which Publisher sets over the connector's own default of `max` 1.
- SQL Server is an `mssql` `ConnectionPool` with `min` 0 and `max` 4, the Malloy connector's
  defaults, which Publisher does not change.
- MySQL and Databricks use one session per connection.
- BigQuery and Trino have no sessions to speak of; they have request concurrency.

## 3. One pool per database

**Decided.** The broker keeps one pool per database for the whole process, keyed by host, port and
database name. For an SSH-proxied connection the key is the remote host, port and database behind
the tunnel, never the local endpoint, so a tunnel and a direct connection to one database share a
cap. Within it, sessions are grouped by what makes one session unlike another: the role,
the credentials and the digest of the connection's setup SQL. A session is lent only to a caller
with the same group. Every group counts against the database's cap. When the cap is full and
another group holds idle sessions, the broker closes one of them to make room.

Two caps apply. `sessions.perDatabase` (default 5) is the most sessions this server opens on one
database. `sessions.total` (default 64) is the most it opens across all databases. A login that
would cross either waits. `postgres.poolMax` becomes a deprecated alias of `sessions.perDatabase`.

**A per-connection limit.** A connection's config may carry an optional `sessionLimit`, which
overrides `sessions.perDatabase` for that connection's database. When several connections name one
database, the strictest wins: the database's cap is the lowest `sessionLimit` among them, or
`sessions.perDatabase` when none sets one. The field is additive to the API.

**Sessions are reused.** A session goes back to the pool after each use, not closed. On return the
broker runs, in order, each as its own round trip, since `DISCARD ALL` cannot run inside a
transaction block:

1. `ROLLBACK`, which ends any transaction a statement left open;
2. `DISCARD ALL`, which resets `SET` and `SET ROLE`, drops temporary tables and prepared statements,
   and releases advisory locks;
3. the connection's setup SQL again.

A session is destroyed instead only on a connection error, a cancel, or a failed reset step. An
ordinary statement error (a bad column, a type error) does not destroy it; the reset cleans up
after it, as `catalog_io.ts` keeps its held session today. This replaces `maxUses: 1`, whose only
job was to keep one caller's session state from reaching the next. The reset does the same job
without a login per statement.

**Lane settings at lend time.** The settings that differ by lane (§6) are applied when a session is
lent and reset when it comes back, so one group's sessions serve every lane.

**No nesting.** A holder never waits for a second lease. A load that holds a catalog session does
not take another; if it would need one, it gives back the first before it asks. So two holders can
never each wait for a session the other has.

**The escape hatch.** A connection with `pooler: "transaction"` gets one session per
statement, as today ([§9](#9-external-poolers-and-sizing)). There, `DISCARD ALL` resets whichever
server session the pooler lent, not the one the next statement gets.

**Pool shape.** `min` 0: an idle server holds no sessions. An idle session closes after 10 s
(`sessions.idleMs`). A session is closed after 30 min of life (`sessions.maxLifetimeMs`), even if
busy, at its next return, so a failover or a credential rotation is picked up.

**Everything counts.** The cap covers every path that opens a session on the database:

- user queries and authoring compiles;
- schema, catalog, collation and bind reads;
- connection tests and connection edits (an edited connection's pool takes over the old one's
  budget; it does not add to it);
- every place DuckDB opens Postgres sessions itself ([§2](#2-today)): a `TYPE postgres` attach, a
  DuckLake catalog's Postgres metadata, the DuckLake catalog read attach, the admin API's
  `admin_pg` attach and storage-destination attaches. Each reserves `k` sessions from the broker,
  released when the attach ends: 1 for a long-lived attach (one that serves federated queries),
  drawn from the `query` lane; `min(2, build ceiling)` for each build or extract attach, drawn from
  the `build` lane (§5). The attach is capped at `k` with `postgres_configure_pool(catalog_name, max_connections)` (or
  `pg_pool_max_connections`), not the deprecated `pg_connection_limit`, and
  `pg_pool_acquire_mode = 'wait'`, so a scan that wants more waits instead of opening one. Parallel
  scans are bounded (DuckDB's threads, or the extension's scan parallelism) so the pool cannot
  overshoot. The pool's connection cache stays on: turning it off logs in once per transaction;
- the admin API's DuckLake advisory-lock session. It is on the admin catalog's database, not a
  connection's, and holds its own small fixed reservation there: one session per lock held, drawn
from that database's `metadata` lane (§5).

## 4. Login rate

**Decided.** Logins to one database go through a token bucket: 5 new sessions a second, with a
burst of 5 (`sessions.loginsPerSecond`, `sessions.loginBurst`). A caller that finds no idle session
and no token waits in the queue. A login that fails still spends its token, so a database refusing
logins is not retried faster than the rate. This bounds churn even when the cap is high, and it is
the control aimed at the incident above.

Publisher does not stagger or jitter package loads. If a fleet ever needs its cold loads spread
out, the host's control plane does it, by how it rolls out.

## 5. Admission: lanes, statements, queue, refusal

**Decided.** Every statement is admitted before it gets a session.

**Lanes.** Each lane has a floor and a ceiling. The floor is held for that lane: other lanes may not
take it, with one exception at a cap of 3 (below). The ceiling is the most that lane may use. So queries keep running while metadata reads
saturate, and a burst of loads cannot take every session from users. The rule:

- **Floors, at a cap of 3 or more:** `query` half the cap, rounded up; `metadata` 1; `build` 0.
- **Ceilings:** `query` the cap less the `metadata` floor; `metadata` 4, and no more than the cap
  less the `query` floor. At a cap of 2 or more, `build` is
  `min(3, max(1, cap - the other lanes' floors))`: at least 1 and at most 3, however large the cap.
  A build is always allowed one session: where the floors fill the cap, that slot comes out of
  `query`'s room, never out of `metadata`'s floor.
- **A cap of 1 or 2:** no floors. A free session goes by priority: `query`, then `metadata`, then
  `build`. At a cap of 2 the `build` ceiling is 1. At a cap of 1 the one session goes by the same
  priority and the `build` ceiling is 1: a build may take it when nothing ahead of it waits.

| Cap | `query` | `metadata` | `build` | A build or extract attach reserves |
| --- | --- | --- | --- | --- |
| 10 | 5–9 | 1–4 | 0–3 | 2 |
| 5 (default) | 3–4 | 1–2 | 0–1 | 1 |
| 3 | 2 | 1 | 0–1 | 1 |
| 2 | 0–2 | 0–2 | 0–1 | 1 |
| 1 | 0–1 | 0–1 | 0–1 | 1 |

Each range is the floor and the ceiling. Past the build lane's 3, `query` takes the rest.

**The one exception: a cap of 3.** The floors (2 and 1) fill the cap, so a running build borrows one
of `query`'s floor sessions. Nothing is pre-empted: the build keeps its session until it ends, and
a query that arrives meanwhile waits for it. It is the only case where a floor is not fully held.

**Reservations draw from a lane.** A long-lived DuckDB attach, which serves federated queries,
reserves its 1 from the `query` lane. A build or extract attach reserves `min(2, build ceiling)`
from the `build` lane. The DuckLake advisory lock reserves from `metadata`. A reservation that
would exceed its lane's ceiling waits, then answers `503` like any other borrower.

**A long-lived attach needs a cap of 2.** At a cap of 1 a long-lived attach, while open, holds the
database's only session. When a package loads and a long-lived DuckDB Postgres attach sits on a
database whose cap (`sessionLimit`, or `sessions.perDatabase`) is below 2, the load warns
`sessions-cap-too-small`, naming the connection, its cap, and that 2 is the minimum. It is a
warning, not a refusal: the package loads and serves. The warning shows in `/status` and in the
logs.

**Three lanes, for now.** Builds keep running in serving workers for the next releases, so a
serving worker has all three lanes. The `build` lane's ceiling is also the per-database cap on
concurrent builds, which is missing today. When builds move to per-build runners (the
[build runner design](build-runner.md)), serving workers drop to two lanes, `query` and `metadata`.
A runner has its own broker, with a small cap per database: `sessions.runnerPerDatabase`, 3 by
default.

**Concurrent statements.** Separate from sessions, a cap on statements in flight per database
(`sessions.statementsPerDatabase`). A Postgres session runs one statement at a time, so for
Postgres this cap binds only when it is set below the session cap; it defaults to the session cap.
It matters most for HTTP drivers (BigQuery, Trino), which have no sessions; for them it defaults to
the existing process-wide `query.maxConcurrent` (32), not 5. The `metadata` lane is held tighter
for every driver: at most 2 catalog statements in flight per database, however many loads are
running. That is what limits many loads reading the catalog at once, and it is the answer to
`out of shared memory` (`53200`), which the breaker does not handle.

**The queue.** A caller that cannot be admitted waits in a bounded queue, per database and lane,
with a deadline (`sessions.waitMs`). When the queue is full (`sessions.queueMax`), or the deadline
passes, the request fails with `503 CONNECTION_POOL_EXHAUSTED` and a `Retry-After`. The message
names the connection and the lane. A load's metadata read keeps today's `503 DATABASE_BUSY`.

**The breaker.** A login refused with `53300` (too many connections, which covers a role's
connection limit too) or by a pooler opens a breaker for that database. It does not open on
`53200` (`out of shared memory`); the metadata limit above addresses that.
 While it is open the effective cap drops (to
the sessions open now, less one, at least one) for a cool-down, then climbs back one session at a
time. The breaker is on by default; `sessions.breaker` turns it off.

## 6. Per-session protection

**Decided.** Each session gets limits by lane, set when it is lent and reset when it comes back
(§3):

- `statement_timeout`, per lane: shorter for metadata, the query timeout for queries, longer for
  builds. The query lane's is `sessions.queryStatementTimeoutMs` and the metadata lane's is
  `sessions.metadataStatementTimeoutMs`. A connection's own `statementTimeoutMilliseconds` still
  applies: when it is lower than the lane's, it wins;
- `lock_timeout`, so a catalog read never waits behind a long DDL lock;
- `idle_in_transaction_session_timeout`, so a session a client abandoned mid-transaction is ended
  by the database;
- `default_transaction_read_only` on the metadata lane, so a catalog read cannot write;
- `application_name` naming the lane and path (`malloy-publisher/metadata/collation`, say), so
  `pg_stat_activity` shows what each session is for.

**Real cancel.** When a client-side timeout fires, the broker sends the database a cancel request
for that statement, and destroys the session if the cancel does not land. Today a timed-out
statement keeps running on the server.

**Result caps.** A row cap and a byte cap per result. They reuse the existing `query.maxRows` and
`query.maxResponseBytes`; there are no new keys. A statement over either is cancelled and fails,
rather than filling the server's memory.

## 7. Fewer statements

The cheapest session is the one never opened. Three changes cut statements:

- **Batch catalog reads.** One read per schema, not per table: a file's first schema read today
  holds a load worker for every table on a busy database (issue #2162).
- **Compile served versions from stored contracts.** The [inputs design](inputs.md#8-how-publisher-builds-it)
  compiles a published version against its stored contracts, with no live schema fetch per load.
  It is the biggest structural reduction: a cold load of a version reads the catalog once, to
  check its contracts, not once per file.
- **A shared catalog cache.** A short-lived cache of catalog and capability reads, keyed by
  database, shared across environments, so two environments over one database read it once.

## 8. Retries that do not amplify

**Decided.**

- Backoff is exponential with full jitter.
- Each database has a retry budget: retries may add at most a fixed share of its recent statements.
  Past the budget, a failure is returned, not retried.
- A caller retries by waiting in the queue for a session, not by logging in again.
- A statement that is not idempotent is never retried automatically. Reads are; builds retry only
  where the build itself is idempotent.
- The broker's `503 CONNECTION_POOL_EXHAUSTED` answers with `Retry-After`, so well-behaved clients
  back off rather than re-send at once. Not every `503` does: `QUERY_RESOURCES_EXHAUSTED` carries
  none, by design, since a query that alone needs more memory than it may use fails every time.

## 9. External poolers and sizing

**Decided.** A connection may sit behind a pooler (PgBouncer in transaction mode, a cloud proxy).
Detection is not reliable: PgBouncer passes `DISCARD ALL` through and does not identify itself. So
the connection declares it, in one connection field, `pooler: "none" | "transaction"` (default
`"none"`). `"transaction"` both declares the pooler and turns off session reuse; there is no
separate reuse flag. In pooler mode, session reuse is off,
and so is every feature that relies on session state: held sessions, `SET` in setup that must
outlive a statement, and session advisory locks. A DuckLake catalog behind a transaction-mode pooler is refused with a clear error, since its
lock cannot hold.

**Sizing.** Sizing is the host's job; Publisher takes no replica count and makes no
`max_connections` check. For one database, every serving replica's cap, every build runner's cap,
and headroom for other clients must stay under the database's `max_connections` (and under the
role's `CONNECTION LIMIT`):

```
serving cap x replicas + runner cap x concurrent runners + headroom <= max_connections
```

During a rollout old and new pods run together, so "replicas" is the peak, not the steady state.
The host sizes each pod's cap for that peak. The host also budgets `runner cap x concurrent runners`
per connection, and admits runners per connection; that admission is open in the
[build runner design](build-runner.md). For a large fleet, put a pooler in front of the database
and let it hold the connections.

## 10. Observability

**Decided.** Metrics per database and lane:

- sessions open, in use and idle;
- callers waiting, and wait time;
- logins per second, and logins refused;
- statements in flight;
- exhaustions (`CONNECTION_POOL_EXHAUSTED`) and refusals;
- breaker state, and the effective cap.

`GET /api/v0/status` gains a `databases` block, one entry per database, by a name that leaves out
credentials: sessions open, in use and waiting, the effective cap, and the breaker's state. Alert guidance: logins per second well above the steady rate; a breaker
open; exhaustions above zero for a sustained window; waits approaching `sessions.waitMs`.

## 11. Other drivers

The broker's caps and lanes apply to every driver; what it can do with a session differs.

| Driver | Under this design |
| --- | --- |
| Postgres | everything above |
| Snowflake | the pool's `max` comes from the cap; `min` 0, so an idle server holds no session |
| SQL Server | the pool's `max` comes from the cap; `min` 0 as today; lanes, and a reset between uses |
| MySQL, Databricks | the single session is wrapped with lanes and a reset between uses |
| BigQuery, Trino | no sessions: a concurrency cap per database (project, catalog) only |

## 12. The session budget spec

The `postgres_session_budget` spec today pins the logins main measures, ceilings that only go down.
Under this design its numbers become invariants against the cap:

- never more sessions open at once than the cap;
- logins per step at most the cap plus a small reconnect allowance;
- refused logins 0.

New steps:

- two environments over one database share one cap;
- a connection edit stays under the cap while the old pool drains;
- queries proceed while metadata reads saturate their lane.

## 13. Phases

Few, large PRs, in order:

1. **The broker core, for Postgres:** one pool per database with reuse and reset, the per-database
   key (SSH tunnels included), `sessionLimit`, and the connection field `pooler: "transaction"`,
   which is reuse's escape hatch (§3, §9); the reservations for every DuckDB Postgres
   attach and for the DuckLake advisory lock (§3); the login token bucket (§4), which is the control
   aimed at the incident; admission, lanes, the statement cap, the queue and the breaker (§5);
   per-session protection with real cancel (§6); retries (§8) and metrics (§10). The session budget
   spec moves to invariants (§12).
2. **Fleet:** the sizing guidance (§9) in
   [configuration.md](configuration.md) and [deployment.md](deployment.md).
3. **Other drivers** (§11).

The release that ships PR 1 carries a release note: `postgres.poolMax` becomes a deprecated alias
of `sessions.perDatabase`, which is per database and covers every driver. Three connections to one
database at 5 each used to open up to 15 sessions; now they share 5. A caller waits for a session
up to `sessions.waitMs` (10 s), down from today's 30 s, before its `503`.

Inputs PR 1 (#2452) waits on PR 1 here for its session budget. The fewer-statements changes (§7)
land with their own designs.

## 14. Decided, and open

Decided:

1. One process-wide pool per database, with a cap per database and per server. Sessions are reused
   (`ROLLBACK`, `DISCARD ALL`, setup again; destroyed on a connection error, a cancel or a failed
   reset), with one session per statement on a connection with `pooler: "transaction"`. `min` 0,
   an idle timeout of 10 s, a life of 30 min. Every DuckDB Postgres attach,
   the DuckLake lock, connection tests and edits count against the cap.
2. A token bucket on logins per database: 5 a second, burst 5. A failed login spends a token.
3. Admission by lane (`query`, `metadata`, `build`, each with a floor and ceiling), a separate cap
   on concurrent statements, a bounded queue with a deadline, then `503 CONNECTION_POOL_EXHAUSTED`
   with `Retry-After`, and a breaker that lowers the cap on a refused login.
4. Per-session `statement_timeout` by lane, `lock_timeout`,
   `idle_in_transaction_session_timeout`, read-only metadata, real server-side cancel,
   `application_name` per lane and path, and row and byte caps.
5. Fewer statements, as direction: batched catalog reads, contract-compiled versions, a shared
   catalog cache. Each lands with its own design, not in this one's phases.
6. Retries with jittered exponential backoff, a budget per database, waiting rather than logging
   in again, and no automatic retry of a statement that is not idempotent.
7. Pooler mode, declared by the connection field `pooler: "none" | "transaction"`, turns off reuse
   and session-state features; the sizing rule in §9.
8. Metrics per database and lane, and a `databases` block in status.
9. The other drivers as §11 says.
10. The session budget spec as invariants against the cap.
11. **A per-connection `sessionLimit`**, optional, overrides `sessions.perDatabase` for that
    connection's database; when connections share a database the lowest wins. Additive to the API.
12. **Settings:** `sessions.perDatabase` (5), `sessions.total` (64), `sessions.waitMs` (10000) and
    `sessions.queueMax` (100). `postgres.poolMax` becomes a deprecated alias of
    `sessions.perDatabase`.
13. **No replica hint and no `max_connections` check.** The sizing formula is documented (§9);
    sizing is the host's job.
14. **The DuckDB attach reservation:** every attach DuckDB makes to Postgres reserves `k` from the
    broker: 1 from the `query` lane for a long-lived attach that serves federated queries, and
    `min(2, build ceiling)` from the `build` lane for each build or extract attach. It is capped per
    catalog at `max_connections = k` with `pg_pool_acquire_mode = 'wait'`, parallel scans are
    bounded so the pool cannot overshoot, and the pool's connection cache stays on.
15. **Three lanes now.** Builds keep running in serving workers for the next releases, and the
    `build` lane is the per-database cap on concurrent builds. When builds move to per-build
    runners, serving workers drop to two lanes; a runner has its own broker with a cap of 3 per
    database by default. The host budgets runners per connection, and the sizing formula counts
    them.
16. **The breaker is on by default**, with `sessions.breaker` to turn it off.
17. **The concurrent-statement cap** (`sessions.statementsPerDatabase`) **defaults to the session
    cap**, and for HTTP drivers (BigQuery, Trino) to `query.maxConcurrent` (32). The `metadata`
    lane runs at most 2 catalog statements at once per database.
18. **The login rate:** 5 new sessions a second per database, burst 5 (`sessions.loginsPerSecond`,
    `sessions.loginBurst`).
19. **No staggered or jittered package loads.** If a fleet ever needs its loads spread out, the
    host's control plane does it.
20. **The lane rule.** At a cap of 3 or more, the `query` floor is half the cap rounded up, the
    `metadata` floor 1 and the `build` floor 0; at a cap of 1 or 2 there are no floors and a free
    session goes by priority, `query`, `metadata`, then `build`. At a cap of 2 or more the `build`
    ceiling is `min(3, max(1, cap - the other lanes' floors))`, the extra slot coming out of
    `query`'s room, never `metadata`'s floor; at a cap of 1 or 2 it is 1. At a cap of 3 a running
    build borrows one of `query`'s floor sessions, with no pre-emption: the one case where a floor
    is not fully held. A long-lived DuckDB attach reserves from
    `query`, a build or extract attach from `build`, and the DuckLake lock from `metadata`; a
    reservation past its lane's ceiling waits, then answers `503`. The worked examples are in §5.
21. **Names:** `sessions.idleMs`, `sessions.maxLifetimeMs`, `sessions.loginsPerSecond`,
    `sessions.loginBurst`, `sessions.statementsPerDatabase`, `sessions.breaker`,
    `sessions.runnerPerDatabase`, `sessions.queryStatementTimeoutMs` and
    `sessions.metadataStatementTimeoutMs`, whose value is deliberately deferred to PR 1, where it
    is measured; the connection field `pooler`; result caps reuse
    `query.maxRows` and `query.maxResponseBytes`; `/status` gains a `databases` block.
22. **`sessions-cap-too-small`**, a warning: a package load with a long-lived DuckDB Postgres
    attach on a database whose cap is below 2. It names the connection, its cap, and the minimum
    of 2, and shows in `/status` and the logs. The package still loads.

No design item is open.

## Appendix A: settings and fields

Names follow the settings registry; each gets its `PUBLISHER_` variable and its flag from the key.

| Key | Default | Meaning |
| --- | --- | --- |
| `sessions.perDatabase` | 5 | most sessions this server opens on one database |
| `sessions.total` | 64 | most sessions this server opens across all databases |
| `sessions.waitMs` | 10000 | how long a caller waits in the queue before `503` |
| `sessions.queueMax` | 100 | callers that may wait per database and lane |
| `sessions.idleMs` | 10000 | an idle session closes after this |
| `sessions.maxLifetimeMs` | 1800000 (30 min) | a session closes at its next return after this |
| `sessions.loginsPerSecond` | 5 | new sessions a second per database (the token bucket's rate) |
| `sessions.loginBurst` | 5 | logins a database may take at once above the rate (the bucket's size) |
| `sessions.statementsPerDatabase` | the session cap; `query.maxConcurrent` (32) for BigQuery and Trino | statements in flight per database |
| `sessions.breaker` | `true` | the refusal breaker; `false` turns it off |
| `sessions.runnerPerDatabase` | 3 | a build runner's per-database cap |
| `sessions.queryStatementTimeoutMs` | `query.timeoutMs` | the `query` lane's `statement_timeout` |
| `sessions.metadataStatementTimeoutMs` | shorter than the query lane's; the value is set in PR 1 | the `metadata` lane's `statement_timeout` |
| `postgres.poolMax` | (alias) | deprecated alias of `sessions.perDatabase` |
| `query.maxRows`, `query.maxResponseBytes` | as today | the result caps (§6); no new keys |

Connection fields, both optional and additive to the API:

| Field | Default | Meaning |
| --- | --- | --- |
| `sessionLimit` | none | overrides `sessions.perDatabase` for this connection's database; the lowest among connections that share one wins |
| `pooler` | `"none"` | `"transaction"` declares a transaction-mode pooler and turns off session reuse and session-state features |

Fixed, not settings: the `metadata` lane's limit of 2 catalog statements per database, the lane
floors and ceilings (§5), and the DuckDB attach reservations (1 from `query` for a long-lived
attach; `min(2, build ceiling)` from `build` per build or extract attach).

`GET /api/v0/status` gains a `databases` block (§10).

Codes: `503 CONNECTION_POOL_EXHAUSTED` (with `Retry-After`) for a request that waited out the queue;
`503 DATABASE_BUSY` for a load's metadata read, as today. Both exist on main. One new load warning:

| Code | Severity | When |
| --- | --- | --- |
| `sessions-cap-too-small` | warn | a package loads with a long-lived DuckDB Postgres attach on a database whose cap (`sessionLimit` or `sessions.perDatabase`) is below 2; names the connection, its cap and the minimum of 2; shown in `/status` and the logs |

