# Database sessions: one budget per database, and pressure that backs off

> **Status: partly built.** The Postgres broker is built and merged in #2461. SQL Server on it is in
> review in #2468, and the package-load deadline in #2473. Each section says which of its parts are
> **built** (merged in #2461, or in review in the PR named) and which are **decided** but not built
> yet. Where this page and #2461 differ, #2461 is what shipped and this page's text is superseded by
> it; [connections.md](connections.md#sizing-the-session-budget) describes the broker as built. The page
> says how Publisher opens, shares, limits and gives back the sessions it holds against a customer
> database, and how it behaves when that database is under pressure. Where Publisher runs behind a
> host that places, rolls out and scales servers, it says what Publisher does and what it asks of
> the host.
>
> Sessions are one budget a database imposes; memory is the server's own. DuckDB's memory is
> bounded across instances and released under pressure in #2483 (`duckdb.memoryLimit`), and the
> memory governor reports a server stuck on native memory unready, then restarts it, in #2482
> ([upgrading-to-0.25.md](upgrading-to-0.25.md#the-memory-governor)).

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
| **Lane** | the kind of work a statement does: `query` (a user's query, or a connection test), `metadata` (schema, catalog and collation reads) or `build` (materialization and extract builds) |
| **Cap** | the most sessions this server may hold open on one database, across every lane and path |
| **Broker** | the process-wide component that owns every pool, the caps, the lanes and the login rate |

## 2. Today

This section describes main before #2461 (at f7b04a327); file names are from there, without line
numbers.

The Postgres path, on main:

- `EnvironmentPooledPostgresConnection` (`packages/server/src/service/connection.ts`) opens a
  pg-pool with `max` set to `postgres.poolMax` (default 5) and `maxUses: 1` (a constant in
  `connection.ts`), so every query logs in, runs one statement and closes. The
  pool waits 30 s for a free session, then fails with `503 CONNECTION_POOL_EXHAUSTED`. A
  connection's own `statementTimeoutMilliseconds` becomes a `SET statement_timeout` in its setup
  SQL (`connection.ts`).
- An SSH-proxied Postgres connection gets the same pool, over a local tunnel endpoint
  (`proxyConnectionCache`, `connection.ts`).
- There is one pool per connection name per environment config generation (the
  `postgresConnectionCache` in `connection.ts`). Two environments over one database hold two
  pools and two caps. A connection edit makes a new generation and a new pool beside the old one
  until it drains.
- Load workers read schemas over RPC to the main thread
  (`packages/server/src/package_load/package_load_pool.ts`), so their reads go
  through these pools.
- Collation reads hold one session for a load
  (`packages/server/src/service/materialization/serve/collation/catalog_io.ts`): it is given back
  after 1 s idle (`SESSION_IDLE_MS`) and handed to a waiting query after a 250 ms slice
  (`SESSION_SLICE_MS`). Given back means destroyed (`release(true)`), so the waiter
  logs in again.
- Other reads run on the same pools with their own concurrency: upstream schema reads
  (`materialization/run/upstream_schema_read.ts`), bind and catalog reads
  (`materialization/run/database_column_read.ts`, `BIND_READ_CONCURRENCY = 4`) and schema
  search (`service/db_utils.ts`, `SCHEMA_READ_CONCURRENCY = 8`).
- DuckDB opens Postgres sessions itself, from its own pool inside the `postgres` extension, outside
  `postgres.poolMax`, in five places:
  - a `TYPE postgres` attach of a Postgres connection (`service/dialects/postgres.ts`);
  - a DuckLake catalog whose metadata lives in Postgres (`service/dialects/ducklake.ts`);
  - the DuckLake catalog read attach (`service/dialects/ducklake.ts`);
  - the admin API's `admin_pg` attach (`service/catalog_admin.ts`);
  - storage-destination attaches (`service/postgres_conninfo.ts`).

  None sets a pool limit. On the pinned DuckDB the extension's acquire mode defaults to `force`,
  which ignores the limit, and a parallel scan can open more sessions than the pool holds.
- The admin API's DuckLake write holds a Postgres advisory lock on the table
  (`CatalogAdmin.withTableLock`, `service/catalog_admin.ts`; `pg_advisory_lock`). It is one unpooled node-pg session (`connectPgClient`, `service/postgres_conninfo.ts`)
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

- Snowflake keeps a pool with keep-alive (`service/snowflake_connection.ts`): `min` 1 and `max`
  20, which Publisher sets over the connector's own default of `max` 1.
- SQL Server is an `mssql` `ConnectionPool` with `min` 0 and `max` 4, the Malloy connector's
  defaults, which Publisher does not change.
- MySQL and Databricks use one session per connection.
- BigQuery and Trino have no sessions to speak of; they have request concurrency.

## 3. One pool per database

**Built (#2461).** The broker (`service/sessions/broker.ts`) keeps one pool per database
for the whole process, keyed by host, port and database name. For an SSH-proxied connection the key
is the remote host, port and database behind the tunnel, never the local endpoint, so a tunnel and a
direct connection to one database share a cap. Within it, sessions are grouped by what makes one
session unlike another: the role, the credentials and the digest of the connection's setup SQL. A
session is lent only to a caller with the same group. Every group counts against the database's
cap. When the cap is full and another group holds idle sessions, the broker closes one of them to
make room. Every Postgres path goes through it, an unnamed lookup of a default Postgres connection
included.

Two caps apply. `sessions.perDatabase` (default 5) is the most sessions this server opens on one
database. `sessions.total` (default 64) is the most it opens across all databases. A login that
would cross either waits. `postgres.poolMax` is a deprecated alias of `sessions.perDatabase`.

**A per-connection limit.** A connection's config may carry an optional `sessionLimit`, which can
only lower its database's cap, never raise it. When several connections name one database, the
strictest wins: the database's cap is `min(sessions.perDatabase, the lowest sessionLimit among
them)`. To raise a database's cap, raise `sessions.perDatabase` (and `sessions.total`, and any lower
`sessionLimit`). The cap in force, `capEffective`, is `min(sessions.perDatabase, sessions.total,
sessionLimit)`, lowered further while the breaker is open (§5, §10). The field is additive to the API. A connection test does
not apply `sessionLimit`: testing a connection never lowers its database's cap.

**A connection test logs in fresh.** It takes a session group of its own, so it is never lent an
idle session of a live connection with the same login: it proves the credentials it was given. Its
login counts under the database's cap and spends a login token (§4), and its session is closed when
the test ends, never pooled.

**Sessions are reused.** A session goes back to the pool after each use, not closed. On return the
broker runs, in order, each as its own round trip, since `DISCARD ALL` cannot run inside a
transaction block:

1. `ROLLBACK`, which ends any transaction a statement left open;
2. `DISCARD ALL`, which resets `SET` and `SET ROLE`, drops temporary tables and prepared statements,
   and releases advisory locks;
3. the connection's setup SQL again.

A session is destroyed instead only on a connection error, a cancel (a statement that ended with
`57014`, whoever cancelled it, included), a failed reset step, or a custom setting (below). An
ordinary statement error (a bad column, a type error) does not destroy it; the reset cleans up after
it. This replaces `maxUses: 1`, whose only job was to keep one caller's session state from reaching
the next. The reset does the same job without a login per statement. A waiter claims a session
that is being reset rather than logging in again.

**A session that set a custom setting is closed, not pooled.** A statement that sets a custom
(dotted) setting, by `set_config(...)` or `SET app.tenant = ...`, leaves its name behind past
`DISCARD ALL`, so the next caller would read `''` where a fresh session reads null. The broker sees
such a setting in the statement's text (`statementTextOf`), through quotes and comments, and closes
the session when it comes back. It fails closed: a statement whose SQL it cannot read (a query
object with no readable text) marks its session to be closed too. A setting set inside a function
the statement calls is not seen.

**Fixed timings, not settings.** The driver's connect times out after 30 s (connect to ready, with
keep-alive on). A whole login, setup included, is abandoned after 35 s. The reset, the setup and
the lane settings applied at lend each have 10 s. A session that misses any of these is destroyed
and its slot freed.

**Lane settings at lend time.** The settings that differ by lane (§6) are applied when a session is
lent and reset when it comes back, so one group's sessions serve every lane.

**No nesting.** A holder never waits for a second lease. A load that holds a catalog session does
not take another; if it would need one, it gives back the first before it asks. So two holders can
never each wait for a session the other has. A nested lease throws `NestedSessionLeaseError` in
development and specs, and is logged once in production.

**The escape hatch.** A connection with `pooler: "transaction"` gets one session per
statement, as before ([§9](#9-external-poolers-and-sizing)). There, `DISCARD ALL` resets whichever
server session the pooler lent, not the one the next statement gets, so such a connection runs none
of its per-session setup, with a warning (§9).

**Pool shape.** `min` 0: an idle server holds no sessions. An idle session closes after 10 s
(`sessions.idleMs`). A session is closed after 30 min of life (`sessions.maxLifetimeMs`), even if
busy, at its next return, so a failover or a credential rotation is picked up.

**Everything counts**, with the exceptions named below (the admin API's catalog reads and lock, a
DuckLake catalog's pool, and a long-lived attach a shared DuckDB instance keeps uncounted, open
item 1). The cap covers every path that opens a session on the database:

- user queries and authoring compiles;
- schema, catalog, collation and bind reads (`catalog_io.ts`'s held session is gone: each catalog
  read takes a `metadata` lease of its own);
- connection tests and connection edits (an edited connection's pool takes over the old one's
  budget; it does not add to it);
- every `TYPE postgres` attach DuckDB makes for a connection's attached database or a build's
  federated source. (The admin API's `admin_pg` attach is not counted: `withCatalogDatabase` caps
  its DuckDB pool at 1 but reserves nothing in the broker, so each admin catalog read running at
  once adds one session beyond the cap; §9 counts them in sizing.) Right after the `ATTACH`, its catalog's pool is capped at
  what it reserves with `postgres_configure_pool(catalog_name, max_connections = k,
  acquire_mode = 'wait')`, so a scan that wants more waits instead of opening one. Measured on
  DuckDB 1.5.5 against Postgres: eight threads and parallel scans stay within the cap, and joins at
  a cap of 1 do not deadlock. The pool's connection cache stays on: turning it off logs in once per
  transaction.
  - **A long-lived attach** (a connection's attached database, which serves federated queries)
    reserves 1 session from the `query` lane, for as long as it is attached. It may take only the
    `query` sessions above the `query` floor, and leaves room for one federated build, so direct
    queries keep their floor (§5). Builds have no floor: a build that waits for its attach under a
    steady query load at the `query` ceiling fails `connection_pool_exhausted` after
    `sessions.waitMs` (retryable); only a running build borrows the top of the `query` floor (§5,
    open item 2).
  - **A build or extract attach** reserves 1 session from the `build` lane, and its DuckDB pool is
    capped at 1. The build's own Postgres statements on that database run under the reservation, so
    a build never waits behind its own attach. As many builds run at once on one database as the
    `build` ceiling allows: 1 at a cap of 4 or 5, 2 at 6 or 7, 3 from a cap of 8. A federated build
    holds two sessions, its attach and its own statement, so it needs a cap of at least 4; below
    that its attach is refused at once with `sessions-cap-too-small` (§5). The build's statements
    under its reservation never take the `metadata` floor's slot, and are not held to
    `sessions.statementsPerDatabase` (§5). A build's own statement takes a session its reservation
    already counted, so it is not counted against the `build` lane's ceiling (it still counts
    against the cap and the floors): at a cap of 6 a second build's attach is admitted while the
    first build's statement runs. A federated build's attach that waited is refused with
    `sessions-cap-too-small` if the cap fell below 4 meanwhile (a new `sessionLimit`), as a new one
    is at arrival.
  - **An attach whose connection lists several hosts** (`host=a,b`) reserves its session on every
    listed host's database, so no host's cap is exceeded whichever one libpq reaches. The attach's
    connection string is read as libpq reads it: a URI's query parameters (`port`, `host`,
    `hostaddr`, `dbname`) decide which databases it reserves on, an empty host position
    (`a:5432,:6543`) is a host of its own, paired with its port by position, and a string with no
    `dbname` keeps the client's resolved database (its `PGDATABASE` default) before the user name.
  - **Reservations are given back** once the DuckDB connection's native calls settle (its
    disconnect waits for them), not when its wrapper closes. An environment whose construction
    fails releases its connections, so its members do not keep a database's cap lowered.
- a DuckLake catalog whose metadata lives in Postgres (a connection's, the catalog read attach, a
  storage destination's), and its catalog-format preflight: DuckDB's pool for it is capped at 2
  with `wait`. At 1, a DuckLake transaction that reads its catalog again waits on itself. These
  sessions are not reserved in the broker. A cap that cannot be set is logged, and the catalog keeps
  DuckDB's own pool, as before.
- **Decided, not built:** the admin API's DuckLake advisory-lock session. It is on the admin
  catalog's database, not a connection's, and holds its own small fixed reservation there: one
  session per lock held, drawn from that database's `metadata` lane (§5). Today it is still its
  own unpooled session, outside the cap.

**A known DuckDB risk.** On DuckDB 1.5.x, closing a connection while an explicit transaction is open
on a Postgres-backed catalog (a `postgres` attach, or a DuckLake whose catalog is in Postgres) whose
session the server has terminated aborts the process: the implicit rollback throws past a
destructor. It is filed upstream as duckdb/duckdb-postgres#684 and fixed in DuckDB 2.0, which
Publisher reaches through Malloy's DuckDB pin. Until then the rule is to roll back before closing:
the build session already does, and #2472 (merged) pins that rule with a regression test, refuses
an admin DuckDB `setupSQL` that leaves a transaction open, and guards the specs. The broker makes a
terminated session more likely than before, since it destroys a session on a cancel, so this guard
matters more under it.

## 4. Login rate

**Built (#2461).** Logins to one database go through a token bucket: 5 new sessions a
second, with a burst of 5 (`sessions.loginsPerSecond`, `sessions.loginBurst`). A caller that finds
no idle session and no token waits in the queue. A login that fails still spends its token, so a
database refusing logins is not retried faster than the rate. This bounds churn even when the cap
is high, and it is the control aimed at the incident above. The logins DuckDB makes for a
`TYPE postgres` attach are outside the bucket: the broker reserves the attach's session, but DuckDB
opens it itself, so repeated attaches can log in faster than the rate.

A connection with `pooler: "transaction"` skips the bucket: its logins go to the pooler, which holds
the database's sessions. Its cap and the breaker still apply.

Publisher does not stagger or jitter package loads. If a fleet ever needs its cold loads spread
out, the host's control plane does it, by how it rolls out.

## 5. Admission: lanes, statements, queue, refusal

**Built (#2461).** Every statement is admitted before it gets a session. The whole lane
rule lives in `service/sessions/lanes.ts`.

**Lanes.** Each lane has a floor and a ceiling. The floor is held for that lane: other lanes may not
take it, with one exception: a running build may borrow the top slot of the `query` floor (below).
The ceiling is the most that lane may use. So queries keep running while metadata reads saturate,
and a burst of loads cannot take every session from users. The rule:

- **Floors, at a cap of 3 or more:** `query` half the cap, rounded up; `metadata` 1; `build` 0.
- **Ceilings:** `query` the cap less the `metadata` floor; `metadata` 4, and no more than the cap
  less the `query` floor. At a cap of 3 or more, `build` is
  `min(3, max(1, cap - the other lanes' floors))`: at least 1 and at most 3, however large the cap.
  It reaches 3 at a cap of 8. A build is always allowed one session: where the floors fill the cap,
  that slot comes out of `query`'s room, never out of `metadata`'s floor.
- **A cap of 1 or 2:** no floors. A free session goes by priority: `query`, then `metadata`, then
  `build`. The `build` ceiling is 1, so at a cap of 2 a query always has the other session. At a
  cap of 1 a build may take the one session when nothing ahead of it waits.

| Cap | `query` | `metadata` | `build` | Long-lived attaches allowed |
| --- | --- | --- | --- | --- |
| 10 | 5–9 | 1–4 | 0–3 | 4 |
| 8 | 4–7 | 1–4 | 0–3 | 3 |
| 7 | 4–6 | 1–3 | 0–2 | 2 |
| 6 | 3–5 | 1–3 | 0–2 | 2 |
| 5 (default) | 3–4 | 1–2 | 0–1 | 1 |
| 4 | 2–3 | 1–2 | 0–1 | 0 |
| 3 | 2 | 1 | 0–1 | 0 |
| 2 | 0–2 | 0–2 | 0–1 | 1 |
| 1 | 0–1 | 0–1 | 0–1 | 0 |

Each range is the floor and the ceiling. Past the build lane's 3, `query` takes the rest. A build or
extract attach reserves 1 at every cap. A federated build (its attach and its own statement) runs
from a cap of 4.

**The one exception: a build borrows the top of the `query` floor.** Where the floors and the
long-lived attaches leave a build no room (a cap of 3 or 4; a cap of 5 with a long-lived attach),
a running build borrows the top slot of the
`query` floor, at any cap. Nothing is pre-empted: the build keeps its session until it ends, and a
query that arrives meanwhile waits for it. Direct queries keep at least one slot of their floor
whenever the floor is more than one. A build's own statements under its reservation never take the
`metadata` floor's slot, so a catalog read always finds one. It is the only case where a floor is
not fully held.

**Strictly first in, first out.** Each lane serves its waiters in the order they arrived.

**Reservations draw from a lane.** A long-lived DuckDB attach reserves its 1 from the `query` lane;
a build or extract attach its 1 from the `build` lane. The `build` ceiling counts builds (their
reservations), not a build's own statement under its reservation. A build reservation that would
exceed the lane's ceiling waits, then answers `503` like any other borrower. (The DuckLake advisory lock is to
reserve from `metadata`; that is decided, not built, §3.)

**Long-lived attaches and the cap.** A long-lived attach may take only the `query` sessions above
the `query` floor, and leaves room for one federated build beside the `metadata` floor and a direct
query's last slot. So a database has room for `cap - 1` long-lived attaches at a cap below 3, none
at a cap of 3 or 4 (at 4 the room is a federated build's), and `floor(cap / 2) - 1` from a cap of
5: 1 at 5, 2 at 6 or 7, 3 at 8. An attach past that room is refused at load, at once, never waited
for, with `sessions-cap-too-small`, naming the connection, its cap and the cap that would hold every
long-lived attach the database's connections declare: `max(5, 2n + 2)` for `n` attaches. A
federated build's attach at a cap below 4 is refused at once the same way, naming the cap of 4 it
needs.

**Where the refusal shows.** A package's `sessions-cap-too-small` warning comes from the broker's
actual refusals, keyed by environment: a package sees its own environment's refused connection,
never another environment's of the same name, including one refused because another environment's
attaches hold the room. A refusal stands in `/status` (`databases[].findings`, each with its
`environment` and `connection`) and on the environment's packages until the cap has room for it.
The load-time check is kept beside it: at load, the log names each long-lived attach a database's
configured connections declare past its room, before any is attempted.

**Three lanes, for now.** Builds keep running in serving workers for the next releases, so a
serving worker has all three lanes. The `build` lane's ceiling is also the per-database cap on
concurrent builds, which was missing. When builds move to per-build runners (the
[build runner design](build-runner.md)), serving workers drop to two lanes, `query` and `metadata`.
A runner has its own broker, with a small cap per database: `sessions.runnerPerDatabase` (name
pending: Kyle), 3 by
default. That setting is decided, not built: no build runner exists yet.

**Concurrent statements.** Separate from sessions, a cap on statements in flight per database
(`sessions.statementsPerDatabase`). A Postgres session runs one statement at a time, so for
Postgres this cap binds only when it is set below the session cap; it defaults to the session cap.
A build's statements under its attach reservation are exempt: the reservation already bounds them,
and holding them to this cap could leave a build waiting behind its own attach. Every other
statement Publisher sends is held to it, an in-warehouse build's (one with no attach) included.
The statements a long-lived DuckDB attach runs on its own session do not pass through the broker's
statement admission either, so with `sessions.statementsPerDatabase` at 1 a direct query and an
attach's statement can still run together.
For HTTP drivers (BigQuery, Trino), which have no sessions, it is decided to default to the
process-wide `query.maxConcurrent` (32), not 5; that comes with those drivers ([§11](#11-other-drivers)).
The `metadata` lane is held tighter: at most 2 catalog statements in flight per database, however
many loads are running. That is what limits many loads reading the catalog at once, and it is the
answer to `out of shared memory` (`53200`), which the breaker does not handle.
A connection test is not a catalog read: someone is waiting on its answer and it takes none of the
locks or shared memory that limit protects, so it runs in the `query` lane and never queues behind
catalog reads. It has no idle session of its own to reuse, so it always logs in. Any waiter that
needs a fresh login and finds the login token bucket empty keeps the head of its lane (strictly
first in, first out), so a burst of N tests holds that database's `query` lane about (N - 5) / 5 s
at the default login rate, bounded by `sessions.waitMs`. A test's waits and refusals count in the
`query` lane's metrics, and the exhaustion log's `path: "test"` tells them apart.

**The queue.** A caller that cannot be admitted waits in a bounded queue, per database and lane,
with a deadline (`sessions.waitMs`, 10 s). When the queue is full (`sessions.queueMax`, 100), or the
deadline passes, the request fails with `503 CONNECTION_POOL_EXHAUSTED` and a `Retry-After`. A
package load's schema read that waits out `sessions.waitMs` answers the same
`503 CONNECTION_POOL_EXHAUSTED`. `503 DATABASE_BUSY` is only for the database's own refusals.

**A slow login is a connection error.** A statement whose own login to the database is still
running at its deadline is not short of a session: it fails with `502 CONNECTION_FAILED`,
`Connection '<name>' did not finish logging in to its database within 10 s (sessions.waitMs)`, as an
unreachable database does (a package load stops with `503 DATABASE_BUSY`, and a build's failure is
retryable). The login carries on, and its session joins the pool if it succeeds.

**The refusal's shape.** The message always starts `Connection '<name>' has no free database
session`; that prefix is pinned by a spec, since a host's control plane matches on it. The body
carries `pool`: `{connection, lane, cap, inUse, waiting, waitedMs, cause}`. `pool.cause` (at
`body.pool.cause`) is a stable enum:

| `cause` | Why the caller got no session |
| --- | --- |
| `lane` | its lane is at its ceiling, or the other lanes' floors leave it nothing |
| `cap` | the database's cap is full |
| `total` | `sessions.total` is full |
| `statements` | the database's statement cap is full |
| `breaker` | the breaker is cooling down, and only a new login could serve it |
| `login_rate` | the login token bucket is empty |
| `queue_full` | the queue was full when it arrived |

A connection test the broker refuses this way answers `200` with `status: "failed"`, the same
message, and `reason: "CONNECTION_POOL_EXHAUSTED"`, so a client can tell that the broker could not
provide a session (not necessarily that the database was full) from refused credentials. A failed test without a `reason` is not thereby a credentials failure.

**The log record.** Each refusal also logs `Database sessions exhausted` with the pool's fields
and three the body never carries: `path`, what the refused caller was sending; `ahead`, the
waiters ahead of it in its lane, counted by path (the queue is first in, first out, so a chain of
short reads shows up here rather than as one long hold); and `holders`, the 10 longest-held slots
as `{lane, path, connection, heldMs}`, with `holdersOmitted` counting the rest. A reservation is one
holder, with its `path` (`attach`) and `sessions`. `heldMs` includes the login.

A build or extract the broker refused records the same on its `SourceFailure`: `code:
"connection_pool_exhausted"`, `retryAfterSeconds` and `pool`, with `retryable: true`. The v1 API's
`SourceFailure.reason` is `CONNECTION_POOL_EXHAUSTED`.

**The breaker.** A login refused with `53300` (too many connections, which covers a role's
connection limit too) or by a pooler opens a breaker for that database. It does not open on
`53200` (`out of shared memory`); the metadata limit above addresses that. When it opens, the
effective cap drops to the sessions open now, less one, at least one, and no other login is tried
for a 5 s cool-down. During it, a caller that can take an idle or freed session of its own group
gets one; a caller whose group holds no session it could take fails at once with `cause: "breaker"`
and a `Retry-After` of the cool-down left. The end of the cool-down always wakes the callers it
held, even when a login meanwhile closed the breaker. The cap climbs back by one after each
cool-down and with each login that succeeds. The breaker counts statement sessions only, beside
what attaches reserve. It is on by default; `sessions.breaker` turns it off.

## 6. Per-session protection and timeouts

**Built (#2461)**, except the result caps. Each session gets limits by lane, set when it
is lent and reset when it comes back (§3):

- `statement_timeout`, per lane (below);
- on the `metadata` lane, `lock_timeout` 5 s, so a catalog read never waits behind a long DDL lock,
  and `default_transaction_read_only`, so a catalog read cannot write;
- on every lane, `idle_in_transaction_session_timeout` 60 s, so a session a client abandoned
  mid-transaction is ended by the database;
- on every lane, `application_name` naming the lane and path (`malloy-publisher/metadata/collation`,
  say), so `pg_stat_activity` shows what each session is for.

**Statement timeouts by lane.** A connection's own `statementTimeoutMilliseconds` still applies on
every lane: when it is lower than the lane's, it wins. Every one of these, setting or connection
field, is capped at Postgres's limit, 2147483647 ms.

- **`query`:** `sessions.queryStatementTimeoutMs`. By default it is `query.timeoutMs` less 30 s, so
  the database cancels first and the caller gets its classified error: 270 s at 300 s. Under 60 s
  it is half. It is at least 1 s and no more than the timeout itself; 0 stays 0 (no timeout). A
  statement the database cancels for its timeout (`57014`) answers `504`, as a query timeout does,
  and its session is destroyed. Only Postgres's own `57014` does, read from the error's code, raw
  SQL statements included: an error that only quotes the phrase (an undefined column named for it)
  keeps its own answer.
- **A request's own timeout.** A query request may carry `timeoutMs` (the REST query body and MCP
  `execute_query`). Its statement timeout follows the same rule. It is capped by
  `query.maxTimeoutMs`, which defaults to `query.timeoutMs`; 0 means no cap. A request over the cap
  is a `400` naming it (`InvalidParams` over MCP). The legacy `/projects` query route honours it
  too. The REST listener's socket timeout follows `query.maxTimeoutMs`: it stays open for the
  longest timeout a request may ask for plus 30 s, never under ten minutes, and has none when
  `query.maxTimeoutMs` is 0, so a query's own `504` is answered before its socket closes.
- **`metadata`:** `sessions.metadataStatementTimeoutMs`, 30 s.
- **`build`:** `sessions.buildStatementTimeoutMs`, 60 min. A connection's `buildStatementTimeoutMs`
  replaces it for that connection, higher or lower. A build statement past it is cancelled on the
  database, its session destroyed, and the build fails as a timed-out build does.

**Sessions lent no lane settings.** A session behind a transaction-mode pooler, and a connection
test's, is lent none of the settings above. A pooler's catalog reads run in a read-only transaction of
their own (`BEGIN READ ONLY`), with the `metadata` lane's statement and lock timeouts set by
`SET LOCAL`, which a pooler keeps on one backend for the length of the transaction; the caller
rolls it back. The statement timeout set there is the lower of the `metadata` lane's and the
connection's own `statementTimeoutMilliseconds`, so a connection's lower timeout still bounds its
catalog reads, behind a pooler too. A pooler's sessions run none of the connection's own setup either (§9); a connection
test's does. A connection test runs in the `query` lane, and a Postgres or SQL Server test is bounded
by `sessions.metadataStatementTimeoutMs`: one that has not answered by then fails, and its statement
is cancelled on the database. Other drivers' tests have no Publisher deadline.

**Real cancel.** When a deadline fires or the caller aborts (a query's timeout, a client
disconnect, a load's deadline, §12, a materialization run's cancel or its package's retirement), the broker sends the database a cancel request for that
statement (over TLS when the session uses TLS) and destroys the session. The `Promise.race`
timeouts that only stopped waiting (`upstream_schema_read.ts`, `database_column_read.ts`,
`target_container_read.ts`, `db_utils.ts`) became statement deadlines.

**A container read that takes no cancel holds its slot, bounded.** A read in
`readTargetContainers` that cannot be cancelled (a BigQuery dataset's `getMetadata`) and is answered
unread at its timeout keeps its concurrency slot while it runs on. It holds the slot only while
reads are still to start, and for at most twice the read's timeout from its start; one still
unsettled then is let go with a warning naming the connection and the time elapsed. So the bound is
on how long a slot is held, not on the reads underneath: once held slots are let go, more than
`CONTAINER_READ_CONCURRENCY` uncancellable reads can be running at once. The batch answers once every reading is
known, without waiting for a late read to settle.

**Result caps. Decided, not built.** A row cap and a byte cap per result, reusing the existing
`query.maxRows` and `query.maxResponseBytes`; there are no new keys. A statement over either is
cancelled and fails, rather than filling the server's memory.

**The timeouts in a hosted deployment. Decided.** Each layer's timeout sits inside the one above
it, so the innermost fails first, with an error that says what happened, rather than an outer layer
cutting the connection. One host runs:

| Layer | Timeout |
| --- | --- |
| The database's `statement_timeout` (the `query` lane) | 270 s |
| `query.timeoutMs` | 300 s |
| The host's router | 320 s |
| The ingress | 340 s |

Long data-management queries pass a request `timeoutMs`, up to `query.maxTimeoutMs`, 1200 s there,
on a route whose router and ingress deadlines the host sets above that request's timeout (a
1200 s request's statement timeout is 1170 s); on the 320 s/340 s route above, a request longer
than about 300 s loses its connection first. Which route carries them is the host's to set.
Builds run under the 60 min `sessions.buildStatementTimeoutMs`, inside a 2 h deadline the host puts
on a whole build run.

## 7. Fewer statements

The cheapest session is the one never opened. Three changes cut statements:

- **Batch catalog reads.** One read per schema, not per table: a file's first schema read today
  holds a load worker for every table on a busy database (issue #2162).
- **Compile served versions from stored contracts.** The [inputs design](inputs.md#8-how-publisher-builds-it)
  compiles a published version against its stored contracts, with no live schema fetch per load.
  It is the biggest structural reduction: a cold load of a version reads the catalog once, to
  check its contracts, not once per file.
- **A shared catalog cache.** A short-lived cache of catalog and capability reads, shared across
  environments, so two environments over one database read it once. Its design must name the
  cached reads and state the key: the database alone is not enough, since what a catalog read
  returns depends on the role. The key includes the session group of §3 (role, credentials and
  setup-SQL digest), unless the design shows a read is independent of the role.

## 8. Retries that do not amplify

**Built (#2461)**, except the retry budget:

- Backoff is exponential with full jitter (#2081, on main).
- A caller retries by waiting in the queue for a session, not by logging in again. A refused read's
  retry waits in the broker's queue, and fails at once during a breaker cool-down.
- A statement that is not idempotent is never retried automatically. Reads are; builds retry only
  where the build itself is idempotent.
- The broker's `503 CONNECTION_POOL_EXHAUSTED` answers with `Retry-After`, so well-behaved clients
  back off rather than re-send at once. Not every `503` does: `QUERY_RESOURCES_EXHAUSTED` carries
  none, by design, since a query that alone needs more memory than it may use fails every time.

**Deferred: a retry budget per database**, under which retries may add at most a fixed share of its
recent statements, and past which a failure is returned, not retried. The queue, the login rate and
the breaker already keep a retry from logging in again; the budget waits until a measurement shows
it is needed.

## 9. External poolers and sizing

**Built (#2461)**, except the DuckLake refusal. A connection may sit behind a pooler
(PgBouncer in transaction mode, a cloud proxy). Detection is not reliable: PgBouncer passes
`DISCARD ALL` through and does not identify itself. So the connection declares it, in one
connection field, `pooler: "none" | "transaction"` (default `"none"`). `"transaction"` both declares
the pooler and turns off session reuse; there is no separate reuse flag. In pooler mode, session
reuse and per-session settings are off, and so is every feature that relies on session state: held
sessions, `SET` in setup that must outlive a statement, and session advisory locks. A pooler
connection runs none of its per-session setup, its `setupSQL` and its `statementTimeoutMilliseconds`
included: a session setting would land on whichever backend the pooler hands the statement, then on
no one. The log warns once for the connection. Its catalog reads run read-only, with `SET LOCAL`
timeouts (§6), and there the connection's `statementTimeoutMilliseconds` still applies when it is
lower than the `metadata` lane's. Such a
connection skips the login token bucket (§4). **Decided, not built:** a DuckLake catalog behind a
transaction-mode pooler is refused with a clear error, since its lock cannot hold.

**Sizing.** Sizing is the host's job; Publisher takes no replica count and makes no
`max_connections` check. For one database, every serving replica's cap, every build runner's cap,
the Publisher sessions the broker does not count, and headroom for other clients must stay under
the database's `max_connections` (and under the role's `CONNECTION LIMIT`):

```
(serving cap + uncounted) x replicas + runner cap x concurrent runners + headroom <= max_connections
```

`uncounted` is per replica: up to 2 for each DuckLake catalog kept in this database (DuckDB's own
pool when that cap cannot be set, which the log names), 1 for each admin DuckLake table lock held
and 1 for each admin catalog read running at once (§3), and 1 for each long-lived attach a later
generation of a shared DuckDB instance keeps after its reservation was released (open item 1).

During a rollout old and new pods run together, so "replicas" is the peak, not the steady state.
The host sizes each pod's cap for that peak. The host also budgets `runner cap x concurrent runners`
per connection, and admits runners per connection; that admission is open in the
[build runner design](build-runner.md). For a large fleet, put a pooler in front of the database
and let it hold the connections. #2461 adds this guidance to [connections.md](connections.md).

## 10. Observability

**Built (#2461).** Metrics, labelled by connection (the first connection to reach the
database, never the host) and lane:

- `publisher_db_sessions_open`, `publisher_db_sessions_in_use`, `publisher_db_sessions_waiting`;
- `publisher_db_session_wait_seconds`;
- `publisher_db_session_logins_total{outcome}`, which counts logins and refused logins;
- `publisher_db_sessions_exhausted_total{cause}`, by the `pool.cause` values in §5;
- `publisher_db_sessions_closed_total{reason}`;
- `publisher_db_sessions_cap_effective`, which shows the breaker lowering the cap.

`GET /api/v0/status` gains a `databases` block, one entry per physical database. Every configured
database is listed from when its environment loads, before its first statement, so a `sessionLimit`
is in force, and visible, from the start. Each entry's `connections` lists every connection that
reaches it as `{environment, connection}`: two environments' `warehouse` connections to different
databases are two entries, each naming its environment, and two connections to one database are one
entry listing both. Each entry carries sessions open, in use and waiting, the cap, `capEffective`,
the breaker's state, and any `sessions-cap-too-small` findings, each with its environment.
`capEffective` is the cap in force now: `min(sessions.perDatabase, sessions.total, the lowest
sessionLimit)`, lowered further by the breaker while it holds the cap down. No credentials appear. The metrics carry no
environment label; their `connection` label stays the first connection that reached the database.
Statements in flight are not a separate metric. Alert guidance:
logins per second well above the steady rate; a breaker open; exhaustions above zero for a
sustained window; waits approaching `sessions.waitMs`.

## 11. Other drivers

The broker's caps and lanes apply to every driver; what it can do with a session differs.

| Driver | Under this design | State |
| --- | --- | --- |
| Postgres | everything above | Built (#2461) |
| SQL Server | below | Built (#2468), in review |
| Snowflake | the pool's `max` comes from the cap; `min` 0, so an idle server holds no session | Decided |
| MySQL, Databricks | the single session is wrapped with lanes and a reset between uses | Decided; later |
| BigQuery, Trino | no sessions: a concurrency cap per database (project, catalog) only | Decided |

### SQL Server

**Built (#2468), in review.** A SQL Server connection takes its sessions from the broker, as
Postgres does. Malloy's `SQLServerConnection` keeps an `mssql` `ConnectionPool` of its own (`min` 0,
`max` 4 per connection). That pool is never built. Publisher's connection gives the connector a pool
whose `acquire` and `release` lend broker sessions, so each mssql `Request` runs on a session the
broker admitted. A session is one tedious connection. An unnamed lookup whose default is a SQL
Server connection gets the brokered connection too.

- **The database key** is the server, the port (or the instance name, when one is set; the port is
  then not used) and the database, the database name folded to lower case. A named instance and
  the port it listens on are two keys. Every connection and environment that names it shares its
  cap, `sessions.perDatabase` or the lowest `sessionLimit`. The driver's pool held up to 4 sessions
  per connection; now all the connections to one database share 5.
- **Lanes, the queue and `503 CONNECTION_POOL_EXHAUSTED`, the login token bucket and the breaker**
  work as above.
- **The reset** is tedious's `Connection.reset()`: the next batch carries the TDS RESETCONNECTION
  flag, so the server runs `sp_reset_connection` before it, then tedious's login `SET` options. On
  SQL Server 2022 it rolls back an open transaction, drops the session's temporary tables, and
  resets its `SET` options (`LOCK_TIMEOUT`, `XACT_ABORT`, `DATEFIRST`), its isolation level,
  `CONTEXT_INFO` and `SESSION_CONTEXT`, all without a new login. mssql's own pool never resets a
  connection before handing it on.
- **The connection's `setupSQL`.** Malloy's connector still sends its `SET` options and the
  connection's `setupSQL` ahead of every batch, which is after the lane's settings were applied at
  lend. So when a connection has a `setupSQL`, the lane's settings are sent again after it, and a
  `setupSQL` that sets `LOCK_TIMEOUT` (say) cannot replace the lane's. Postgres likewise applies
  its lane settings after the connection's setup.
- **The statement timeout** is the client's, since SQL Server has none on the server, and
  tedious's own `requestTimeout` stops at the first packet of the answer. A lent session's timeout
  is its lane's: `sessions.queryStatementTimeoutMs` for queries (or a query request's own),
  `sessions.metadataStatementTimeoutMs` for catalog reads, or the connector's own (10 min) when
  that is lower. Publisher keeps it on the wall clock for the whole statement, checked on a timer
  and as each row arrives, while rows stream or the reader is paused. At the deadline the statement
  fails `ETIMEOUT`, an attention stops it on the server, and the session is destroyed.
- **Cancel** is the same attention (`Connection.cancel()`). The broker waits up to 6 s for the
  server's acknowledgement; past tedious's own 5 s cancel timeout the connection ends. The session
  is closed after any cancel: the broker's, Malloy's own (an abort, or a stream it stops reading at
  its row limit), or a timeout. An attention inside an explicit transaction leaves the transaction
  open, which is why the session is not kept.
- **Lock timeout** is `SET LOCK_TIMEOUT 5000` on the `metadata` lane. SQL Server has no
  session-level read-only setting. `ApplicationIntent=ReadOnly` is not used: it is a login property
  that routes to an availability group's readable secondary, a different server with its own
  limits and replica lag.
- **The application name** is a login property (`program_name`), so every session logs in as
  `malloy-publisher`, or as the connection's own `applicationName` when it sets one. The lane and
  path go in `CONTEXT_INFO` (`malloy-publisher/metadata/schema`) as a session is lent, and
  `sys.dm_exec_sessions` and `sys.dm_exec_requests` show it.
- **A login** gives up after 15 s (tedious's `connectTimeout`, its default, now set explicitly), and
  tedious's socket keep-alive stays on. tedious keeps its own default login retries (three, half a
  second apart). A login that still fails with Azure SQL's 40197, 40501 or 40613 (a failover, a busy
  service, a paused or unavailable database) answers as unreachable, never as rejected credentials.
  The broker's login, reset and lend deadlines (§3) apply, and a session that misses one is
  destroyed.
- **The breaker** opens on a login refused for lack of room:
  - 17809, the `user connections` limit;
  - Azure SQL's 10928 and 10929 (resource limits);
  - 10936 (an elastic pool's request limit).

  These are read from the error number the server sends during the login, or from its message.
  SQL Server 2022 answers 17809 by closing the socket, so the client sees only `Connection lost`.
  A hang-up during a login therefore counts as a refusal too, but only once the connection has
  logged in before, so a failover's hang-up opens it too. Not 40501, 40613 or 18456.
- **`pooler`** means nothing for SQL Server: `"transaction"` is ignored, with a warning.
- **A failed reset** (a session left inside `EXECUTE AS` or an application role, error 596) closes
  the session, and the next caller logs in afresh.
- **A closed connection** is refused, not joined again; a drain rejoins on its next statement.
- **`/status` `databases`** and the `publisher_db_session*` metrics report SQL Server databases.

## 12. The package-load deadline

**In review (#2473).** The broker bounds each statement; `packageLoad.timeoutMs` bounds a whole
package load, until the package is committed. It defaults to twice `packageLoad.jobTimeoutMs`.
That is not the old bound moved: the old kill timer started when a worker took the job, while a
request load's deadline counts its fetch and its waits too, so a request that waited 239 s for a
worker and then compiled for 2 s used to load and now answers 504; #2473's upgrade notes say so.

When the deadline counts from:

- a request load (a publish, a dry run, a reload, an MCP reload): the request's arrival, so its
  fetch, lock wait and queue wait count;
- the shared first load of a published version, which every request and query needing that version
  shares: its own start, so restoring its files and its waits count. A request that runs out of
  time waiting on it answers 504 and stops waiting, while the shared load keeps its own deadline;
- a load nobody waits on (a boot load, a watch recompile, a background retry): when a worker takes
  its job, so a deep boot queue behind one worker still loads every package.

Each load runs under one abort signal. At the deadline, or when the client of a publish or reload
disconnects, a git clone is killed and an S3 request aborted, the lock wait ends, a queued job
leaves the queue and a running worker is terminated, and a cancel is sent to the database, through
the broker (§6), for each Postgres statement the load started, the worker's schema reads included.
Only Postgres statements are cancelled: a statement on another database (DuckDB, BigQuery,
Snowflake and the rest) runs to its end, and the answer is prompt only because the worker is
terminated and a main-thread phase stops at its next phase check. Not stopped either, only no
longer waited on or still waited on: a GCS download, a `.zip` archive's extraction and a local
directory's copy.

The load answers `504 PACKAGE_LOAD_TIMEOUT`, with no `Retry-After`, as does one whose compile ran
past twice `packageLoad.jobTimeoutMs` (it answered `503 ADMISSION_REFUSED` before). A boot or watch
load's `/status` `loadErrors` entry carries the code `package-load-timeout`. Nothing is committed,
save a same-version publish's new `manifestLocation`, which the message names, and a cancelled
reload keeps serving the model it had.

## 13. The session budget spec

**Built (#2461).** The `postgres_session_budget` spec pinned the logins main measured,
ceilings that only went down. Its numbers are now invariants against the cap, still counted from
Postgres's own log:

- never more sessions open at once than the cap;
- logins per step at most the cap plus a small reconnect allowance (3);
- refused logins 0.

New steps:

- two environments over one database share one cap;
- a connection edit stays under the cap while the old pool drains;
- queries proceed while metadata reads saturate their lane (three loads reading the catalog at a
  cap of 3);
- exhaustion answers `CONNECTION_POOL_EXHAUSTED` with its `pool` detail.

Measured locally on #2461: a cold load logs in once (30 before), three loads at once once (35), ten
queries once (10). A federated-build step is still to add.

## 14. Phases

Few, large PRs, in order:

1. **The broker core, for Postgres. Built (#2461), merged:** one pool per database with reuse
   and reset, the per-database key (SSH tunnels included), `sessionLimit`, and the connection field
   `pooler: "transaction"`, which is reuse's escape hatch (§3, §9); the reservations for every
   DuckDB `TYPE postgres` attach and the cap on DuckLake's (§3); the login token bucket (§4);
   admission, lanes, the statement cap, the queue and the breaker (§5); per-session protection with
   real cancel, and the new timeouts (§6); retries without the budget (§8) and metrics (§10). The
   session budget spec moves to invariants (§13). Not in it: the DuckLake advisory-lock
   reservation, result caps, and the DuckLake refusal behind a pooler.
2. **Fleet:** the sizing guidance (§9). #2461 puts it in [connections.md](connections.md);
   [deployment.md](deployment.md) is still to follow.
3. **Other drivers** (§11). SQL Server is built (#2468), in review. MySQL and Databricks come later,
   as do Snowflake, BigQuery and Trino.

Beside these, the package-load deadline (§12) is in review in #2473, and the DuckDB
open-transaction guard (§3) merged in #2472.

The release that ships PR 1 carries a release note: `postgres.poolMax` becomes a deprecated alias
of `sessions.perDatabase`, which is per database and, today, covers Postgres only (SQL Server joins
in #2468). Three connections to one
database at 5 each used to open up to 15 sessions; now they share 5. A caller waits for a session
up to `sessions.waitMs` (10 s), down from 30 s, before its `503`. The release that ships #2468 says
the same for SQL Server, whose connections held up to 4 sessions each. The release that ships #2473
says a load that runs out of time now answers `504 PACKAGE_LOAD_TIMEOUT` where it used to answer
`503 ADMISSION_REFUSED` with `Retry-After`.

Inputs PR 1 (#2452) has merged. The fewer-statements changes (§7) land with their own designs.

## 15. Decided, and open

Each item is **built** (merged in #2461, or in review in the PR named) or **decided** (not built
yet).

Decided:

1. **Built (#2461).** One process-wide pool per database, with a cap per database and per server.
   Sessions are reused (`ROLLBACK`, `DISCARD ALL`, setup again; destroyed on a connection error, a
   cancel, a `57014`, or a failed reset), with one session per statement on a connection with
   `pooler: "transaction"`. `min` 0, an idle timeout of 10 s, a life of 30 min. Every DuckDB
   `TYPE postgres` attach, connection tests and edits count against the cap; an unnamed default
   Postgres connection goes through the broker. A connection test logs in fresh, in a session group
   of its own, under the cap, and its session is closed after the test. A session on which a
   statement set a custom (dotted) setting is closed, not pooled, as is one whose statement's SQL
   cannot be read (failing closed).
2. **Built (#2461).** A token bucket on logins per database: 5 a second, burst 5. A failed login
   spends a token. A transaction-mode pooler skips it.
3. **Built (#2461).** Admission by lane (`query`, `metadata`, `build`, each with a floor and
   ceiling), a separate cap on concurrent statements, a bounded queue with a deadline, then
   `503 CONNECTION_POOL_EXHAUSTED` with `Retry-After` and `pool`, and a breaker that lowers the cap
   on a refused login. Each lane serves its waiters strictly first in, first out.
4. **Built (#2461)**, except result caps (decided). Per-session `statement_timeout` by lane,
   `lock_timeout`, `idle_in_transaction_session_timeout`, read-only metadata, real server-side
   cancel, `application_name` per lane and path, and row and byte caps.
5. **Decided, as direction.** Fewer statements: batched catalog reads, contract-compiled versions,
   a shared catalog cache. Each lands with its own design, not in this one's phases.
6. **Built (#2461)**, except the budget (deferred). Retries with jittered exponential backoff,
   waiting rather than logging in again, and no automatic retry of a statement that is not
   idempotent. **The retry budget per database is deferred** (§8).
7. **Built (#2461)**, except the DuckLake refusal (decided). Pooler mode, declared by the
   connection field `pooler: "none" | "transaction"`, turns off reuse and session-state features,
   and runs none of the connection's per-session setup, with a warning; its catalog reads run in a
   read-only transaction with `SET LOCAL` timeouts. The sizing rule in §9.
8. **Built (#2461).** Metrics per database and lane, with no environment label, and a `databases`
   block in status: every configured database from when its environment loads, before first use;
   its `connections` as `{environment, connection}`; and `capEffective`,
   `min(sessions.perDatabase, sessions.total, sessionLimit)`, lowered further by the breaker.
9. **Built for SQL Server (#2468); decided for the rest.** The other drivers as §11 says. MySQL and
   Databricks come later.
10. **Built (#2461).** The session budget spec as invariants against the cap.
11. **Built (#2461).** A per-connection `sessionLimit`, optional, can only lower
    `sessions.perDatabase` for that connection's database, never raise it; when connections share a
    database the lowest wins. Additive
    to the API. A connection test does not apply it.
12. **Built (#2461).** Settings: `sessions.perDatabase` (5), `sessions.total` (64),
    `sessions.waitMs` (10000) and `sessions.queueMax` (100). `postgres.poolMax` becomes a
    deprecated alias of `sessions.perDatabase`.
13. **Decided.** No replica hint and no `max_connections` check. The sizing formula is documented
    (§9); sizing is the host's job.
14. **Built (#2461).** The DuckDB attach reservations: a long-lived attach reserves 1 from the
    `query` lane, from the sessions above the `query` floor only; a build or extract attach
    reserves 1 from the `build` lane, its DuckDB pool capped at `max_connections = 1` with
    `acquire_mode = 'wait'`, and the build's own statements run under the reservation, so as many
    builds run at once per database as the `build` ceiling allows (1 at a cap of 4 or 5, 2 at 6 or
    7, 3 from a cap of 8). A federated build needs a cap of at least 4; below it, its attach is
    refused at once with `sessions-cap-too-small`. An attach whose connection lists several hosts
    reserves on every host's database. A DuckLake catalog in Postgres, its format preflight
    included, is capped at 2 and not reserved; a cap that cannot be set is logged and DuckDB's own
    pool is kept. The pool's connection cache stays on. **Decided, not built:** the DuckLake
    advisory lock reserves from `metadata`.
15. **Built (#2461)**, except `sessions.runnerPerDatabase` (decided). Three lanes now. Builds keep
    running in serving workers for the next releases, and the `build` lane is the per-database cap
    on concurrent builds. When builds move to per-build runners, serving workers drop to two lanes;
    a runner has its own broker with a cap of 3 per database by default. The host budgets runners
    per connection, and the sizing formula counts them.
16. **Built (#2461).** The breaker is on by default, with `sessions.breaker` to turn it off. Its
    cool-down is 5 s. A caller whose group holds no session it could take fails at once with
    `Retry-After` the cool-down left. The end of the cool-down always wakes the callers it held.
17. **Built (#2461) for Postgres; decided for HTTP drivers.** The concurrent-statement cap
    (`sessions.statementsPerDatabase`) defaults to the session cap, and for HTTP drivers (BigQuery,
    Trino) to `query.maxConcurrent` (32). A build's statements under its attach reservation are
    exempt from it; an in-warehouse build's are not. The `metadata` lane runs at most 2 catalog
    statements at once per database.
18. **Built (#2461).** The login rate: 5 new sessions a second per database, burst 5
    (`sessions.loginsPerSecond`, `sessions.loginBurst`).
19. **Decided.** No staggered or jittered package loads. If a fleet ever needs its loads spread
    out, the host's control plane does it.
20. **Built (#2461).** The lane rule. At a cap of 3 or more, the `query` floor is half the cap
    rounded up, the `metadata` floor 1 and the `build` floor 0, and the `build` ceiling is
    `min(3, max(1, cap - the other lanes' floors))`, the extra slot coming out of `query`'s room,
    never `metadata`'s floor. At a cap of 1 or 2 there are no floors, a free session goes by
    priority (`query`, `metadata`, then `build`), and the `build` ceiling is 1. The `build` ceiling
    reaches 3 at a cap of 8. Where the floors and the long-lived attaches leave a build no room, a
    running build borrows the top slot of the `query` floor, at any cap, with no pre-emption: the
    one case where a floor is not fully held. Direct queries keep at least one slot of their floor
    whenever it is more than one, and a build's own statement never takes the `metadata` floor's
    slot. The worked examples are in §5.
21. **Built (#2461)**, except `sessions.runnerPerDatabase` (name pending: Kyle). Names: `sessions.idleMs`,
    `sessions.maxLifetimeMs`, `sessions.loginsPerSecond`, `sessions.loginBurst`,
    `sessions.statementsPerDatabase`, `sessions.breaker`, `sessions.runnerPerDatabase`,
    `sessions.queryStatementTimeoutMs`, `sessions.metadataStatementTimeoutMs` (30 s) and
    `sessions.buildStatementTimeoutMs` (60 min); the connection fields `pooler` and
    `buildStatementTimeoutMs`; `query.maxTimeoutMs`; the query request field `timeoutMs`; result
    caps reuse `query.maxRows` and `query.maxResponseBytes`; `/status` gains a `databases` block.
22. **Built (#2461).** `sessions-cap-too-small`. A long-lived DuckDB attach has room only above the
    `query` floor, leaving room for one federated build: `cap - 1` attaches at a cap below 3, none
    at 3 or 4, `floor(cap / 2) - 1` from 5. An attach past that is refused at load, naming the
    connection, its cap, and the cap that would hold every attach, `max(5, 2n + 2)`. A federated
    build's attach below a cap of 4 is refused the same way. The packages' warnings, and `/status`,
    come from the broker's actual refusals, keyed by environment; the load-time check stays, in the
    log.
23. **Built (#2461).** Fixed timings, not settings: a 30 s driver connect, a 35 s bound on a whole
    login, and 10 s each for the reset, the setup and the lend; a session that misses one is
    destroyed.
24. **Built (#2461).** The `query` statement timeout is `query.timeoutMs` less 30 s (under 60 s,
    half; at least 1 s; no more than the timeout; 0 stays 0; never above 2147483647), and a
    statement it cancels (`57014`) answers `504`. A request's own `timeoutMs` follows the same rule,
    capped by `query.maxTimeoutMs` (default `query.timeoutMs`, 0 for no cap); over the cap is a
    `400` (`InvalidParams` over MCP). The REST socket timeout follows `query.maxTimeoutMs`.
25. **Built (#2461).** `sessions.buildStatementTimeoutMs` (60 min), which a connection's
    `buildStatementTimeoutMs` replaces, higher or lower. A connection's
    `statementTimeoutMilliseconds` still wins when lower. All are capped at 2147483647.
26. **Built (#2461).** `pool.cause`, at `body.pool.cause`, is a stable enum: `lane`, `cap`, `total`,
    `statements`, `breaker`, `login_rate`, `queue_full`. The message prefix `has no free database
    session` is pinned: a host's control plane matches on it.
27. **Built (#2461).** A refused build records `code: "connection_pool_exhausted"` with
    `retryAfterSeconds` and `pool` on its `SourceFailure`, `retryable: true`; the v1 reason is
    `CONNECTION_POOL_EXHAUSTED`.
28. **Built (#2461).** A package load's schema read that waits out `sessions.waitMs` answers
    `503 CONNECTION_POOL_EXHAUSTED`. `DATABASE_BUSY` is only for the database's own refusals.
29. **Built (#2468).** SQL Server through the broker, as §11 describes.
30. **In review (#2473).** `packageLoad.timeoutMs` bounds a whole load and cancels its statements
    through the broker (§12).
31. **Built (#2461).** A login still running at a statement's deadline fails as a connection error
    (`502 CONNECTION_FAILED`, "did not finish logging in"), not as pool exhaustion.
32. **Built (#2461).** The breaker fails fast: during its cool-down a caller only a new login could
    serve fails at once with `cause: "breaker"` and a `Retry-After` of the cool-down left.
33. **Decided.** The hosted timeout ladder: the `query` lane's statement timeout 270 s, inside
    `query.timeoutMs` 300 s, inside the host's router at 320 s, inside the ingress at 340 s (§6).

Open:

1. **A long-lived attach on a shared DuckDB instance.** Its reservation is released when the
   connection wrapper that attached it closes. A later generation that shares the instance and
   keeps the attach serves it uncounted until it is attached again. Counting it needs a release
   hook on the instance's final disposal.
2. **A build's wait.** A build statement still waits `sessions.waitMs` (10 s) for a session, like
   any other, and builds have no floor: under a steady query load at the `query` ceiling, a build
   fails `connection_pool_exhausted` (retryable). Whether builds should wait longer is not
   decided.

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
| `sessions.statementsPerDatabase` | the session cap; `query.maxConcurrent` (32) for BigQuery and Trino (decided, not built) | statements in flight per database |
| `sessions.breaker` | `true` | the refusal breaker; `false` turns it off |
| `sessions.runnerPerDatabase` (name pending: Kyle) | 3 | a build runner's per-database cap (decided, not built) |
| `sessions.queryStatementTimeoutMs` | `query.timeoutMs` less 30 s (§6) | the `query` lane's statement timeout |
| `sessions.metadataStatementTimeoutMs` | 30000 | the `metadata` lane's statement timeout |
| `sessions.buildStatementTimeoutMs` | 3600000 (60 min) | the `build` lane's statement timeout |
| `query.maxTimeoutMs` | `query.timeoutMs` | the most a query request's `timeoutMs` may ask for; 0 for no cap |
| `packageLoad.timeoutMs` | 2 × `packageLoad.jobTimeoutMs` | bounds a whole package load (§12; in review, #2473) |
| `postgres.poolMax` | (alias) | deprecated alias of `sessions.perDatabase` |
| `query.maxRows`, `query.maxResponseBytes` | as today | the result caps (§6); no new keys |

Connection fields, all optional and additive to the API:

| Field | Default | Meaning |
| --- | --- | --- |
| `sessionLimit` | none | lowers, never raises, `sessions.perDatabase` for this connection's database; the lowest among connections that share one wins; not applied by a connection test |
| `pooler` | `"none"` | `"transaction"` declares a transaction-mode pooler and turns off session reuse, session-state features and the connection's per-session setup (with a warning); ignored, with a warning, for SQL Server |
| `buildStatementTimeoutMs` | none | replaces `sessions.buildStatementTimeoutMs` for this connection, higher or lower |

Query request field: `timeoutMs`, on the REST query body and MCP `execute_query`, capped by
`query.maxTimeoutMs`.

Fixed, not settings: the `metadata` lane's limit of 2 catalog statements per database; the lane
floors and ceilings (§5); the DuckDB attach reservations (1 from `query` for a long-lived attach;
1 from `build` per build or extract attach; a DuckLake catalog capped at 2, not reserved); the
breaker's 5 s cool-down; a 30 s driver connect, a 35 s login, and 10 s for each reset, setup and
lend; on the `metadata` lane `lock_timeout` 5 s; `idle_in_transaction_session_timeout` 60 s.

`GET /api/v0/status` gains a `databases` block (§10).

Codes:

- `503 CONNECTION_POOL_EXHAUSTED`, with `Retry-After` and `pool` (§5), for a request or a load's
  schema read that the broker could not serve.
- `503 DATABASE_BUSY` for the database's own refusals, as today.
- `502 CONNECTION_FAILED` for a statement whose own login was still running at its deadline.
- `504` for a query the database cancelled for its statement timeout (`57014`).
- `504 PACKAGE_LOAD_TIMEOUT`, with no `Retry-After`, for a load past `packageLoad.timeoutMs`, or whose
  compile ran past twice `packageLoad.jobTimeoutMs` (§12; in review, #2473).
- `SourceFailure` `code: "connection_pool_exhausted"` (v1 `reason: CONNECTION_POOL_EXHAUSTED`) for a
  build the broker refused.

Load codes:

| Code | Severity | When |
| --- | --- | --- |
| `sessions-cap-too-small` | warn, and the attach is refused | a long-lived DuckDB Postgres attach has no room above its database's `query` floor, or a federated build's attach is below a cap of 4; names the connection, its cap and the cap it needs (`max(5, 2n + 2)` for `n` long-lived attaches, 4 for a federated build); from the broker's actual refusals, by environment, on that environment's packages and in `/status`; the load-time check names declared attaches past the room in the log |
| `package-load-timeout` | error | a boot or watch load ran past `packageLoad.timeoutMs`, or its compile past twice `packageLoad.jobTimeoutMs`; in `/status` `loadErrors` (in review, #2473) |
