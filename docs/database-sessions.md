# Database sessions: pools per connection, and pressure that backs off

> **Status: built, in 0.27.0.** This page says how Publisher opens, shares, limits and gives back the
> sessions it holds against a database, and how it behaves when that database is under pressure.
> Where Publisher runs behind a host that places, rolls out and scales servers, it says what
> Publisher does and what it leaves to the host. It replaces the per-database design of 0.25 and
> 0.26; [§14](#14-history-what-0270-changed) says what changed and why.
> [connections.md](connections.md#sizing-database-sessions) has the short form for operators.
>
> Sessions are what a database allows; memory is the server's own. DuckDB's memory is
> bounded across instances and released under pressure (`duckdb.memoryLimit`), and the memory
> governor reports a server stuck on native memory unready, then restarts it
> ([upgrading-to-0.25.md](upgrading-to-0.25.md#the-memory-governor)).

## 1. The rule

**A connection is the unit of performance isolation.** One connection's traffic never waits on
another connection's, within `sessions.total` (64 by default): that backstop caps every session the
server holds, and when it is reached with no idle session anywhere to close, a statement of any
connection waits, `pool.cause` `total` (§5). Inside one connection, no purpose waits on another:

- **Two pools per connection.** Each brokered connection has a `query` pool and a `build` pool,
  each with its own size and its own queue. User queries never wait on builds.
- **Catalog reads run on a catalog connection.** Each brokered connection has a second set of
  sessions, on the same login, that carries only its catalog reads, with its own pool, login rate
  and breaker. A catalog read never waits on a query or a build.
- **Catalog reads are not starved.** A catalog read waits only on other catalog reads of the same
  connection, and on its catalog connection's own breaker and login rate. A package load, a publish
  or a bind waits until its own deadline, never until the interactive wait.

**Publisher keeps no state per database.** Two connections to one database, in one environment or
two, hold separate pools. The host decides how many connections each database gets, and the pool
sizes give each connection's share; a database's total follows from connections × replicas × pool
sizes ([§9](#9-external-poolers-and-sizing)).

**One backstop per process.** `sessions.total` (default 64) caps every session this server holds,
across every connection, catalog connection and DuckDB attach.

Pressure is met by waiting in a bounded queue, never by logging in again. Sessions are reused,
logins are rate-limited, and a refused login lowers the pools rather than retrying.

| Term | Meaning |
| --- | --- |
| **Connection** | a Publisher connection, identified by its environment and its name |
| **Session** | one open server connection to the database (one Postgres backend, one SQL Server connection) |
| **Login** | opening a session: a TCP and TLS handshake, authentication, and the connection's setup SQL |
| **Statement** | one SQL statement in flight on a session |
| **Pool** | the sessions one class of work may hold on one connection: `query` or `build` |
| **Catalog connection** | a connection's second broker member, on the same login, that runs only catalog reads |
| **Broker** | the process-wide component that owns every pool, the queues, the login rates and the breakers |

The broker holds Postgres and SQL Server connections. Other drivers keep their own pools
([§11](#11-other-drivers)).

## 2. Connection identity across edits

A connection's pools belong to its identity, `(environment, name)`, not to the object that serves
it. A connection edit replaces the object; what happens to the pools depends on whether the edit
changes the connection's session group.

**The session group (`groupKey`)** is the digest of what makes one session unlike another: the
role and credentials, host, port, database, SSL, the setup SQL and the pooler. A session is lent
only within its group.

- **An edit that keeps the group** (a new description, a new pool size) keeps the pools. Idle
  sessions carry over, and sessions do not double.
- **An edit that changes the group** (a rotated password, a new host) opens a new generation with
  full pools at once. It never waits on the old generation's busy sessions: that would block
  catalog reads, answer new queries `503` behind old ones, and stall builds behind old builds.
- **The old generation drains.** It lends nothing new. Its statements in flight run to completion
  and are never cancelled by the edit, and each session closes as it comes back. Until the last one
  does, the identity may hold up to twice its sizes in each pool, old in flight plus new, and its
  catalog connection likewise. A second edit during a drain is held to the same bound: twice the
  sizes, never three times, so the newest generation may wait for the oldest one's statements, and
  answer `503`, until they finish. Leave a rotation's drain to end before the next. The overshoot ends when the old statements finish, so it is bounded by
  the longest statement timeout of the pools it held.
- **The catalog connection follows** its connection's generations.

**Idle sessions are never lent across connections.** Two connections with the same credentials to
the same database each keep their own idle sessions.

## 3. Per-connection pools

**The two pools.** Each brokered connection has:

| Pool | Default size | Setting | Connection field | Carries |
| --- | --- | --- | --- | --- |
| `query` | 4 | `sessions.queryPoolSize` | `queryPoolSize` | user queries and authoring compiles |
| `build` | 2 | `sessions.buildPoolSize` | `buildPoolSize` | materialization and extract builds, and their DuckDB attaches |

A connection's field replaces the setting for that connection. Each size is a whole number, at
least 1.

**Sizes are hard.** No statement, grant or reservation is ever lent past its pool's size. There
are no floors, ceilings or priorities between the pools, and no borrowing: a full `build` pool does
not take a `query` session, and the reverse.

**One queue per pool.** A caller that finds no session waits in its pool's queue, strictly first
in, first out. The queue holds `sessions.queueMax` callers (default 100); one more fails at once.
An interactive caller waits `sessions.waitMs` (default 10 s); a package load, a publish and a bind
wait until their own deadline ([§4](#4-the-catalog-connection)). A materialization or extract
build's statement waits as long as a build statement may run (`sessions.buildStatementTimeoutMs`,
60 min by default; with `0`, without limit), so builds past a connection's `build` pool queue and
are admitted as others finish, rather than failing. Stopping the run, or its passing
`materialization.runTimeoutSeconds`, ends the wait of every statement of the build still queued for a
session when it lands, an extract's origin read and its attach included, so the run gives up its
place under the scheduler's cap without waiting for a session. It cancels nothing already given a
session but the statements that carry the run's signal ([materialization.md](materialization.md)). A
statement that asks after the stop (the build's cleanup, such as dropping its staging table, or a read
between two of the build's own checks for a stop) waits as before. From the
swap of a table onto its served name the build finishes: a stop no longer ends a wait there. The
longer wait covers every statement of the build, its catalog reads too, except a read that keeps its
own shorter deadline. An interactive caller past its wait
fails with `503 CONNECTION_POOL_EXHAUSTED` ([§5](#5-admission-the-queue-and-refusal)); a load or a
publish that reaches its deadline answers `504 PACKAGE_LOAD_TIMEOUT` (§13), and a bind's read its own
timeout.

**A login token bucket per connection.** A connection's logins go through its own bucket: 5 new
sessions a second, with a burst of 5 (`sessions.loginsPerSecond`, `sessions.loginBurst`). A caller
that finds no idle session and no token waits in the queue. A login that fails still spends its
token, so a database refusing logins is not asked faster than the rate. A catalog connection has a
bucket of its own. A connection with `pooler: "transaction"` skips the bucket: its logins go to the
pooler, which holds the database's sessions. Its pools and the breaker still apply.

**A refusal breaker per connection.** A login the database refuses for lack of room opens that
connection's breaker:

- Postgres `53300` (too many connections, which covers a role's `CONNECTION LIMIT`), or a pooler's
  refusal;
- SQL Server 17809 (the `user connections` limit), and Azure SQL's 10928, 10929 and 10936.

When it opens, the connection's cap drops to the statement sessions it has open now, less one, and
at least one. Its two pools are lowered **in proportion**, so the sum in force never exceeds that
cap: `build` keeps `floor(cap × build / (query + build))`, and at least 1 when the cap is at least 2;
`query` takes the rest. At a cap of 1 only `query` has a session. No login is tried for a 5 s
cool-down. During it, a caller that can take an idle or freed session of its connection gets one; a
caller only a new login could serve fails at once with `cause: "breaker"` and a `Retry-After` of the
cool-down left. The cap climbs back by one with each login that succeeds and after each cool-down.
The end of the cool-down always wakes the callers it held.

The breaker is per connection. Another connection to the same database is not lowered; it trips its
own breaker if it meets the refusal too. It does not open on `53200` (`out of shared memory`): the
catalog connection's pool size is the guard for that ([§9](#9-external-poolers-and-sizing)). It is on
by default; `sessions.breaker: false` turns it off, and a refused login then still holds the next
one back for 1 s.

**The process total.** `sessions.total` is the backstop above every pool. A login that would cross it
closes another connection's idle session first, or waits. It is the only limit shared across
connections.

**Sessions are reused.** A session goes back to its connection after each use, not closed. On return
the broker runs, in order, each as its own round trip, since `DISCARD ALL` cannot run inside a
transaction block:

1. `ROLLBACK`, which ends any transaction a statement left open;
2. `DISCARD ALL`, which resets `SET` and `SET ROLE`, drops temporary tables and prepared statements,
   and releases advisory locks;
3. the connection's setup SQL again.

A connection's sessions are one group, lent to either pool; the pool sizes count statements, not
particular sessions. A session is destroyed instead only on a connection error, a cancel (a
statement that ended with `57014`, whoever cancelled it), a failed reset step, or a custom setting
(below). An ordinary statement error (a bad column, a type error) does not destroy it; the reset
cleans up after it. A waiter claims a session that is being reset rather than logging in again.

**A session that set a custom setting is closed, not pooled.** A statement that sets a custom
(dotted) setting, by `set_config(...)` or `SET app.tenant = ...`, leaves its name behind past
`DISCARD ALL`, so the next caller would read `''` where a fresh session reads null. The broker sees
such a setting in the statement's text, through quotes and comments, and closes the session when it
comes back. It fails closed: a statement whose SQL it cannot read marks its session to be closed
too. A setting set inside a function the statement calls is not seen.

**Fixed timings, not settings.** The driver's connect times out after 30 s (connect to ready, with
keep-alive on). A whole login, setup included, is abandoned after 35 s. A caller whose wait
(`sessions.waitMs`, or its own deadline) ends first is answered at that wait; one still waiting at
35 s is answered then. Either way it is told the connection did not finish logging in
(`CONNECTION_FAILED`, retried as transient). The reset, the setup and the per-session settings
applied at lend each have 10 s. A session that misses any of these is destroyed and its slot freed.

**Per-session settings at lend time.** The settings that differ by pool and by catalog connection
([§7](#7-per-session-protection-and-timeouts)) are applied when a session is lent and reset when it
comes back.

**No nesting.** A holder never waits for a second lease. A caller that holds a session does not take
another; if it would need one, it gives back the first before it asks. So two holders can never
each wait for a session the other has. A nested lease throws `NestedSessionLeaseError` in
development and specs, and is logged once in production.

**Pool shape.** `min` 0: an idle server holds no sessions. An idle session closes after 10 s
(`sessions.idleMs`). A session is closed after 30 min of life (`sessions.maxLifetimeMs`), even if
busy, at its next return, so a failover or a credential rotation is picked up.

**What counts.** Every path that opens a brokered session counts against a pool, a reservation or
`sessions.total`:

- user queries and authoring compiles, in `query`;
- builds and extracts, in `build`;
- schema, catalog, collation and bind reads, ownership probes and connection tests, on the catalog
  connection ([§4](#4-the-catalog-connection));
- every `TYPE postgres` attach DuckDB makes, for a build's federated source or a DuckDB connection's
  attached database ([§6](#6-duckdb-attaches-and-federated-builds)). Right after the `ATTACH`, its
  catalog's DuckDB pool is capped at what it reserves with `postgres_configure_pool(catalog_name,
  max_connections = k, acquire_mode = 'wait')`, so a scan that wants more waits instead of opening
  one. The extension's default, `force`, ignores the limit. The pool's connection cache stays on:
  turning it off logs in once per transaction.

Not counted, and so in the host's sizing ([§9](#9-external-poolers-and-sizing)):

- a DuckLake catalog whose metadata lives in Postgres (a connection's, the catalog read attach, a
  storage destination's), and its catalog-format preflight. DuckDB's pool for it is capped at 2
  with `wait`: at 1, a DuckLake transaction that reads its catalog again waits on itself. A cap that
  cannot be set is logged, and the catalog keeps DuckDB's own pool;
- the admin API's `admin_pg` attach, whose DuckDB pool is capped at 1 per admin catalog read, and
  its DuckLake advisory-lock session (`CatalogAdmin.withTableLock`), one unpooled session per lock
  held. Both are on the admin catalog's database, not a connection's.

**A known DuckDB risk.** On DuckDB 1.5.x, closing a connection while an explicit transaction is open
on a Postgres-backed catalog (a `postgres` attach, or a DuckLake whose catalog is in Postgres) whose
session the server has terminated aborts the process: the implicit rollback throws past a
destructor. It is filed upstream as duckdb/duckdb-postgres#684 and fixed in DuckDB 2.0, which
Publisher reaches through Malloy's DuckDB pin. Until then the rule is to roll back before closing:
the build session does, a regression test pins it, and an admin DuckDB `setupSQL` that leaves a
transaction open is refused. The broker destroys a session on a cancel, so this guard matters.

## 4. The catalog connection

**What it is.** Every brokered connection (Postgres, SQL Server) has a derived catalog connection: a
second broker member on the connection's own object, not a second connection object. It carries
only catalog reads. It is not listed as a connection and models cannot query it.

**How it is derived.** It logs in exactly as its connection does:

- the same client config and credentials (a rotating password or IAM token is resolved once, for
  both), role, `setupSQL`, SSL, `search_path`, row-level-security role and pooler;
- through the same SSH tunnel endpoint, so there is no second tunnel;
- closing inside the connection's drain, so a tunnel never closes behind a live catalog member.

**What it has of its own.** A `query` pool of the same size as its connection's (`queryPoolSize`, else
`sessions.queryPoolSize`; 4 by default), its own queue, its own login token bucket and its own
breaker. Its `build` pool opens nothing. There is no catalog-specific setting or field: catalog reads
get a full standard pool, not a small special-cased one, because they must not be starved.

**Routing.** `BrokeredPgPool` and `BrokeredSqlServerPool` send every statement in the `metadata`
lane to the catalog connection, whether the lane comes from the caller's scope or is asked for
explicitly (`getClient()`'s `.sql()` schema read asks for it by argument). Under `NODE_ENV=test` or
`development`, a catalog read that reaches a user connection's `query` or `build` pool throws
`CatalogReadOnUserPoolError`, so a caller that skipped the router fails its own spec.

**Session settings.** Every catalog lend is read-only (`default_transaction_read_only`), with
`lock_timeout` 5 s so it never queues behind a long DDL lock, the catalog statement timeout
(`sessions.metadataStatementTimeoutMs`, 30 s, or the connection's own when lower), and
`application_name = malloy-publisher/catalog/<path>`, so `pg_stat_activity` shows what each session
is for. On SQL Server, `SET LOCK_TIMEOUT 5000` and `CONTEXT_INFO` likewise
([§11](#11-other-drivers)).

### The verdicts

Every catalog read has a verdict: **route** (it runs on the catalog connection), **stay** (it keeps
its session, for the reason given) or **unbrokered** (it runs on a driver the broker does not hold).

| Read | Verdict |
| --- | --- |
| Schema search and catalog listing (`db_utils.ts`, the Postgres and SQL Server dialects) | route |
| Malloy's `.sql()` schema read, through `getClient()` (an explicit lane, not a scope) | route |
| Malloy's table schema reads, Postgres and SQL Server, and SQL Server's connection test | route |
| Package-load reads: `load`, `upstream`, `container` | route |
| Upstream-schema read and describe | route |
| Bind column and collation reads | route |
| Target-container read | route |
| Collation reads and collation probes (`catalog_io.ts`, `source_capability.ts`) | route |
| `readTableStats` and the other reads of committed tables (`table_metadata_read.ts`) | route: it reads committed tables, so it needs no build session |
| Native-type capture after a build (`database_native_types.ts`) | route: a fresh lease of the committed table, keeping the build's deadline through its scope |
| Incremental `information_schema` probes (`incremental_apply.ts`) | route: one lease per statement, reading committed state, with the build's deadline |
| Ownership probes (`table_ownership.ts` `probeAt`, and the reclaimer's probe before a drop) | route. The ownership mark is a write and stays on its session. A reclaim whose probe cannot be read (its catalog connection busy or refusing) drops nothing and leaves the drop owed for a later sweep |
| An extract's origin describe (`describe_extract.ts`, the Postgres and SQL Server describes) | route |
| Connection tests | route, as a fresh login (below) |
| The extract origin's `pg_type` probe and value read (`extract_origin_read.ts`) | stay: they run on the build's own DuckDB attach session, which DuckDB opens itself |
| DuckLake reads (current-snapshot listing, metadata, a managed build's catalog) | unbrokered: DuckDB |
| The admin API's catalog database (`catalog_admin.ts`) | unbrokered: its own client ([§9](#9-external-poolers-and-sizing)) |

**A guard spec keeps the table true.** `src/service/sessions/catalog_read_inventory.spec.ts` lists
every file that writes brokered catalog SQL (`information_schema`, `pg_catalog`, `sys.`) or imports
a catalog-SQL helper (`warehouse_sql.ts`, `domain/collation.ts`), each with its verdict. A new file of
either kind fails it until it is given one, and so does an entry that no longer reads the catalog.
The runtime half is the assertion above.

### Catalog reads wait on their caller's deadline

A catalog read's wait for a session is its caller's, carried in its scope (`SessionScope.waitUntil`):

- **a package load** waits until the load's deadline (`withPackageLoadDeadline`,
  [§13](#13-the-package-load-deadline)), set once the load starts;
- **the load pool's main-thread reads** wait until their job cutoff;
- **bind, upstream and target-container reads** wait until their own bound, plus a 1 s grace so
  their own timeout answers first, with its own message;
- **interactive callers** (a schema search, a `.sql()` read for an authoring compile) wait
  `sessions.waitMs`, 10 s.

So a load that waits behind other loads' catalog reads fails at its deadline, not after 10 s, and
an interactive read still answers promptly.

### Connection tests

A connection test logs in fresh: it tests the credentials it was given, so it is never lent an idle
session. It takes one of its catalog connection's login tokens and runs outside every pool, so it
never queues behind the connection's queries, its builds or its catalog reads. With no token it
answers `503` with `cause: "login_rate"` at once, and `pool.cap` is the bucket's burst, not a pool's
size. Its session is closed when the test ends, never pooled.

A draft connection, tested before it is saved, has no catalog connection yet. The test makes a
throwaway one, with its own bucket; it is not listed in `/status`. `POST /connections/test` names no
environment, so every test through it is such a draft test, a saved connection's included: tests at
once are bounded by `sessions.total`, not by a bucket, and count against the database beside the
pools (§9).

**Tests are headroom, by decision.** Publisher gives connection tests no budget of their own: no
per-connection allowance and no setting. They are headroom inside `sessions.total`, and a host that
sizes a database leaves room for the tests it lets run at once. Matching a test to a saved
connection, so that it takes that connection's login token, needs a test that names its environment;
that is for `/api/v1` to revisit, not 0.27.

## 5. Admission, the queue and refusal

**The queue.** A caller that cannot be served waits in its pool's queue (§3). When the queue is full,
or an interactive caller's wait passes, the request fails with `503 CONNECTION_POOL_EXHAUSTED` and a
`Retry-After`. The server logs each refusal as `Database sessions exhausted`, with the 503's `pool`
fields and `holders`: up to 10 of the sessions the connection holds then, oldest first, each with
its pool, `path` (what sent it: `schema`, `load`, `collation`, `build`, `attach`, `query` and the
like), `connection` and `ageMs`, and `reservation` for a DuckDB attach's (`holdersNotListed` counts
the rest). No SQL text and no credential is logged, and `holders` is never in the response. A
package load's catalog read that is refused at once answers the same `503
CONNECTION_POOL_EXHAUSTED`; one that waits until the load's deadline answers `504
PACKAGE_LOAD_TIMEOUT` (§13).
`503 DATABASE_BUSY` is only for the database's own refusals.

**A slow login is a connection error.** A statement whose own login is still running at its deadline
is not short of a session: it fails with `502 CONNECTION_FAILED`, `Connection '<name>' did not
finish logging in to its database within 10 s (sessions.waitMs)`, or `(its caller's deadline)` for a
load's, publish's or bind's read, as an unreachable database does.
The login carries on, and its session joins the pool if it succeeds.

**The refusal's shape.** The message always starts `Connection '<name>' has no free database
session`; that prefix is pinned by a spec, since a host's control plane matches on it. The body
carries `pool`:

| Field | Meaning |
| --- | --- |
| `connection` | the connection's own name |
| `class` | `query` or `build`: the pool it asked. A catalog read's is `query` |
| `catalogConnection` | `true`, present only for a catalog read: refused by the connection's catalog connection |
| `lane` | kept for the deprecation window beside `class`: `query`, `build`, or `metadata` for a catalog read |
| `cap` | that pool's size in force (lowered while the breaker holds it down); for a connection test, the login burst |
| `inUse`, `waiting` | the pool's sessions in use and callers waiting |
| `waitedMs` | how long this caller waited |
| `cause` | why it got no session (below) |

`pool.cause` is a stable enum:

| `cause` | Why the caller got no session |
| --- | --- |
| `cap` | the pool is full |
| `queue_full` | the pool's queue was full when it arrived |
| `breaker` | the breaker is cooling down, and only a new login could serve it |
| `login_rate` | the login token bucket is empty |
| `total` | `sessions.total` is full |

`lane` and `statements` stay listed in the enum for the deprecation window and are never sent; they
are removed in a later release.

A build or extract the broker refused records the same on its `SourceFailure`: `code:
"connection_pool_exhausted"`, `retryAfterSeconds` and `pool`, with `retryable: true`. The v1 API's
`SourceFailure.reason` is `CONNECTION_POOL_EXHAUSTED`.

## 6. DuckDB attaches and federated builds

DuckDB opens the Postgres sessions of a `TYPE postgres` attach itself, so the broker never sees their
logins or refusals: it counts them by reservation instead, and caps DuckDB's pool for the attach at
what it reserved (§3).

**A build's or extract's attach** reserves from the `build` pool of the Postgres connection it reads,
in the build's environment. It reserves **two slots**: one for the attach's session (DuckDB's pool for
it is capped at 1) and one for the build's own statement, which runs under that grant. So a build
never waits behind its own attach, and never holds more than two. At the default `build` 2 one
federated build runs, and a second on the same connection waits in that connection's build queue,
touching no other connection. A `build` pool under 2 refuses the attach at once, with the finding
`sessions-cap-too-small`, naming `buildPoolSize`.

**A DuckDB connection's long-lived attach** (one spelled in its `attachedDatabases`, which serves
federated queries) has no Publisher Postgres connection behind it: its inline connection is not one.
It takes a reservation of the **DuckDB connection's own identity**, one session per host the attach
may reach, held only to `sessions.total`. It has no pool size, bucket or breaker. When the total has
no room within the wait, the attach is refused with `sessions-cap-too-small`, naming
`sessions.total`. The reservation and any refusal are reported under the DuckDB connection in
`/status`, and dropped when the connection goes.

**An attach whose connection lists several hosts** (`host=a,b`) reserves a session for every listed
host, so it holds what DuckDB may open whichever one libpq reaches. The connection string is read as
libpq reads it: a URI's query parameters (`port`, `host`, `hostaddr`, `dbname`), an empty host
position (`a:5432,:6543`) as a host of its own paired with its port by position, and a string with no
`dbname` keeping the client's resolved database.

**Reservations are given back** once the DuckDB connection's native calls settle (its disconnect waits
for them), not when its wrapper closes. An environment whose construction fails releases its
connections' reservations.

**No deadlocks.** A build opens exactly one federation, into a DuckDB session, so no build holds
reservations on two Postgres connections. If a build ever needs several, it takes them all before any
statement, in connection-identity order. An attach that holds a session cannot deadlock against a
catalog read, since catalog reads are on their own connection; an extract's describe during a build
goes to the catalog connection. Only the extract origin probes stay with the build, on its attach
session (§4).

## 7. Per-session protection and timeouts

Each session gets limits set when it is lent and reset when it comes back (§3):

- `statement_timeout`, by pool (below);
- on a catalog lend, `lock_timeout` 5 s and `default_transaction_read_only` (§4);
- on every lend, `idle_in_transaction_session_timeout` 60 s, so a session a client abandoned
  mid-transaction is ended by the database;
- on a build lend, `client_connection_check_interval` 10 s: while a build statement runs, the
  database checks every 10 s whether its client's connection is gone, and cancels the statement
  once it finds it so, rather than let it run on as an orphan. That catches a loss the database's
  host can detect: the operating system reports the socket closed, which it does when Publisher's
  process dies (a SIGKILL, a crash) on a host that is still up. A node or network that disappears
  without closing the connection is noticed only once TCP keepalives fail (the server's
  `tcp_keepalives_*` settings), so the cancel can come much later than 10 s. Postgres 14 and later; a database that refuses it (an older release,
  a Postgres-compatible engine without it, a platform that cannot detect a closed socket) builds
  without it and is not asked again. Query and catalog lends do not set it;
- on every lend, `application_name` naming the class and path (`malloy-publisher/query/...`,
  `malloy-publisher/catalog/collation`, say). A build's path names its run
  (`malloy-publisher/build/build/<run id>`, `malloy-publisher/build/extract/<run id>`), so a
  statement a dead process left running can be found in `pg_stat_activity` by its run.

**Statement timeouts.** A connection's own `statementTimeoutMilliseconds` still applies to every
pool: when it is lower, it wins. Every one of these, setting or connection field, is capped at
Postgres's limit, 2147483647 ms.

- **`query`:** `sessions.queryStatementTimeoutMs`. By default it is `query.timeoutMs` less 30 s, so
  the database cancels first and the caller gets its classified error: 270 s at 300 s. Under 60 s
  it is half. It is at least 1 s and no more than the timeout itself; 0 stays 0 (no timeout). A
  statement the database cancels for its timeout (`57014`) answers `504`, as a query timeout does,
  and its session is destroyed. Only Postgres's own `57014` does, read from the error's code: an
  error that only quotes the phrase keeps its own answer.
- **A request's own timeout.** A query request may carry `timeoutMs` (the REST query body and MCP
  `execute_query`). Its statement timeout follows the same rule. It is capped by
  `query.maxTimeoutMs`, which defaults to `query.timeoutMs`; 0 means no cap. A request over the cap
  is a `400` naming it (`InvalidParams` over MCP). The REST listener's socket timeout follows
  `query.maxTimeoutMs`: the longest timeout a request may ask for plus 30 s, never under ten
  minutes, and none when `query.maxTimeoutMs` is 0.
- **Catalog connection:** `sessions.metadataStatementTimeoutMs`, 30 s.
- **`build`:** `sessions.buildStatementTimeoutMs`, 60 min. A connection's `buildStatementTimeoutMs`
  replaces it for that connection, higher or lower. A build statement past it is cancelled on the
  database, its session destroyed, and the build fails as a timed-out build does.

**Sessions lent no per-session settings.** A session behind a transaction-mode pooler, and a
connection test's, is lent none of the settings above. A catalog read there runs in a read-only
transaction of its own (`BEGIN READ ONLY`), with the catalog statement and lock timeouts set by
`SET LOCAL`, which a pooler keeps on one backend for the length of the transaction; the caller rolls
it back. The statement timeout set there is the lower of the catalog one and the connection's own
`statementTimeoutMilliseconds`. A pooler's sessions run none of the connection's own setup either
(§9); a connection test's does.

**Real cancel.** When a deadline fires or the caller aborts (a query's timeout, a client disconnect, a
load's deadline, a materialization run's cancel or its package's retirement), the broker sends the
database a cancel request for that statement (over TLS when the session uses TLS) and destroys the
session.

**A container read that takes no cancel holds its slot, bounded.** A read in `readTargetContainers`
that cannot be cancelled (a BigQuery dataset's `getMetadata`) and is answered unread at its timeout
keeps its concurrency slot while it runs on, only while reads are still to start, and for at most
twice the read's timeout from its start; one still unsettled then is let go with a warning naming the
connection and the time elapsed. The batch answers once every reading is known.

**Result caps. Decided, not built.** A row cap and a byte cap per result, reusing `query.maxRows` and
`query.maxResponseBytes`. A statement over either is cancelled and fails, rather than filling the
server's memory.

**The timeouts in a hosted deployment.** Each layer's timeout sits inside the one above it, so the
innermost fails first, with an error that says what happened, rather than an outer layer cutting the
connection. One host runs:

| Layer | Timeout |
| --- | --- |
| The database's `statement_timeout` (the `query` pool) | 270 s |
| `query.timeoutMs` | 300 s |
| The host's router | 320 s |
| The ingress | 340 s |

Long data-management queries pass a request `timeoutMs`, up to `query.maxTimeoutMs`, on a route whose
router and ingress deadlines the host sets above that request's timeout. Builds run under the 60 min
`sessions.buildStatementTimeoutMs`, inside a deadline the host puts on a whole build run.

## 8. Fewer statements, and retries that do not amplify

### Fewer statements

The cheapest session is the one never opened. Three directions, each landing with its own design:

- **Batch catalog reads.** One read per schema, not per table (issue #2162).
- **Compile served versions from stored contracts.** The [inputs design](inputs.md#8-how-publisher-builds-it)
  compiles a published version against its stored contracts, with no live schema fetch per load.
- **A shared catalog cache.** A short-lived cache of catalog and capability reads, shared across
  environments. Its key must include the session group (§2), since what a catalog read returns
  depends on the role, unless its design shows a read is independent of the role.

### Retries that do not amplify

- Backoff is exponential with full jitter.
- A caller retries by waiting in the queue for a session, not by logging in again. A refused read's
  retry waits in the broker's queue, and fails at once during a breaker cool-down.
- A statement that is not idempotent is never retried automatically. Reads are; builds retry only
  where the build itself is idempotent.
- The broker's `503 CONNECTION_POOL_EXHAUSTED` answers with `Retry-After`, so well-behaved clients
  back off rather than re-send at once. Not every `503` does: `QUERY_RESOURCES_EXHAUSTED` carries
  none, by design.

**Deferred: a retry budget**, under which retries may add at most a fixed share of recent statements.
The queue, the login rate and the breaker already keep a retry from logging in again; the budget waits
until a measurement shows it is needed.

Publisher does not stagger or jitter package loads. If a fleet ever needs its cold loads spread out,
the host's control plane does it, by how it rolls out.

## 9. External poolers and sizing

**Poolers.** A connection may sit behind a pooler (PgBouncer in transaction mode, a cloud proxy).
Detection is not reliable: PgBouncer passes `DISCARD ALL` through and does not identify itself. So
the connection declares it, in one field, `pooler: "none" | "transaction"` (default `"none"`).
`"transaction"` both declares the pooler and turns off session reuse: one session per statement. In
pooler mode, every feature that relies on session state is off: held sessions, `SET` in setup that
must outlive a statement, and session advisory locks. A pooler connection runs none of its
per-session setup, its `setupSQL` and its `statementTimeoutMilliseconds` included, since a session
setting would land on whichever backend the pooler hands the statement; the log warns once for the
connection. Its catalog connection runs the same way: no reuse, catalog reads in `BEGIN READ ONLY`
with `SET LOCAL` timeouts (§7). Such a connection skips the login bucket (§3); its pools and breaker
still apply. **Decided, not built:** a DuckLake catalog behind a transaction-mode pooler is refused
with a clear error, since its lock cannot hold.

**Sizing is the host's.** Publisher takes no replica count, keeps no per-database state and makes no
`max_connections` check. A database's total follows from connections × replicas × pool sizes. Per
connection, per replica, Publisher holds at most:

```
query + build + catalog query        (4 + 2 + 4 = 10 at the defaults)
```

A build's attach is inside its connection's `build` pool: its session closes an idle one first, or
waits for one (a session still resetting is not yet idle).
Connection tests are not: each is a fresh login outside every pool, so count those that may run at
once (bounded only by `sessions.total`, §4).

up to twice that for the length of a credential-changing edit's drain (§2). For one database:

```
  Σ over the connections that reach it:  (query + build + catalog query) × replicas
+ DuckDB attach reservations to it                   (long-lived ones, per replica)
+ uncounted sessions × replicas
+ connection tests in flight
+ headroom for other clients
≤ max_connections   (and each role's CONNECTION LIMIT)
```

`uncounted` is per replica: up to 2 for each DuckLake catalog kept in this database (DuckDB's own pool
when that cap cannot be set, which the log names), 1 for each admin DuckLake table lock held and 1
for each admin catalog read running at once (§3). A build's attach is inside its connection's `build`
pool and adds nothing.

**A worked example.** Three connections to one database, served by two replicas, at the defaults:
3 × 2 × 10 = 60 sessions, plus headroom for the database's other clients, must sit under
`max_connections`, and the sessions of each role under its `CONNECTION LIMIT`. During a rollout old
and new pods run together, so "replicas" is the peak, not the steady state. An edit that rotates one
connection's password may briefly hold that connection at up to 2 × 2 × 10 = 40 instead of 20, once,
until its old statements finish.

**When a database runs short**, the host adjusts: lower `sessions.queryPoolSize` and
`sessions.buildPoolSize`, or one connection's `queryPoolSize` and `buildPoolSize`, or hand out fewer
connections to that database. For a large fleet, put a pooler in front of the database and let it
hold the connections.

**The `53200` risk scales with connections.** `out of shared memory` comes from many catalog reads
taking locks at once. Each connection's catalog connection may run up to `queryPoolSize` catalog
reads, so a database reached by N connections from R replicas may see up to N × R × `queryPoolSize`
at once. A host that sees `53200` lowers `queryPoolSize` on those connections, or reaches the database
through fewer connections.

## 10. Observability

**`GET /api/v0/status`** carries `connections`, one entry per brokered connection, absent while no
brokered connection is held:

```
connections[]: {
  environment?, connection,
  sessions: {
    query:  {open, inUse, waiting, size, sizeEffective},
    build:  {open, inUse, waiting, size, sizeEffective},
    breaker: "closed" | "open",
    catalog?: {query: {open, inUse, waiting, size, sizeEffective}, breaker},
    findings?: [...]
  }
}
```

`size` is the pool's configured size and `sizeEffective` the size in force, lowered while the breaker
holds it down. A connection's sessions are one group, lent to either pool, so `open` is reported
under `query`, reservations included. `findings` are the connection's standing
`sessions-cap-too-small` refusals, each with its `environment` and `connection`. A DuckDB connection
with a long-lived attach is listed too, with its reservation and any refusal. Two connections to one
database are two entries; no credentials appear. A draft connection's throwaway catalog connection
is not listed.

**`/status.databases`** is still served for the deprecation window, now one entry per connection, its
catalog connection's sessions counted in, with `cap` and `capEffective` the sums of its pools. It is
deprecated: read `connections`.

**The `pool` body** on `503 CONNECTION_POOL_EXHAUSTED` is in §5.

**Metrics.** The instrument names are unchanged:

- `publisher_db_session_wait_seconds`;
- `publisher_db_sessions_exhausted_total{cause}`, by the `pool.cause` values in §5;
- `publisher_db_session_logins_total{outcome}`, which counts logins and refused logins;
- `publisher_db_sessions_closed_total{reason}`;
- gauges `publisher_db_sessions_open`, `publisher_db_sessions_in_use`, `publisher_db_sessions_waiting`
  and `publisher_db_sessions_cap_effective`.

The `connection` label is the connection's own name. The labels `class` (`query` or `build`) and
`catalog` (`true` or `false`) say which pool, matching the body, where a catalog read is the `query`
class on a catalog connection. `lane` is kept beside them for the deprecation window; a dashboard
filtering `lane="metadata"` moves to `catalog="true"`. `publisher_db_sessions_cap_effective` is per
pool (labels `connection`, `class`, `catalog`); `publisher_db_sessions_open` has `connection` and
`catalog`. The metrics carry no environment label.

Alert guidance: logins per second well above the steady rate; a breaker open; exhaustions above zero
for a sustained window; waits approaching `sessions.waitMs`.

## 11. Other drivers

| Driver | Under this design |
| --- | --- |
| Postgres | everything above |
| SQL Server | everything above, with the notes below |
| DuckDB | unbrokered, apart from its long-lived attach reservations (§6) |
| BigQuery, Snowflake, Databricks, Trino, MySQL, MotherDuck | unbrokered: their own pools or request concurrency, no catalog connection |

Snowflake keeps a pool with keep-alive (`min` 1, `max` 20). MySQL and Databricks use one session per
connection. BigQuery and Trino have no sessions to speak of; they have request concurrency.

### SQL Server

A SQL Server connection takes its sessions from the broker, as Postgres does, with the same two pools,
the same catalog connection (a second member of the `BrokeredSqlServerPool`), the same queue,
`503 CONNECTION_POOL_EXHAUSTED`, login bucket and breaker. Malloy's `SQLServerConnection` keeps an
`mssql` `ConnectionPool` of its own; that pool is never built. Publisher gives the connector a pool
whose `acquire` and `release` lend broker sessions, so each mssql `Request` runs on a session the
broker admitted. A session is one tedious connection. An unnamed lookup whose default is a SQL Server
connection gets the brokered connection too.

- **The reset** is tedious's `Connection.reset()`: the next batch carries the TDS RESETCONNECTION flag,
  so the server runs `sp_reset_connection` before it, then tedious's login `SET` options. It rolls
  back an open transaction, drops the session's temporary tables, and resets its `SET` options
  (`LOCK_TIMEOUT`, `XACT_ABORT`, `DATEFIRST`), its isolation level, `CONTEXT_INFO` and
  `SESSION_CONTEXT`, all without a new login.
- **The connection's `setupSQL`.** Malloy's connector sends its `SET` options and the connection's
  `setupSQL` ahead of every batch, after the per-session settings were applied at lend. So when a
  connection has a `setupSQL`, those settings are sent again after it, and a `setupSQL` that sets
  `LOCK_TIMEOUT` cannot replace a catalog lend's.
- **The statement timeout** is the client's, since SQL Server has none on the server. A lent session's
  timeout is its pool's: `sessions.queryStatementTimeoutMs` for queries (or a request's own),
  `sessions.metadataStatementTimeoutMs` on the catalog connection, or the connection's own
  `requestTimeoutMs` when lower. Publisher keeps it on the wall clock for the whole statement, while
  rows stream or the reader is paused. At the deadline the statement fails `ETIMEOUT`, an attention
  stops it on the server, and the session is destroyed.
- **Cancel** is the same attention (`Connection.cancel()`). The broker waits up to 6 s for the
  server's acknowledgement. The session is closed after any cancel: an attention inside an explicit
  transaction leaves the transaction open.
- **Lock timeout** is `SET LOCK_TIMEOUT 5000` on a catalog lend. SQL Server has no session-level
  read-only setting. `ApplicationIntent=ReadOnly` is not used: it routes to an availability group's
  readable secondary, a different server.
- **The application name** is a login property (`program_name`), so every session logs in as
  `malloy-publisher`, or as the connection's own `applicationName`. The class and path go in
  `CONTEXT_INFO` (`malloy-publisher/catalog/schema`, say) as a session is lent, and
  `sys.dm_exec_sessions` and `sys.dm_exec_requests` show it.
- **A login** gives up after 15 s (tedious's `connectTimeout`), with tedious's own login retries. A
  login that still fails with Azure SQL's 40197, 40501 or 40613 answers as unreachable, never as
  rejected credentials. The broker's login, reset and lend deadlines (§3) apply.
- **The breaker** opens on 17809, 10928, 10929 and 10936 (§3), read from the error number or message.
  SQL Server 2022 answers 17809 by closing the socket, so a hang-up during a login counts as a refusal
  too, but only once the connection has logged in before. Not 40501, 40613 or 18456.
- **`pooler`** means nothing for SQL Server: `"transaction"` is ignored, with a warning.
- **A failed reset** (a session left inside `EXECUTE AS` or an application role, error 596) closes the
  session, and the next caller logs in afresh.

## 12. The database sessions spec

The `postgres_session_budget` integration spec counts sessions from Postgres's own connection log, on a
fresh server per step. Its invariants, held against each connection the step uses:

- never more sessions open at once than its pools allow, its `query` and `build` pools and its catalog
  connection's `query` pool, summed over the connections the step uses;
- logins per step at most that plus a small reconnect allowance, since the broker reuses its sessions;
- refused logins 0.

Its steps include:

- two environments over one database hold separate per-connection totals: nothing is shared per
  database;
- a connection edit that keeps the group keeps the pools; one that changes it stays within twice the
  sizes while the old generation drains, and falls back as it does;
- queries proceed while catalog reads saturate their catalog connection;
- exhaustion answers `CONNECTION_POOL_EXHAUSTED` with its `pool` detail.

SQL Server's pools are modelled in `sqlserver_lanes_model.spec.ts`.

## 13. The package-load deadline

The broker bounds each statement; `packageLoad.timeoutMs` bounds a whole package load, until the
package is committed. It defaults to twice `packageLoad.jobTimeoutMs`. A load's catalog reads wait for
a session until this deadline (§4).

When the deadline counts from:

- a request load (a publish, a dry run, a reload, an MCP reload): the request's arrival, so its fetch,
  lock wait and queue wait count;
- the shared first load of a published version, which every request and query needing that version
  shares: its own start, so restoring its files and its waits count. A request that runs out of time
  waiting on it answers 504 and stops waiting, while the shared load keeps its own deadline;
- a load nobody waits on (a boot load, a watch recompile, a background retry): when a worker takes its
  job, so a deep boot queue behind one worker still loads every package.

Each load runs under one abort signal. At the deadline, or when the client of a publish or reload
disconnects, a git clone is killed and an S3 request aborted, the lock wait ends, a queued job leaves
the queue and a running worker is terminated, and a cancel is sent to the database, through the
broker (§7), for each brokered statement the load started, the worker's schema reads included. A
statement on an unbrokered database (DuckDB, BigQuery, Snowflake and the rest) runs to its end, and
the answer is prompt only because the worker is terminated and a main-thread phase stops at its next
phase check. Not stopped either, only no longer waited on: a GCS download, a `.zip` archive's
extraction and a local directory's copy.

The load answers `504 PACKAGE_LOAD_TIMEOUT`, with no `Retry-After`, as does one whose compile ran
past twice `packageLoad.jobTimeoutMs` (it answered `503 ADMISSION_REFUSED` before). A boot or watch
load's `/status` `loadErrors` entry carries the code `package-load-timeout`. Nothing is committed,
save a same-version publish's new `manifestLocation` or the contract a published version's first
load captured and stored before the deadline passed, each of which the message names, and a
cancelled reload keeps serving the model it had.

## 14. History: what 0.27.0 changed

**0.25 and 0.26: one budget per database.** The broker kept one pool per database (host, port and
database name, the far end of an SSH tunnel), shared by every connection and environment that named
it. Its cap was `sessions.perDatabase` (default 5; alias `postgres.poolMax`), lowered by any
connection's `sessionLimit`. Three lanes, `query`, `metadata` and `build`, shared that cap through
floors and ceilings; a running build could borrow the top of the `query` floor; the `metadata` lane
held at most 2 catalog statements per database; `sessions.statementsPerDatabase` capped statements in
flight; a connection test had a probe allowance of one at a time per database. One login bucket and
one breaker served the whole database, and connections with the same credentials lent each other idle
sessions. It replaced per-connection driver pools of 5, so three connections to one database went
from up to 15 sessions to a shared 5.

**Why it changed.** A shared budget made one connection's traffic wait on another's: a burst of
catalog reads from loads, or a long build, on one connection queued every other connection's work to
the same database, and a refused login on one lowered all of them. Catalog reads, held to 2 per
database and queued behind the lanes, could be starved, and a database whose catalog reads are
blocked cannot load or publish. The floors, borrowing and per-database findings were also hard to
reason about and to size.

**0.27.0: the connection is the unit.** Each connection has its own `query` and `build` pools, login
bucket and breaker; catalog reads move to a catalog connection of their own; catalog reads wait on
their caller's deadline; connection tests take a login token instead of a probe slot; DuckDB attaches
reserve from a build pool or the DuckDB connection's own identity. Publisher keeps no state per
database, and sizing a database moves to the host (§9). At the defaults a connection may hold up to 10
sessions per replica, where 0.26 held at most 5 per database per replica in total, so per-connection
pools change session totals.

**Retired in 0.27.0.** None is translated into the new pools:

- `sessions.perDatabase`, with its aliases `postgres.poolMax`, `PUBLISHER_POSTGRES_POOL_MAX` and
  `--postgres-pool-max`, and `sessions.statementsPerDatabase`: warned at startup and ignored; refused
  in a later release.
- The connection field `sessionLimit`: accepted, ignored, and warned for each connection that sets it, at each load.
- `sessions.runnerPerDatabase`, decided for the [build runner](build-runner.md) and never built, is
  retired: a runner uses the same per-connection pools and catalog connection.
- The `metadata` lane, its floors and ceilings, lane priority, the per-database catalog statement
  limit and the probe allowance are gone, with no setting in their place.

## Appendix A: settings and fields

Names follow the settings registry; each gets its `PUBLISHER_` variable and its flag from the key.

| Key | Default | Meaning |
| --- | --- | --- |
| `sessions.queryPoolSize` | 4 | each connection's `query` pool, and its catalog connection's |
| `sessions.buildPoolSize` | 2 | each connection's `build` pool; a federated build needs 2 |
| `sessions.total` | 64 | most sessions this server opens across every connection, catalog connection and DuckDB attach |
| `sessions.waitMs` | 10000 | how long an interactive caller waits in its pool's queue before `503` |
| `sessions.queueMax` | 100 | callers that may wait per connection and pool |
| `sessions.idleMs` | 10000 | an idle session closes after this |
| `sessions.maxLifetimeMs` | 1800000 (30 min) | a session closes at its next return after this |
| `sessions.loginsPerSecond` | 5 | new sessions a second per connection (its token bucket's rate); a catalog connection has its own |
| `sessions.loginBurst` | 5 | logins a connection may take at once above the rate (the bucket's size) |
| `sessions.breaker` | `true` | the per-connection refusal breaker; `false` turns it off |
| `sessions.queryStatementTimeoutMs` | `query.timeoutMs` less 30 s (§7) | a query's statement timeout |
| `sessions.metadataStatementTimeoutMs` | 30000 | a catalog read's statement timeout, on the catalog connection |
| `sessions.buildStatementTimeoutMs` | 3600000 (60 min) | a build's statement timeout |
| `query.maxTimeoutMs` | `query.timeoutMs` | the most a query request's `timeoutMs` may ask for; 0 for no cap |
| `packageLoad.timeoutMs` | 2 × `packageLoad.jobTimeoutMs` | bounds a whole package load (§13) |
| `query.maxRows`, `query.maxResponseBytes` | as today | the result caps (§7; decided, not built) |

Connection fields, all optional:

| Field | Default | Meaning |
| --- | --- | --- |
| `queryPoolSize` | `sessions.queryPoolSize` | this connection's `query` pool, and its catalog connection's; at least 1 |
| `buildPoolSize` | `sessions.buildPoolSize` | this connection's `build` pool; at least 1 |
| `pooler` | `"none"` | `"transaction"` declares a transaction-mode pooler and turns off session reuse, session-state features and the connection's per-session setup (with a warning); ignored, with a warning, for SQL Server |
| `buildStatementTimeoutMs` | none | replaces `sessions.buildStatementTimeoutMs` for this connection, higher or lower |
| `statementTimeoutMilliseconds` | none | the connection's own statement timeout; wins over any pool's when lower |

Retired:

| Name | In 0.27.0 | Later |
| --- | --- | --- |
| `sessions.perDatabase` (aliases `postgres.poolMax`, `PUBLISHER_POSTGRES_POOL_MAX`, `--postgres-pool-max`) | warned at startup, ignored | refused at startup |
| `sessions.statementsPerDatabase` | warned at startup, ignored | refused at startup |
| `sessionLimit` (connection field) | accepted, ignored, warned at each load of the connection | refused at load |
| `sessions.runnerPerDatabase` | never shipped | — |

Query request field: `timeoutMs`, on the REST query body and MCP `execute_query`, capped by
`query.maxTimeoutMs`.

Fixed, not settings: the breaker's 5 s cool-down; a 30 s driver connect, a 35 s login, and 10 s for
each reset, setup and lend; on a catalog lend `lock_timeout` 5 s; `idle_in_transaction_session_timeout`
60 s; a build attach's two `build` slots; a long-lived attach's one session per host; a DuckLake
catalog's DuckDB pool of 2, not reserved; the 1 s grace on a bounded catalog read's wait.

Codes:

- `503 CONNECTION_POOL_EXHAUSTED`, with `Retry-After` and `pool` (§5), for a request the broker could
  not serve, or a load's catalog read it refused at once (one that waits to the load's deadline
  answers `504 PACKAGE_LOAD_TIMEOUT`).
- `503 DATABASE_BUSY` for the database's own refusals.
- `502 CONNECTION_FAILED` for a statement whose own login was still running at its deadline.
- `504` for a query the database cancelled for its statement timeout (`57014`).
- `504 PACKAGE_LOAD_TIMEOUT`, with no `Retry-After`, for a load past `packageLoad.timeoutMs`, or whose
  compile ran past twice `packageLoad.jobTimeoutMs` (§13).
- `SourceFailure` `code: "connection_pool_exhausted"` (v1 `reason: CONNECTION_POOL_EXHAUSTED`) for a
  build the broker refused.

Load codes:

| Code | Severity | When |
| --- | --- | --- |
| `sessions-cap-too-small` | warn, and the attach is refused | a federated build's attach on a connection whose `build` pool is under 2 (names `buildPoolSize`), or a DuckDB connection's long-lived attach that found no room under `sessions.total` within the wait (names `sessions.total`); on the connection's packages and under the connection in `/status` |
| `package-load-timeout` | error | a boot or watch load ran past `packageLoad.timeoutMs`, or its compile past twice `packageLoad.jobTimeoutMs`; in `/status` `loadErrors` |
