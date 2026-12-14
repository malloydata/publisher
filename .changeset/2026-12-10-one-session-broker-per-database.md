---
"@malloy-publisher/server": minor
---

Postgres sessions: one budget per database, reused, with lanes and a login rate

Every session Publisher opens on a Postgres database now comes from one process-wide session
broker, which keeps one pool per database (host, port and database name; behind an SSH tunnel,
the database at the far end), shared by every connection and environment that names it. Sessions
are reused (`ROLLBACK`, `DISCARD ALL` and the connection's setup between callers) instead of one
login per statement, logins go through a token bucket of 5 a second per database, and statements
are admitted by lane (`query`, `metadata`, `build`) so catalog reads cannot take every session from
queries. See the design in [#2456](https://github.com/malloydata/publisher/pull/2456) and
[docs/connections.md](https://github.com/malloydata/publisher/blob/main/docs/connections.md#sizing-the-session-budget).

What changes for an operator:

- **[breaking] `postgres.poolMax` now applies per database, across all its connections.** It is a deprecated
  alias of the new `sessions.perDatabase` (`PUBLISHER_SESSIONS_PER_DATABASE`, default 5).
  Three connections to one database at 5 each used to open up to 15 sessions; now they share 5. A
  connection's optional `sessionLimit` lowers the cap for its database; the lowest wins.
- **[breaking] A statement waits 10 s for a session, not 30 s**, then fails with `503
  CONNECTION_POOL_EXHAUSTED` and a `Retry-After`; the body's new `pool` field says which
  connection and lane, the cap, the sessions in use and waiting, how long it waited and why
  (`sessions.waitMs`, `sessions.queueMax`). A package load's schema read that waits it out stops
  the load with the same `503 CONNECTION_POOL_EXHAUSTED`; `503 DATABASE_BUSY` stays for the
  database's own refusals. A statement whose own login is still running at the deadline fails
  instead with `502 CONNECTION_FAILED` ("did not finish logging in to its database"), as an
  unreachable database does.
- **New settings:** `sessions.total`, `sessions.waitMs`, `sessions.queueMax`, `sessions.idleMs`,
  `sessions.maxLifetimeMs`, `sessions.loginsPerSecond`, `sessions.loginBurst`,
  `sessions.statementsPerDatabase`, `sessions.breaker`, `sessions.queryStatementTimeoutMs`,
  `sessions.metadataStatementTimeoutMs`, `sessions.buildStatementTimeoutMs` and `query.maxTimeoutMs`. A database that refuses a login for lack of connections
  opens a breaker (`sessions.breaker`): its cap drops, no login is tried for a 5 s cool-down, and a
  statement that would need one fails at once with `503 CONNECTION_POOL_EXHAUSTED`, its
  `Retry-After` the cool-down left.
- **A query may ask for its own timeout:** the REST query body and MCP `execute_query` take
  `timeoutMs`, up to the new `query.maxTimeoutMs` (by default `query.timeoutMs`, so nothing changes
  until an operator raises it); more is a 400 naming the cap. Its statements get 30 s less.
- **Builds get a statement timeout:** `sessions.buildStatementTimeoutMs`, 60 min by default; a
  connection's new `buildStatementTimeoutMs` replaces it, higher or lower. A build statement past it
  is cancelled on the database and the build fails as a timed-out build does.
- **A build the broker refused says so:** its `SourceFailure` (and an extract's) carries `code:
  "connection_pool_exhausted"`, `retryAfterSeconds` (the 503's `Retry-After`) and `pool`, the 503
  body's account, and stays `retryable`; v1's `SourceFailure.reason` gains `CONNECTION_POOL_EXHAUSTED`.
- **New connection fields:** `buildStatementTimeoutMs`, `sessionLimit`, and `pooler: "transaction"` for a connection behind a
  transaction-mode pooler such as PgBouncer, which turns session reuse off.
- **Each lent session carries its lane's settings:** a `statement_timeout` (for queries 30 s less than the query's timeout, so the database cancels
  first and the caller gets its classified error; a connection's own
  `statementTimeoutMilliseconds` wins when lower), `lock_timeout` and read-only for catalog reads,
  `idle_in_transaction_session_timeout`, and an `application_name` such as
  `malloy-publisher/metadata/collation`. A statement that times out or is abandoned is cancelled on
  the database, not only stopped being waited on.
- **[breaking] DuckDB's own Postgres attaches are capped** at one session each, a build's or an extract's
  too, with `pg_pool_acquire_mode = 'wait'`, and an attached Postgres database or a build's
  attach counts against its database's cap. As many builds run at once on one database as the
  build lane's ceiling: 1 at the default cap of 5, 2 at 6 or 7, 3 from a cap of 8. A connection's attached Postgres database takes a query
  session from those above the query floor only (one attach per database at the default cap of 5);
  one past that room is refused at load and reported as `sessions-cap-too-small`, with the cap that
  would hold it, on the environment's packages, in `/status` and in the log. A DuckLake catalog in
  Postgres is capped at 2 DuckDB sessions.
- **`GET /api/v0/status` gains `databases`**, one entry per physical database, its `connections`
  naming every environment and connection that reaches it (`{ environment, connection }`), and the
  `publisher_db_session*` metrics report sessions open, in use and waiting, wait time, exhaustions,
  logins, closes and the effective cap, labelled by the first connection that reached the database.

What to change on upgrade is in [docs/upgrading-to-0.25.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.25.md).

Size every database for its servers: cap × servers + build runners + headroom must stay under the
database's `max_connections` and the role's `CONNECTION LIMIT`.
