---
"@malloy-publisher/server": minor
---

SQL Server sessions: one budget per database, reset between callers, with lanes and a login rate

Every session Publisher opens on a SQL Server database now comes from the session broker that
Postgres connections use, instead of the SQL Server driver's own pool. See
[docs/connections.md](docs/connections.md#sql-server-type-sqlserver) and the
[0.25 upgrading guide](docs/upgrading-to-0.25.md#sql-server-sessions-2468).

**Before upgrading:** find SQL Server databases that several connections or environments reach,
which now share `sessions.perDatabase` (default 5) where each connection had up to 4. Raise it if a
database needs more, keeping the caps of every database on an instance, summed over every
Publisher process, under the instance's `user connections`. Name the database in every connection
(one that omits it is counted apart), and update any Resource Governor classifier, logon trigger or
monitoring that matches the program name `node-mssql`.

What changes for an operator:

- **[breaking] SQL Server connections share one cap per database.** The driver's pool held up to 4 sessions
  per connection; now every connection and environment that names one database (the server, then
  the instance name when one is set or else the port, then the database name, folded to lower case)
  shares `sessions.perDatabase` (default 5). A named instance and its port count as two databases,
  so name it one way. Three connections to one
  database that could hold 12 sessions now share 5. A connection's `sessionLimit` lowers it.
  Statements beyond the cap wait up to `sessions.waitMs` (10 s), then fail with `503
  CONNECTION_POOL_EXHAUSTED` and a `Retry-After`.
- **Sessions are reset between callers.** The driver's pool handed a session on as the last
  caller left it; a session is now reset with `sp_reset_connection` (an open transaction rolled
  back, temporary tables dropped, session settings restored) before the next caller gets it. A
  session whose reset fails (one left inside `EXECUTE AS`) is closed instead.
- **Lanes, logins and refusals as for Postgres.** Catalog reads, connection tests and queries are
  admitted by lane; logins go through the token bucket of 5 a second per database; a login refused
  for lack of room (17809, or Azure SQL's 10928, 10929 or 10936) lowers the database's cap until
  logins succeed again. SQL Server 2022 answers 17809 by hanging up during the login, so a hang-up
  during a later login, a failover's included, opens the breaker too. The driver still retries a
  transient login itself (three times, half a second apart), and an Azure SQL database being moved,
  throttled or not available (40197, 40501, 40613) now answers as unreachable (502), not as rejected
  credentials (424).
- **Each lent session carries its lane's settings:** a statement timeout
  (`sessions.queryStatementTimeoutMs` for a query, `sessions.metadataStatementTimeoutMs` for a
  catalog read, `sessions.buildStatementTimeoutMs` for an extract's read), which Publisher keeps on
  the wall clock for the whole statement, rows streaming or reader paused: at it the statement fails
  `ETIMEOUT`, is cancelled on the server and its session is closed, and a query answers `504` as a
  timeout, as Postgres's statement timeout does. A connection's own `requestTimeoutMs` wins when it
  is lower; one that sets none is no longer held to the connector's 10 min default, so a query may
  run to the `timeoutMs` it asked for, up to `query.maxTimeoutMs`. A catalog read also gets `SET LOCK_TIMEOUT 5000`, sent again after the connection's
  `setupSQL`; and `CONTEXT_INFO` names the lane and path. A cancelled statement's session is closed.
- **The program name changes.** Sessions log in as `malloy-publisher` (`APP_NAME()`, `program_name`)
  where the driver's was `node-mssql`, unless the connection sets an `applicationName`. A Resource
  Governor classifier, a logon trigger or monitoring that matches on the old name needs updating.
- **`pooler: "transaction"` is ignored** for SQL Server, with a warning: there is no transaction-mode
  pooler for it, and its sessions are reused and lent with their lane's settings.
- **`GET /api/v0/status` `databases` and the `publisher_db_session*` metrics** report SQL Server
  databases too, each from its environment's load, before any statement, naming every
  `{ environment, connection }` that reaches it; a `sessionLimit` is in force from the start.
