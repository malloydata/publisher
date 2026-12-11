---
"@malloy-publisher/server": patch
---

SQL Server sessions: one budget per database, reset between callers, with lanes and a login rate

Every session Publisher opens on a SQL Server database now comes from the session broker that
Postgres connections use, instead of the SQL Server driver's own pool. See
[docs/connections.md](docs/connections.md#sql-server-type-sqlserver) and
[docs/database-sessions.md](docs/database-sessions.md).

What changes for an operator:

- **SQL Server connections share one cap per database.** The driver's pool held up to 4 sessions
  per connection; now every connection and environment that names one database (server, port or
  instance name, and database) shares `sessions.perDatabase` (default 5). Three connections to one
  database that could hold 12 sessions now share 5. A connection's `sessionLimit` lowers it.
  Statements beyond the cap wait up to `sessions.waitMs` (10 s), then fail with `503
  CONNECTION_POOL_EXHAUSTED` and a `Retry-After`.
- **Sessions are reset between callers.** The driver's pool handed a session on as the last
  caller left it; a session is now reset with `sp_reset_connection` (an open transaction rolled
  back, temporary tables dropped, session settings restored) before the next caller gets it.
- **Lanes, logins and refusals as for Postgres.** Catalog reads, connection tests and queries are
  admitted by lane; logins go through the token bucket of 5 a second per database; a login refused
  for lack of room (17809, or Azure SQL's 10928, 10929 or 10936) lowers the database's cap until
  logins succeed again. The driver no longer retries such a login itself.
- **Each lent session carries its lane's settings:** a request timeout
  (`sessions.queryStatementTimeoutMs` for a query, `sessions.metadataStatementTimeoutMs` for a
  catalog read), after which the batch is cancelled on the server; `SET LOCK_TIMEOUT 5000` for a
  catalog read; and `CONTEXT_INFO` naming the lane and path. Sessions log in with the program name
  `malloy-publisher`, where the driver's was `node-mssql`. A cancelled statement's session is closed.
- **`GET /api/v0/status` `databases` and the `publisher_db_session*` metrics** report SQL Server
  databases too.
