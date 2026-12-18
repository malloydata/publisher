---
"@malloy-publisher/server": minor
---

A database session's own setup that fails answers 502, whatever its SQLSTATE

**[breaking] A failure in the setup a database session runs before the caller's statement now always answers `502 Upstream connection error.`, on a connection's SQL query, temporary table, SQL source and table routes (#2664).** Until now one carrying a SQLSTATE the caller's own statement can also raise was answered `400` with the database's message, as the statement's fault. On Postgres that setup is Malloy's time zone, Publisher's statement timeout and its lane settings, so it happens on a server that refuses one of them: an unrecognized setting is `42704`, which answered `400`. A DuckDB connection's setup, its author-written `setupSQL` included, is marked the same way, ahead of any statement classification for DuckDB. SQL Server is not: Malloy sends its `setupSQL` in the same batch as the statement. A statement that fails on its own is unchanged.

**Who is affected:** a client or a router that matched the `400` for such a failure and stopped retrying, or treated it as the caller's fault. **What to do:** treat the `502` as the connection's fault: fix the connection or the server it reaches. See [docs/upgrading-to-0.27.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.27.md).
