---
"@malloy-publisher/server": minor
---

A Snowflake syntax error or invalid identifier answers 400

**[breaking] SQL the caller sent through a connection route that Snowflake could not compile because of the statement itself now answers `400` with Snowflake's message, where it answered `502 Upstream connection error.` (#2663).** That is a syntax error (`001003`, `SQL compilation error: syntax error line 1 at position 9 unexpected 'FORM'.`) and an invalid identifier (`000904`, a column the statement names that does not exist). Snowflake answers SQLSTATE `42000` for every compilation error, a session with no current database included, so these two are read by Snowflake's own error code, which snowflake-sdk carries as `code`; every other `42000` stays a `502`. `002003`, does not exist or not authorized, never answers `400`: it answers `404 TABLE_NOT_FOUND`, or `502` for the connection's own database or schema, as before. The routes are a connection's SQL query, temporary table, SQL source and table routes.

**Who is affected:** a client or a router that matches the `502` for these statements, or retries them. **What to do:** treat the `400` as the statement's fault: fix the model or the SQL, and do not retry it. See [docs/upgrading-to-0.29.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.29.md).
