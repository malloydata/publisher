---
"@malloy-publisher/server": minor
---

A statement the rows it read refused answers 400, on Postgres and Snowflake

**[breaking] SQL the caller sent through a connection route that Postgres or Snowflake refuses over the rows it read now answers `400` with the database's message, where it answered `502 Upstream connection error.` (#1405).** That is a cast of a value the type does not take (`invalid input syntax for type integer: "n/a"`, Snowflake's `Numeric value 'n/a' is not recognized`), a division by zero, a number or a date out of range, a scalar subquery that returns more than one row, and, on Postgres, a statement too complex to run (SQLSTATE `22P02`, `22018`, `22012`, `22003`, `22007`, `22008`, `21000`, `54001`). A model that casts a text column fails this way once a row arrives that the cast refuses, as a dropped column does (#1403): only the model can fix it, and the `502` counted against a router's server-error budget. Postgres is read by its SQLSTATE, Snowflake by the `sqlState` snowflake-sdk carries. The routes are a connection's SQL query, temporary table, SQL source and table routes. The message can quote the value the cast refused, which the caller's own statement read; the access record keeps the generic `The database refused a value the statement read.` in its place, as it keeps a connection error's generic text.

Left as they were: Postgres `0A000` (feature not supported), which a server or role setting can cause on the caller's statement, and Snowflake's generic `42000` and `22000`.

**Who is affected:** a client or a router that matches the `502` for these statements, or retries them. **What to do:** treat the `400` as the statement's fault: fix the model or the SQL, and do not retry it. See [docs/upgrading-to-0.27.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.27.md).

## Upgrading

### API clients and hosts

| Situation | Before | After | What to do |
| --- | --- | --- | --- |
| SQL sent through a connection route (SQL query, temporary table, SQL source, table) that Postgres or Snowflake refuses over the rows it read: a bad cast, a division by zero, a number or date out of range, a scalar subquery with more than one row, a Postgres statement too complex to run (SQLSTATE `22P02`, `22018`, `22012`, `22003`, `22007`, `22008`, `21000`, `54001`) | `502` `Upstream connection error.` | **Breaking:** `400` with the database's message, which can quote the value a cast refused; the access record keeps the generic text (#1405). Postgres `0A000`, and Snowflake's `42000` and `22000`, are unchanged | Treat it as the statement's fault: fix the model or the SQL, and do not retry it |

### Check before you upgrade

- If a client or a router retries, or pages on, a connection route's `502` for SQL that Postgres or
  Snowflake refused over its data (a bad cast, a division by zero), expect a `400` instead (#1405).
