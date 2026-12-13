---
"@malloy-publisher/server": minor
---

A disconnect or a timeout cancels the running statement, and never answers a late 200

A query whose caller goes away, or whose `PUBLISHER_QUERY_TIMEOUT_MS` fires, is now cancelled
wherever the driver allows: a DuckDB statement is interrupted on its own connection (it used to run
to its end, holding the connection), and the raw SQL routes `sqlQuery`, `sqlSource` and
`sqlTemporaryTable` now pass the disconnect through as the model query route already did.

**[breaking] Two answers change.** A timed-out query whose driver finished the statement anyway (DuckDB, Postgres,
MySQL, Trino; on the model routes, and on raw `sqlQuery` over MySQL and Trino) used to answer `200`
with its rows after the deadline; it now answers `504`. On Postgres, MySQL and Trino that statement
may still have completed (a Postgres cancel can arrive after it committed), so a raw write answered `504` may have been applied. A query
whose client left is recorded as `cancelled` (`499`) in the access record even when the statement
finished. `sqlSource` is now held to `PUBLISHER_QUERY_TIMEOUT_MS` like the other query routes.

The new counter `publisher_query_cancelled_total{reason,surface,dialect,cancelled_at_driver}` counts
each cancellation and whether the database was told to stop. Snowflake, BigQuery, Databricks and SQL
Server cancel at the driver; Postgres cancels through the session broker (#2461); MySQL and Trino
run the statement to its end, and need a cancel upstream. See [docs/configuration.md](https://github.com/malloydata/publisher/blob/main/docs/configuration.md#cancelling-a-running-query) and
[docs/upgrading-to-0.25.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.25.md).
