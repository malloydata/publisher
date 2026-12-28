---
section: authors
breaking: yes
situation: A version that is already published reads a table, or holds SQL, that its `managed` DuckLake connection does not allow as it is set up now: a table outside what the connection's settings let a package read, a table read at an earlier version (`AT (…)`), a file named by its path, a table function such as `read_csv`, or `DESCRIBE`, `SHOW` or `SUMMARIZE`
before: the package does not load. Where it declares an `#(extract)` into that connection, a package that has such SQL only in an expression, such as `sql_number()`, loads, and a query that reaches it answers 400
after: the package loads, and each query and each build that reads it live is refused with 409 `SOURCE_REFUSED`, finding `load-table-unreadable`. On a connection that the package declares an `#(extract)` into, that is so for a table in a schema the settings do not allow; the rest answers 400 when the query runs. In most cases the other queries answer; text that belongs to no one source, such as a given's default, refuses every query of its file. A text that Publisher allows on no DuckDB connection still fails the version. A new publish is refused with 400, as before
action: change the connection's settings back if they were changed by mistake. Otherwise take the read out of the model, or read a table that the settings allow, and publish a new version
check: Look in `GET /status` for packages on a `managed` connection that did not load on 0.30.x. They load now, so ask for the refusals of their queries instead. Look also for queries that answer 400 in a package that declares an `#(extract)` into such a connection.
---
