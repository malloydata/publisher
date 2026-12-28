---
"@malloy-publisher/server": minor
---

A published version with SQL that its managed connection does not allow loads, and refuses only what reaches that SQL

A published version that reads a table, or holds SQL, that its `managed` DuckLake connection does not allow as it is set up now loads. Each query and each build that reaches it is refused with 409 `SOURCE_REFUSED`, finding `load-table-unreadable`; in most cases the other queries answer. That covers a table outside what the connection's settings let a package read, `AT (…)`, a file named by its path, a table function such as `read_csv`, `DESCRIBE`, `SHOW` or `SUMMARIZE`, and a minus directly before an argument in raw SQL, such as `sql_number("${a}-${b}")`. In most cases the whole package did not load before. A new publish is refused, as before.

**Migration:** look for these refusals in the answers of queries, and no longer only for a package that did not load. To cure one, change the connection's settings back if they were changed by mistake, or take the read out of the model and publish a new version. For a minus, put a space after it, or the argument in brackets.
