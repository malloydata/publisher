---
"@malloy-publisher/server": patch
---

A Snowflake stored source's upstream columns are read by plain equality, and a source refused for an unread upstream says why

The plan reads the columns of each table a `#(materialize)` or `#(rollup)` source reads from its warehouse's `information_schema`. On Snowflake it matched names with `lower(table_name) = lower('…')`, which Snowflake cannot narrow the read on, so it scanned every column of the database, and on a large database the read timed out or was refused, and every such source was refused at plan as `upstream_unread`. Snowflake's read now matches each part as Snowflake folds the name, by plain equality. The `upstream_unread` refusal now names each table's catalog error, the read's log line carries it, and the plan logs the refusal (finding code `upstream_unread`).
