---
"@malloy-publisher/server": patch
---

Table metadata routes quote the table path

**[fix] A table read (`GET …/connections/{conn}/schemas/{schema}/tables/{table}`, with or without `include=collations`, the package-scoped and legacy `/projects` forms, and `search_database_schema`) now reads the table path as a dotted list of names, each quoted in the connection's dialect, as the `stats` route already did.** A name with a space or other character that needs quoting, such as the `main.Odd Name` a table listing returns, is now found. Text that is not a name is read as part of one, so it answers 404, and a path that does not parse (an unclosed quote, an empty part) answers 400. Ordinary names, quoted names and DuckDB file names such as `orders.csv` read as before, and the answer names the table as it was requested. BigQuery, which reads a table through its API, and `publisher` proxy connections, whose remote reads the path, are unchanged.

A `publisher` connection hands the table path to the Publisher it proxies to, which reads and quotes it there, so upgrade those remote Publishers along with this one. A DuckLake connection now places a quoted one- or two-part path under its catalog as it does an unquoted one.
