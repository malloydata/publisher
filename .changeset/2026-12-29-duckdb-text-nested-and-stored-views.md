---
"@malloy-publisher/server": patch
---

More queries over a DuckDB database that uses `COLLATE` read live data

Over such a database, a query that compares text reads live data and not a stored table. There, a stored view, a stored named query and a stored source whose own query groups, filters or sorts by text count as comparing text, as does text inside a record, a list or a map. Publisher does not read SQL that an author wrote (`.sql()`), a database view's or a generated column's, so every query over an author's SQL, a view or a table with a generated column counts as comparing text there, totals included. Other queries that compare no text, and every query over a database without a `COLLATE`, use their stored tables as before. Publisher looks for a `COLLATE` when it loads a package's stored tables: until that check has finished, or when it failed, any query over a DuckDB database may read live data. In a package that declares an extract, Publisher makes that check of a managed database with its own statements, on the managed connection and on the storage destination's session: where it finds no `COLLATE` and no default collation, a query over that database uses its stored tables, one that compares text included.
