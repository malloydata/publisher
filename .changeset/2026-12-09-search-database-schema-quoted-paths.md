---
"@malloy-publisher/server": patch
---

`search_database_schema` gives a `source:` line for a table whose name needs quoting

**[fix] A table named `Order Items`, `my-table` or `2024_sales` gets a `malloySource`.** The line was omitted, with a warning, for any path that was not a plain identifier path on every dialect. It is now built for the connection's own dialect: the path as listed when the dialect accepts it, otherwise each segment quoted for the dialect (`table('"public"."my-table"')` on Postgres, `` table('`sales`.`Order Items`') `` on BigQuery), checked with Malloy's own table-path validation. `tablePath` is unchanged. A path the dialect cannot take even quoted (a DuckDB file path with a space, say) still gets none, with the warning. **What to do:** nothing.
