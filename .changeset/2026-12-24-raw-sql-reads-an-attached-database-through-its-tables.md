---
"@malloy-publisher/server": patch
---

Raw SQL on a DuckDB connection reads an attached database through its tables only

**[breaking] A package whose model calls one of the functions below in raw SQL no longer loads.** Before you upgrade a server, run `--check --config <file>` with the new version: it names each package, file and function. The load error names the file and the function too.

On a DuckDB, DuckLake or MotherDuck connection, raw SQL can no longer call the functions that an attached database's DuckDB extension adds: any function whose name starts with `bigquery_`, `snowflake_`, `mysql_`, `mssql_`, `md_`, `__md_` or `motherduck_`, and `sqlite_query`, `get_md_token` and `print_md_token`. `json_serialize_plan` and `try_bind` are refused too. `postgres_query` already was. A table, column or attached database whose name starts that way still reads.

Raw SQL you send (`sqlQuery`, `/compile`) that calls one answers with an error: "raw SQL on it may not name 'bigquery_query'", with the function you called.

**What to do:** query the attached database's tables instead, for example `SELECT … FROM my_bigquery.my_dataset.my_table`. For SQL that only the database itself can run, create a view there and query the view, or give the package a connection of that database's own type.
