---
section: authors
breaking: yes
situation: Raw SQL on a DuckDB, DuckLake or MotherDuck connection (`sqlQuery`, `.sql()`, `sql_number()` and its siblings) that calls one of these functions: `bigquery_…`, `snowflake_…`, `mysql_…`, `mssql_…`, `md_…`, `__md_…` or `motherduck_…`, or `sqlite_query`, `get_md_token`, `print_md_token`, `json_serialize_plan` or `try_bind`
before: accepted up to 0.29.5; 0.29.6 already refuses them, with the same errors
after: a package whose model calls one does not load, and the error names the file and the function; raw SQL you send answers an error that says it may not name the function. A table, column or attached database whose name starts that way still reads
action: query the attached database's tables; for SQL only that database can run, create a view there and query it, or use a connection of that database's own type
check: Run 0.30.0's `--check --config <file>`: for raw SQL that calls a refused function, it names each package, file and function.
---
