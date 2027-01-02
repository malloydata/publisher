---
section: authors
breaking: no
situation: Coming from 0.32.7 or earlier: SQL on a DuckDB, DuckLake or MotherDuck connection that calls `histogram_values(...)`, `duckdb_table_sample(...)`, `checkpoint()`, `force_checkpoint()`, `sleep_ms(...)` or `pg_sleep(...)`, or reads `histogram(...)` as a table (`FROM histogram(...)`): through a raw SQL route, or in a model's `.sql()`, `sql_number()` or its siblings
before: up to 0.32.7 the call runs. From 0.32.8 it is refused
after: the call is refused. The first start checks the SQL of every saved version, and a version that makes such a call does not load: its queries answer 400, its stored tables are not served, and `loadErrors` in `GET /api/v0/status` names the package, the file and the name. The aggregate `histogram(x)`, and columns and texts with any of these names, are not affected
action: publish the package as a new version without the call. For `FROM histogram(t, x)`, there is the aggregate, which is no drop-in: `SELECT histogram(x, [100, 200]) FROM t` counts by the upper bounds you give, and `histogram(x)` counts each value, both as one map in one row, not a row for each bin. The others have no replacement
check: Before you upgrade, search your models for calls of `histogram_values`, `duckdb_table_sample`, `checkpoint`, `force_checkpoint`, `sleep_ms` and `pg_sleep` and for `FROM histogram(...)`, and run the new release with `--check` over your packages.
---
