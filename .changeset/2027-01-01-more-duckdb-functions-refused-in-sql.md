---
"@malloy-publisher/server": patch
---

More DuckDB functions are refused in raw SQL and in a model's SQL

On a DuckDB, DuckLake or MotherDuck connection, SQL may no longer call `histogram_values(...)`, `duckdb_table_sample(...)`, `checkpoint()`, `force_checkpoint()`, `sleep_ms(...)` or `pg_sleep(...)`, nor read `histogram(...)` as a table (`FROM histogram(...)`). This holds for the raw SQL routes, and for `.sql()`, `sql_number()` and its siblings in a model. The aggregate `histogram(x)` is unchanged, and so are columns and texts with any of these names: only the call is refused.

**A published version is checked again.** The first start on this release checks the SQL of every saved version once more. A version whose SQL calls one of these does not load: its queries answer 400, its stored tables are not served, and `loadErrors` in `GET /api/v0/status` names the package, the file and the name. Other packages are not affected.

**What to do.** Before you upgrade, search your models for calls of these functions, and publish each package that has one as a new version without it. For `FROM histogram(t, x)`, there is the aggregate, which is no drop-in: `SELECT histogram(x, [100, 200]) FROM t` counts by the upper bounds you give, and `histogram(x)` counts each value, both as one map in one row, not a row for each bin. The others have no replacement.

Also in 0.32.8.
