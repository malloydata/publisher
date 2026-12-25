---
section: authors
breaking: yes
situation: Hand-written DuckDB SQL that picks columns by a pattern, as in `SELECT * ~ 'x'`, `t.* ~ 'x'` or `* SIMILAR TO 'x'`
before: picks each column with `x` in any part of its name
after: picks only a column whose whole name matches, so columns can be missing, with no error from the query. If a model uses a missing column, the package does not load. In a version published before the upgrade, that source answers 409 `SOURCE_REFUSED` with `load-type-field-missing`. The load error says what to write. The 409 does not: it says only that a column is missing. A package gets a `duckdb-star-regex-match` warning for each use Publisher finds in its hand-written SQL
action: write `COLUMNS('x')`, which matches any part of a name on 0.29.x too, and publish a new version. `COLUMNS` picks from every table of the query, so for `t.*` in a query that reads several tables, use it in a subquery of `t` alone
check: Run `--check` on your packages and look for `duckdb-star-regex-match`. It also names `* !~ 'x'` and `* EXCLUDE (a) ~ 'x'`, which answer as before and change in a later release ([what to write](../../packages.md#columns-picked-by-a-pattern)). Search each `setupSQL` for `*` with `~` or `SIMILAR TO` after it, which the warning does not cover.
---
