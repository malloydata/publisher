---
section: authors
breaking: no
situation: Division by zero on a DuckDB source, with Malloy's own `%`, or with `//`, `%`, `mod()` or `divide()` in hand-written SQL
before: the answer is null for that row
after: still null, although DuckDB 2.0.1 fails the query by default. In a later release the whole query fails. Until then a package gets a `duckdb-division-by-zero` warning for each such division Publisher finds in its hand-written SQL, unless the right side cannot be zero, and still loads
action: write `nullif(d, 0)` for the right side now, as in `x % nullif(d, 0)`, which gives null on every release
check: Run `--check` on your packages and look for `duckdb-division-by-zero`. It does not cover Malloy's own `%` or `setupSQL`: search your models, saved queries and reports on DuckDB sources for `%`, and each `setupSQL` for `//`, `%`, `mod(` and `divide(`.
---
