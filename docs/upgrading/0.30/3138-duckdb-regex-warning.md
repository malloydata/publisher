---
section: authors
breaking: no
situation: `~` or `!~` in a package's hand-written DuckDB SQL (`.sql()`, `sql_boolean(…)`)
before: no warning, and DuckDB 1.5 matches the whole text
after: the package gets a `duckdb-regex-partial-match` warning for each use Publisher finds, with its file, line and column; it still loads
action: use `regexp_full_match(text, pattern)` for the old meaning, or `regexp_matches(text, pattern)` to keep a partial match; either one removes the warning
check: Run `--check` on your packages and look for `duckdb-regex-partial-match`.
---
