---
section: authors
breaking: no
situation: `~` or `!~` in hand-written DuckDB SQL
before: `~` matches the whole text, with no warning
after: `~` still matches the whole text, although DuckDB 2.0.1 matches any part of it by default. In a later release it matches any part. Until then a package gets a `duckdb-regex-partial-match` warning for each use Publisher finds in its hand-written SQL, and still loads
action: write what you mean now: `regexp_full_match(text, pattern)` for the whole text (with `NOT` before it for `!~`), or `regexp_matches(text, pattern)` for any part. Either one removes the warning
check: Run `--check` on your packages and look for `duckdb-regex-partial-match`. Search each `setupSQL` for `~`, which the warning does not cover.
---
