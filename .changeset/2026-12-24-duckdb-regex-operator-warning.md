---
"@malloy-publisher/server": patch
---

A package's hand-written DuckDB SQL that uses `~` or `!~` gets a warning

DuckDB 2 matches any part of the text with `~`, where DuckDB 1.5 matched the whole text, so a filter written with it can return more rows with no error (`!~`, fewer). A package now gets a `duckdb-regex-partial-match` warning for each use Publisher finds in its `.sql()` and `sql_*` text, with the file, line and column. For the old meaning use `regexp_full_match(text, pattern)`; to keep a partial match and silence the warning use `regexp_matches(text, pattern)`. Nothing is refused and no answer changes. A connection's `setupSQL` is not checked.
