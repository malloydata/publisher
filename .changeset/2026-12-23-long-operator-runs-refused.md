---
"@malloy-publisher/server": patch
---

SQL with more than 100 operators in a row is refused

Raw SQL that DuckDB reads may no longer hold more than 100 operator characters or block comments in a row with nothing between them. `sqlQuery` answers 400, and a package whose model holds such SQL in `duckdb.sql("…")` does not load. The message says to put a space between them. Text inside a string, a quoted name or a comment normally does not count, so a comment banner (`/******/`) is fine. 0.30.0, which runs a newer DuckDB, does not have this limit.
