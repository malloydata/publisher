---
section: authors
breaking: no
situation: `approx_count_distinct()` in hand-written DuckDB SQL
before: DuckDB 1.5's estimate
after: different estimates for the same data
action: none, unless a test or an alert compares with an exact earlier number; use `count(DISTINCT x)` where you need the exact count
---
