---
section: authors
breaking: no
situation: A lambda written with an arrow, `x -> x + 1`, in hand-written DuckDB SQL
before: accepted
after: still accepted, although DuckDB 2.0.1 refuses it by default. A later release refuses it. Until then a package gets a `duckdb-arrow-lambda` warning for each use Publisher finds in its hand-written SQL, and still loads
action: write `lambda x: x + 1` now, which works on 0.29.x too
check: Run `--check` on your packages and look for `duckdb-arrow-lambda`. Search each `setupSQL` for `->`, which the warning does not cover. The same arrow also reads a field of a JSON value (`j -> 'a'`), which does not change.
---
