---
"@malloy-publisher/server": minor
---

`freshness.fallback="fail"` refuses a query that reads a table past its window, instead of answering it live

**[breaking] A query whose answer reads a stored table past its `freshness.window`, where the table's source declares `freshness.fallback="fail"`, now answers 409 with `reason: STALE_TABLE_REFUSED`.** It is run neither against the stale table nor live, and the same query succeeds once a build refreshes the table. Until now `fail` answered such a query live, exactly as `live` does, although the API specs said it fails the query. The table stays the one the query routes to, so a query goes where it would go were the table fresh, and one that would not read the table even then is answered as before. This covers every mechanism: `#@ persist`, `#(materialize)` and `#(rollup)`. Over MCP, `execute_query` returns the same reason, with advice not to rewrite the query. A table's serve verdict past its window stays `live` with reason `stale`, and a query that does not read it names it `STALE` in its path report, as under `live`.

`live` (the default) and `stale_ok` behave as before: past the window, `live` answers live and `stale_ok` reads the stale table. Inside the window every fallback reads the table. A stored read that fails at run time still answers live only under `live`; under `fail` the error is returned, as before.

**What to do:** a package that declares `freshness.fallback="fail"` and relied on its queries answering live past the window should declare `freshness.fallback="live"` (or no fallback) instead. See `docs/materialization.md`.
