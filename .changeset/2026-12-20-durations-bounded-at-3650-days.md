---
"@malloy-publisher/server": patch
---

A duration longer than 3650 days is refused at load

Every duration an annotation or `publisher.json` takes (`freshness.window=`, `freshness.max=`, `lookback=`, on `#(materialize)`, `#(rollup)`, `#(extract)` and `#(index)`) is now at most 3650 days. A longer one, such as `freshness.window="20000000w"`, loaded and later failed the table's freshness status with an internal error once a table was bound; it now fails the load with the route's own `-invalid` code (`materialize-invalid`, `rollup-invalid`, `extract-invalid`, `index-invalid`, or a 400 for `publisher.json`), saying it is longer than 3650 days. A package that declares a longer duration and loaded on 0.28.1 (one that never crashed, such as `freshness.max="9999d"`) now fails its load too: write 3650d or less. A `#(materialize)` `lookback=` keeps its own 365-day limit. The freshness status paths also leave a due or expiry time past what a date can hold unreported instead of failing. See `docs/freshness.md` §2.1.
