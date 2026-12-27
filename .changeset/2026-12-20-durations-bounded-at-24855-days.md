---
"@malloy-publisher/server": patch
---

A duration longer than 24855 days is refused at load

Every duration an annotation or `publisher.json` takes (`freshness.window=`, `freshness.max=`, `lookback=`, on `#(materialize)`, `#(rollup)`, `#(extract)` and `#(index)`) is now at most 24855 days (about 68 years, the most whole days a 32-bit count of seconds holds). A longer one, such as `freshness.window="20000000w"`, loaded and later failed the table's freshness status with an internal error once a table was bound; it now fails the load with the route's own `-invalid` code (`materialize-invalid`, `rollup-invalid`, `extract-invalid`, `index-invalid`, or a 400 for `publisher.json`), saying it is longer than 24855 days. Every duration up to 24855 days loads as on 0.28.1; a package declaring a longer one that loaded on 0.28.1 now fails its load: write 24855d or less. A `#(materialize)` `lookback=` keeps its own 365-day limit. The freshness status paths also leave a due or expiry time past what a date can hold unreported instead of failing. A tighter bound may come in a minor release. See `docs/freshness.md` §2.1.
