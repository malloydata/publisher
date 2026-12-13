---
"@malloy-publisher/server": minor
---

Freshness v1, refresh and status: a schedule in either scope, skipped refreshes when stored inputs have not changed, a live-source index re-read on its window, and freshness status on each stored table

- **A package schedule no longer requires `"scope": "version"`.** A schedule beside `freshness.fallback` or `freshness.max` with no window is allowed; under a schedule `freshness.max` has no default bound. A schedule beside a freshness window is still refused.
- **A table built only from the package's own stored tables is skipped when it comes due and none of them has new data**, on a window or a scheduled fire, and rebuilt when one next advances. Its age keeps counting from the data it holds.
- **A value index re-reads a dimension over a live source on its `#(index) freshness.window`, else the package default window, else the package schedule, else every 24 hours** (a default for indexes only). The first request after a read is due rebuilds the index behind the one answering, re-reading only what is due.
- **Status reports each stored table's freshness:** `freshnessWindow`, `freshnessOrigin`, `freshnessState`, `nextDueAt` and `lastSkipReason` on serve verdicts and materialization summary items. The names are pending sign-off.

See [upgrading to 0.26](docs/upgrading-to-0.26.md) and [freshness](docs/freshness.md).
