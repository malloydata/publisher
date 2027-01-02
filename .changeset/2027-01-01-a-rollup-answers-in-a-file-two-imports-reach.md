---
"@malloy-publisher/server": patch
---

A `#(rollup)` rollup whose source has a view that the rollup cannot hold now answers a query in a file that also imports a second file, when that second file reads another source of the rollup's file. Before, such a query was answered live, with the same rows, also under `freshness.fallback="refuse"`.
