---
"@malloy-publisher/server": patch
---

A named query in an importing file reads the rollup it is answerable from

**[fix] A named query declared in a file that imports a source with a `#(rollup)` now reads the rollup.** Before, `run: q` and `queryName: q` answered live, reported as `NOT_BUILT`, while an ad-hoc query over the same source read the rollup. When another declaration in the query's file reads a column the rollup does not keep, the query still answers live, with live's rows.
