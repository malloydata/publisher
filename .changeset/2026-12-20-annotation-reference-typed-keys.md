---
"@malloy-publisher/server": patch
---

The annotation reference lists each key's value type, and no longer contradicts the load

`docs/annotation-reference.md` now lists, under each tag route (`#(materialize)`, `#(rollup)`, `#(extract)`, `#(index)`, `#(column)`, `#(dbmeta)`, `#(filter)` and `#@`), every key with the value it takes, whether it is required, which keys it is read only beside, and which keys a later check refuses. The list is generated from the route registry, and a spec now checks it against the readers, so the page can no longer drift from what a load accepts. Corrections: `#(rollup) storage=` fails the load as `storage-retired` (the page called it a destination name); `#(materialize) refresh=` takes `"full"` as well as `"incremental"`; `#(extract) lookback=` also takes a number, and its `merge_key=` one column; `#(index) refresh=` and `freshness.fallback=` fail the load (as `freshness-key-unknown` and `freshness-fallback-not-allowed`), which the page presented as accepted. Nothing a load accepts or refuses changed.
