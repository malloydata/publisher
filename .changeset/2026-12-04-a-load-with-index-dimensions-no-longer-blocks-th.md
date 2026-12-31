---
"@malloy-publisher/server": patch
---

A load with `#(index)` dimensions no longer blocks the main thread

0.18.11 added `BuildPlan.indexes` (#2190), and computed it on the server's main thread after every package load: each indexed source's compiled model was walked three times, and every persisted source it reached was compiled to SQL there, in one synchronous run. A package with many indexed dimensions (four on each of 144 sources, as fleet-generated packages carry) spent about 200 ms of each load on it, and `/status` and every other request waited behind it: under a storm of concurrent loads of such packages, main-thread CPU per load rose by about half and `/status` p90 five- to six-fold, though its median did not move. The reach is now computed in the load worker, once per indexed source, and the main thread only matches it against the plan in force; main-thread CPU per load and event-loop blocking are back to 0.18.10's. A load whose plan the main thread derives itself walks there, one source per task.

Some entries change, in a package whose build plan stores nothing (no source planned, refused, skipped or omitted, and no rollup): no source is walked there, so an index that was `null` only because of a `compose()` source, the walk's depth limit or a source on the reach that did not resolve (`composite`, `depth_limit`, `unresolved_source`) is now `[]`, and `publisher_index_upstreams_unknown_total` no longer counts those three reasons for such a package. No run can change such an index, so a host re-embeds it never rather than after every run. An index whose fingerprint compile recorded no lookups, or whose own source did not resolve (`unresolved_root`), is still `null`, and every entry of a package that stores anything is unchanged.

`servedCopyStale` also no longer builds a package's snapshot for a model whose served copy never compiled, which every freshly loaded model's has not (#2194).
