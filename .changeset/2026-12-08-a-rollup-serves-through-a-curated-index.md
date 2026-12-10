---
"@malloy-publisher/server": patch
---

A rollup is used for a query through a curated index.malloy that publishes only an extension of its base

A `#(rollup)` on `t2` was never used for a query through an `index.malloy` that publishes only `t3 is t2 extend { … }`, declared in another file. The query was answered live, and its path report said nothing was considered. The index never names `t2`, and Publisher looked for a rollup only among the sources the queried model names. Now Publisher follows `t3`'s extends across files to `t2`, so the query is answered from the rollup. Gates and row filters are proven as for a query on `t2` itself.

The serve verdict now uses the same rule, so it says `serves` exactly when such a query can be answered from the rollup. A rollup that only reaches the published surface as the input of a query-shaped source (`source: by_region is t2 -> { … }`) now reads `live`, reason `unreachable`. Before, its verdict said `serves`, although no query was answered from it.

A source that narrows the base with `include { … }` is followed the same way, so it reads the rollup through such an index too. See [docs/preaggregation.md](docs/preaggregation.md#rollup-materialization-v2-behind-publisher_materialize).
