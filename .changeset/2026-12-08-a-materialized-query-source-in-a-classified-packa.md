---
"@malloy-publisher/server": patch
---

A materialized query source in a classified package is served from its table

In a package that uses `#(classification)`, a `#(materialize)` source declared as a query (`x is base -> { … }`) built its table, but every query on it was answered live. The load warned `served-copy-not-served` with reason `classification_not_kept`, and a `classification-coverage` warning named the query's outputs (`total`, say) as unclassified, even though each takes its class from the field it reads. The source's serve verdict still said `serves`.

The served copy now reads each output's class through its query, as the rest of the load does, so the source is served from its table and neither warning appears. A source whose served copy declines every query on it is no longer reported as `serves`: its verdict lists the model in `notServedIn` with the reason, `classification_not_kept`, or `opted_out` when a source on its chain opts out with `#@ -persist`. See [docs/materialization.md](docs/materialization.md).
