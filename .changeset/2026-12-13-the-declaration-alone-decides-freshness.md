---
"@malloy-publisher/server": minor
---

The declaration alone decides a stored table's freshness; a host's manifest no longer overrides it

**[breaking] A build manifest entry's `freshnessWindowSeconds` and `freshnessFallback` are ignored.** A stored table (`#(materialize)`, `#@ persist`, a rollup, a persisted view or query, an extract) is held to its declaration's `freshness.window`, `freshness.fallback` and `freshness.max` alone, resolved as the build plan reports them under `freshness` (and `freshnessMaxSeconds`), whoever built it. A manifest entry carries the table's `dataAsOf` and nothing else about its freshness. Before, a manifest a host bound decided a table's window and fallback whatever the model declared. A window or fallback a host still sends is neither read nor refused: a manifest whose entry carries `freshnessFallback: "fail"`, or a `freshnessWindowSeconds` that is not a positive whole number, now binds, where 0.24.x refused it with 422. Both fields stay in the v0 schema, marked deprecated. **What to do:** declare the window and fallback each table should have in the model (`freshness.window=`, `freshness.fallback=`, or the model file's or `publisher.json`'s defaults); a host stops sending the two fields.

**[breaking] A run writes only `dataAsOf`.** The manifest a run commits, standalone or a host's, no longer carries `freshnessWindowSeconds` or `freshnessFallback`, which a standalone run used to stamp from the declarations. **What to do:** a client that read a table's window or fallback from a run's manifest reads the build plan's `freshness` instead. Rolling back: a 0.24.x server that binds a manifest a 0.25.0 run wrote reads its tables as never stale; rebuild under 0.24.x.

`ManifestEntry.freshnessMaxSeconds`, the host's tighten-only max added earlier in 0.25.0, is removed before release, with the tighten-only rule for a host's `refuse`: no manifest field tightens or loosens a declared bound or fallback.
