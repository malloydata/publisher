---
"@malloy-publisher/server": minor
---

`#@ persist` with a Publisher key fails on a view or named query, and warns on a source; write the keys on `#(materialize)`

**[breaking] A `#@ persist` line on a view or a named query that writes one of Publisher's keys fails the publish and the load (`persist-retired-key`).** The keys are `name=`, `refresh=`, `freshness.window=`, `freshness.fallback=`, `watermark=`, `merge_key=`, `lookback=` and `query_metadata.*`, whether written beside `persist` or inside `persist { … }`. The message gives the exact rewrite: `#@ persist name="by_carrier"` becomes `#(materialize) name="by_carrier"`. `#(materialize)` on a view or a named query stores the same result under the same table and the same entity id, so a moved view or query rebuilds nothing.

**[deprecation] On a source, the same line warns `deprecated-persist-keys` (severity `warn`) and fails the load in the next release.** The source still builds and serves as written. The warning carries the `#(materialize)` rewrite. A bare `#@ persist`, Malloy's own directive, keeps working everywhere, and so does `#@ -persist`.

**What to do:** replace each such line with the `#(materialize)` line its message prints. **A source moved to `#(materialize)` rebuilds once.** It keeps the same table name and the same rows, but gets a new entity id, because `#(materialize)` builds the source's columns from its query while `#@ persist` built the query as written. Until that rebuild runs, the source answers live. On a host, the next scheduled or instructed build rebuilds it; on a standalone server, run `malloy-pub materialize`. See `docs/materialization-migration.md`.
