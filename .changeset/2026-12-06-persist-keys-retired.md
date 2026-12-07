---
"@malloy-publisher/server": minor
---

`#@ persist` with a Publisher key fails the load; write the keys on `#(materialize)`

**[breaking] A `#@ persist` line that writes one of Publisher's keys fails the publish and the load (`persist-retired-key`).** This covers sources, views and named queries, and the keys are `name=`, `refresh=`, `freshness.window=`, `freshness.fallback=`, `watermark=`, `merge_key=`, `lookback=` and `queryMetadata.*`, whether written beside `persist` or inside `persist { … }`. The message gives the exact rewrite: `#@ persist name="orders_t" freshness.window="24h"` becomes `#(materialize) name="orders_t" freshness.window="24h"`. A bare `#@ persist`, Malloy's own directive, keeps working, and so does `#@ -persist`.

**What to do:** replace each such line with the `#(materialize)` line the message prints. `#(materialize)` on a view or a named query stores the same result with the same table and the same entity id, so a moved view or query rebuilds nothing.

**A moved source rebuilds once.** It keeps the same table name and the same rows, but gets a new entity id, because `#(materialize)` builds the source's columns from its query and `#@ persist` built the query as written. Until that rebuild runs, the source answers live. On a host, the next scheduled or instructed build rebuilds it. On a standalone server, run `malloy-pub materialize`. See `docs/materialization-migration.md`.
