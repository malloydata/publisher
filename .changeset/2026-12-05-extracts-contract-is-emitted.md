---
"@malloy-publisher/server": minor
---

The extracts contract is served, and two retired values are deleted

**[feature] Every extract surface in the API specs is now served.** The specs no longer mark the extract components, codes and routes as "in development; not yet emitted by any release": the build plan's `extract` block, the build instruction's and the manifest entry's `extract`, `/status` `extracts`, the finding codes, the path report's `extract` kind, the `EXTRACT_*` 409 and 400 reasons, `describe-extract`, and `drop-storage-materialized-table`. See [docs/extracts.md](https://github.com/malloydata/publisher/blob/main/docs/extracts.md).

**[breaking] `RefusedSource.tier` no longer lists `colocated`.** No release has produced it since `database` replaced it, and no client reads it. `ServeVerdict.tier` still accepts it as retained.

**[change] `publisher_materialization_drop_tables_total{occasion}` no longer has the value `delete`.** Nothing produced it. A caller's drop, through either drop route, is `caller`; Publisher's own is `reclaim`.

**Who is affected:** a client generated from the spec that matches `colocated` on `RefusedSource.tier`, and a dashboard that selects `occasion="delete"`. **What to do:** drop those matches.
