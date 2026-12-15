---
"@malloy-publisher/server": patch
---

A refused `#(materialize)` view or named query warns under its own code, naming the view or query

A view or named query declared with `#(materialize)` and refused at load warned `persist-view-not-built` or `persist-query-not-built`. Examples of a refusal: a BigQuery `name=` with no dataset, an `@env.` reference, a gate on the source it reads, or a connection that cannot hold a table. The message named the generated build source (`tq__v1__view`, `q1__query`) and gave the fix "in place of a `#@ persist` line". Found in dev testing.

It now warns `materialize-view-not-built` or `materialize-query-not-built`, as [docs/materialization.md](docs/materialization.md) documents. The message names the author's object, "view 'v1' of source 'tq'" or "query 'q1'", and gives the fix in the spelling the author wrote. A view or query declared with `#@ persist` keeps its `persist-view-not-built` / `persist-query-not-built` code and wording.

**What to do:** if you match the old `persist-view-not-built` or `persist-query-not-built` code for a `#(materialize)` view or query, match `materialize-view-not-built` or `materialize-query-not-built` instead.

**[feature] The build plan names a persisted view's or named query's author-facing name.** A `PersistSourcePlan` entry that is a view's or named query's generated build source (`tq__v1__view`, `q1__query`) now carries `authorName`: `tq -> v1` for a view and `q1` for a query, under either spelling, so a host can show the name the author wrote. It is absent for every other entry. This is additive.

**[feature] The build plan names a rollup's table as its author wrote it.** A rollup's `PersistSourcePlan` entry now carries `authorTableName`: the `#(rollup) name=` exactly as written (`analytics.orders_by_day`), so a host may name the rollup's table after the author's name. It is absent when the `#(rollup)` writes no `name=`, and on every entry that is not a rollup's. The entry's `name` is unchanged. This is additive.

**[fix] A stored table over an extract's reader is refused as `extract_reader_stored` in two more shapes.**
- A `#(materialize)` view over a reader, or inside one, is now refused this way, as the same `#@ persist` view already was. Before, it was refused as `upstream_unread`.
- A stored query or source that calls an `#(extract)` view target at its head (`query: mq is s -> v`) is now refused this way too, naming `s -> v` as the read.
