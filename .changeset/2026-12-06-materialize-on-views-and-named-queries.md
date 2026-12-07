---
"@malloy-publisher/server": patch
---

`#(materialize)` stores a view's or a named query's result, as `#@ persist` does there

**[feature] `#(materialize)` on a view or a top-level `query:` declares a stored result.** It is planned, built, keyed, served and refused exactly as `#@ persist` in the same place: what a note does is decided by where it sits, not by which route spells it. It reads `name=`, `freshness.window=`, `freshness.fallback=` and `query_metadata.*`. Findings carry their own codes: `materialize-view-invalid`, `materialize-view-unparseable` and `materialize-query-invalid`, `materialize-query-unparseable`, which fail the load, and `materialize-view-not-built`, `materialize-query-not-built`, severity `warn`. `inline=`, an incremental key, and `#(materialize)` beside `#@ persist` on the same view or query fail the load. `storage=` there fails the load as `materialize-retired-key`, pointing at `#(extract) into=`; it is never rewritten into an extract. Before, `#(materialize)` on a view or named query failed the load as misplaced (`materialize-invalid`), so no package that loads today changes. See `docs/materialization.md`.

**[fix] `#(rollup) storage=""` fails the load (`rollup-invalid`).** An empty `storage=` on a rollup line was dropped by the `storage=` rewrite, so the mistake went unreported. A `storage=` naming a destination is still dropped with its `storage-rewritten` warning. **What to do:** remove the empty `storage=""`.
