---
"@malloy-publisher/server": patch
---

A rollup whose base inherits a `where:` is answered from its table through any model, and one whose `where:` live cannot prove is not built

A `#(rollup)` on a source that inherits a `where:` from a base in another file, such as a gated source over a curated `observations_base` with `where: VALID = 1`, was never answered from its table through an `index.malloy` that did not import the base's file. Every query that read it was refused (403 `INHERITED_FILTER_UNVERIFIED`, `unresolved_declaration`), or, since the previous fix, answered live with a `materialization-answer-unproven` warning. The access checks walked into the rollup's build query, through files Publisher generates, where the base's declaration is not.

Now a rollup's table is read as a table: the checks do not walk into the build query, which the query never runs. The plan checks every `where:` the base inherits instead, once, in the compile of the base's own file, as live checks it on every query. A rollup whose base fails that check (an extension that redefines a field the `where:` reads, which live refuses too) is not built, with the `rollup-not-built` warning and a new reason, `inherited_where_unproven`, so a rollup never answers a query live refuses. See [docs/preaggregation.md](docs/preaggregation.md) (Access filters) and [docs/materialization.md](docs/materialization.md#the-rules-a-stored-answer-is-held-to).
