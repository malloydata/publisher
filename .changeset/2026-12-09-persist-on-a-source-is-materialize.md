---
"@malloy-publisher/server": minor
---

`#@ persist` on a source is read as `#(materialize)`

**[breaking] A `#@ persist` on a source, bare or keyed, is a synonym of `#(materialize)`.** Its own `#@` lines are read together as the `#(materialize)` line they mean, without the `persist` directive, and every `#(materialize)` rule applies: the plan entry (`origin` and `kind` are `materialize`), refusals and warnings (`materialize-not-built`, `materialize-invalid` and the rest, where a source written with `#@ persist` was `persist-not-built` or `persist-invalid`), the readable table name, freshness, `query_metadata`, the served copy and the schedule. A keyed line still warns `deprecated-persist-keys` and does not fail the load; its rewrite, the `#(materialize)` line, now rebuilds nothing. A source that carries both stays `materialize-invalid`. `#@ persist` on a view or a named query is unchanged.

**Migration.**

- **Every `#@ persist` source rebuilds once.** Its content address is now the `#(materialize)` one, so after the upgrade it answers live until the next build writes its table, at the same `name=` when it has one. Run a build after upgrading.
- **Stricter: a persisted view, named query or rollup over a source that joins two or more stored sources is refused** (`upstream_table_unusable`, answered live), where it was built over each upstream's table. Store the joined result as a source of its own with `#(materialize)` and point the view at it.
- **Stricter: a `#(rollup)` over a stored base declared in another file is no longer built**, as for a `#(materialize)` base: its queries read the base's table through the served copy.
- **Stricter (answered live, rows unchanged): a stored source whose trailing `extend` writes `rename:`** is not served from its table, and neither are its file's other stored sources (#2397), as for `#(materialize)`.
- **Looser: a table-shaped `#@ persist` source** (a filtered pass-through, a table with added fields, an inline join) **builds**, where it failed the load as `persist-not-materializable`, which is no longer produced. A source over another `#@ persist` source that leaves a given-reading `where:` out of its build, or stores hidden fields, now builds, and a rollup on a gated extension of a stored source is planned over the base's table with its gate applied at read, as over a `#(materialize)` base.
- **Different: `/compile`'s SQL preview of a bound `#@ persist` source reads the warehouse**, as for `#(materialize)`; the path report (`servedBy.tableSql`) names the table a query reads.
- **Different: a stored source whose query reads another** (`monthly is daily -> { … }`) is built from the warehouse, as `#(materialize)` builds it, rather than over `daily`'s table: the same rows, recomputed. An extension that writes its own `#@` line no longer inherits its base's `refresh=`, `watermark=` or `freshness.*`.

**[fix] A persisted view, named query or rollup over a query-shaped `#(materialize)` source is built over its table.** It was refused as `upstream_table_unusable` ("does not compile"), so it answered live.

**[fix] A list or record column a `#(materialize)` table holds in another type (a BigQuery list held as JSON) is answered live**, naming the type the table holds, as `#@ persist` was. Read from the table it could answer with that type.

**[fix] A `#(materialize)` source its file does not export (`export { … }` names others) is built.** Its generated build could not import it, and it answered live as `generated_build_failed`.

See [docs/materialization-migration.md](docs/materialization-migration.md#upgrading-to-0230-persist-on-a-source-is-materialize).
