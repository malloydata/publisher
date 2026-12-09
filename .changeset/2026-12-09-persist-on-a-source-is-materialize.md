---
"@malloy-publisher/server": minor
---

`#@ persist` on a source is read as `#(materialize)`

**[breaking] A `#@ persist` on a source, bare or keyed, is a synonym of `#(materialize)`.** Its own `#@` lines are read together as the `#(materialize)` line they mean, without the `persist` directive. Every `#(materialize)` rule applies:

- the plan entry (`origin` and `kind` are `materialize`);
- refusals and warnings (`materialize-not-built`, `materialize-invalid` and the rest, where a source written with `#@ persist` got `persist-not-built` or `persist-invalid`);
- the readable table name, `query_metadata`, the served copy and the schedule.

Unchanged:

- A keyed line still warns `deprecated-persist-keys` and does not fail the load.
- A source that carries both stays `materialize-invalid`.
- `#@ persist` on a view or a named query.

**Migration.**

- **Nothing rebuilds on upgrade.** A query-shaped `#@ persist` source stores its query's output, as its table always held it, and its `extend` dimensions are computed when it is read. Its table keeps its content address, so a bound table keeps serving and an incremental source does not seed again. Moving its line to `#(materialize)` rebuilds it once, since `#(materialize)` also stores the `extend` dimensions.
- **Stricter (answered live, rows unchanged): a stored source whose trailing `extend` writes `rename:`** is not served from its table, and neither are the other stored sources in its file (#2397). This is also true for `#(materialize)`.
- **Looser: a table-shaped `#@ persist` source builds.** That is a filtered pass-through, a table with added fields, or an inline join. It used to fail the load as `persist-not-materializable`, which is no longer produced.
- **Looser: more sources over another stored source build.** One whose `where:` reads a given, or one that stores hidden fields, now builds over a `#@ persist` source.
- **Looser: a rollup on a gated extension of a stored source is planned** over the base's table, with its gate applied at read. This matches a `#(materialize)` base.
- **Different: `/compile`'s SQL preview of a bound `#@ persist` source reads the warehouse**, as for `#(materialize)`. The path report's `servedBy.tableSql` names the table a query reads.
- **Different: a stored source whose query reads another** (`monthly is daily -> { … }`) is built from the warehouse, as `#(materialize)` builds it, not over `daily`'s table. The rows and the address are the same.

**[fix] A persisted view, named query or rollup over a query-shaped `#(materialize)` source is built over its table.** It was refused as `upstream_table_unusable` ("does not compile") and answered live.

**[fix] A persisted view, named query or rollup over a source that joins two or more stored sources, or over a stored base in another file, is built over those tables.** This holds for both spellings. Under `#(materialize)` it was refused and answered live.

**[fix] A list or record column that a `#(materialize)` table holds in another type is answered live.** For example, a BigQuery list held as JSON. The answer names the type the table holds, as `#@ persist` did. Read from the table, it could come back as that type.

**[fix] A `#(materialize)` source its file does not export is built.** That is, an `export { … }` list that names others. Its generated build could not import it, so it answered live as `generated_build_failed`.

See [docs/materialization-migration.md](docs/materialization-migration.md#upgrading-to-0230-persist-on-a-source-is-materialize).
