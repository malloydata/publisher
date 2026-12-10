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

- **Nothing rebuilds on upgrade, and nothing is stricter.** A query-shaped `#@ persist` source stores its query's output, as its table always held it, and is served with its own `extend` run (renames, filters, dimensions) applied at read, as before. Each `#@ persist` source of a chain is built from the warehouse, as its table always was. Its table keeps its content address, so a bound table keeps serving and an incremental source does not seed again. Moving its line to `#(materialize)` rebuilds it once, since `#(materialize)` also stores the `extend` dimensions.
- **Looser: a table-shaped `#@ persist` source builds.** That is a filtered pass-through, a table with added fields, or an inline join. It used to fail the load as `persist-not-materializable`, a code now removed.
- **Looser: a rollup on a gated extension of a stored source is planned** over the base's table, with its gate applied at read. This matches a `#(materialize)` base.
- **Stricter, as `#(materialize)` always was: two `#@ persist` sources writing one `name=`** on a connection are refused at load (`materialization-table-collision`). Such a package was already refused at publish.

**[breaking] Three API values no server sends are removed**, following the 0.23.0 rule that the spec lists only values a server produces:

- the `persist-not-materializable` code;
- the `OmittedSource.reason` `persist_companion_failed` (a failure to plan a `#@ persist` source is `materialize_companion_failed`), also gone from the `publisher_materialization_plan_omitted_total` metric's `reason` values;
- `persist` in `SourceMaterialization.origin` (v0) and `kind` (v1): a `#@ persist` source reports `materialize`.

`persist` stays in the plan entry's `origin` and `kind`, where an extract of a query-shaped source still names it.

**[fix] A persisted view, named query or rollup over a query-shaped `#(materialize)` source is built over its table.** It was refused as `upstream_table_unusable` ("does not compile") and answered live.

**[fix] A persisted view, named query or rollup over a source that joins two or more stored sources, or over a stored base in another file, is built over those tables.** This holds for both spellings. Under `#(materialize)` it was refused and answered live. Every upstream the query reads is read from its table; none is recomputed from the warehouse.

**[fix] A query over a `#@ persist` source reads its table, whichever annotation the query carries** (`monthly is daily -> { … }`), in its file or another, as Malloy's own persistence read it: its upstream is never recomputed from the warehouse, at the address the table had.

**[fix] A `#(materialize)` source in a file under a dot-directory that a model imports is planned**, as a `#@ persist` one always was.

**[fix] A host reference that names no connection, where another connection shares its digest, fails a chained build with `upstream_connection_unproven`**, not an uncoded refusal.

**[fix] A list or record column that a `#(materialize)` table holds in another type is answered live.** For example, a BigQuery list held as JSON. The answer names the type the table holds, as `#@ persist` did. Read from the table, it could come back as that type.

**[fix] A `#(materialize)` view or named query refused by a load-time check is warned under its own code.** A refusal for a BigQuery `name=` with no dataset, an `@env.` reference, a gate on the source it reads, or a connection that cannot hold a table was warned `persist-view-not-built` or `persist-query-not-built`, as if it were written `#@ persist`. It is now `materialize-view-not-built` or `materialize-query-not-built`; a `#@ persist` view or query keeps its `persist-*` code. The message names the view (`view 'v' of source 's'`) or the query, never its generated build source (`s__v__view`, `q__query`), and gives the fix in the spelling the author wrote. This was found in dev testing.

**[fix] A `#(materialize)` source its file does not export is built.** That is, an `export { … }` list that names others. Its generated build could not import it, so it answered live as `generated_build_failed`.

See [docs/upgrading-to-0.24.md](docs/upgrading-to-0.24.md) for what changes by who has to act, and [docs/materialization-migration.md](docs/materialization-migration.md#upgrading-to-0240-persist-on-a-source-is-materialize).
