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

- **Nothing rebuilds on upgrade.** A query-shaped `#@ persist` source stores its query's output, as its table always held it, and is served with its own `extend` run (renames, filters, dimensions) applied at read, as before. Each `#@ persist` source of a chain is built from the warehouse, as its table always was. Its table keeps its content address, so a bound table keeps serving and an incremental source does not seed again. The one exception is a source that shares its build (the same build SQL, another `name=`) with a source now refused or left unplanned, such as a keyed `#@ persist` extension that inherits its given-reading `where:`: it moves to its own address and rebuilds once, with the same answers (see "One rule for stored bases across files"). A source that had no table before (the looser shapes below) is built for the first time. Moving its line to `#(materialize)` rebuilds it once, since `#(materialize)` also stores the `extend` dimensions.
- **Looser: a table-shaped `#@ persist` source builds.** That is a filtered pass-through, a table with added fields, or an inline join. It used to fail the load as `persist-not-materializable`, a code now removed.
- **Looser: a `#@ persist` source whose `#@ persist` extension inherits its given-reading `where:` builds, when the two do not write two different `name=`s: both bare, a keyed source with a bare extension, or one `name=` on both.** Both were refused; now only the extension is (`inherited_where_with_given`), and the source's `where:` is applied at read. With a different `name=` on each, the source kept its table, and now moves to its own address and rebuilds once, with the same answers.
- **Looser: a rollup on a gated extension of a stored source is planned** over the base's table, with its gate applied at read. This matches a `#(materialize)` base.
- **Stricter: two `#@ persist` sources writing one `name=`** on a connection are refused at load (`materialization-table-collision`), as `#(materialize)` always was. Such a package was already refused at publish.
- **Stricter: one bare `#@ persist` statement declaring a source and an extension that inherits its given-reading `where:`** (`#@ persist source: m1 is (…) extend { where: … } m2 is m1 extend { … }`). The extension was planned at the source's address and served from its table; now it is refused (`inherited_where_with_given`, a `materialize-not-built` warning) and answered live. Its answers do not change, and nothing rebuilds: the source keeps its address.

**[breaking] Three API values no server sends are removed**, following the 0.23.0 rule that the spec lists only values a server produces:

- the `persist-not-materializable` code;
- the `OmittedSource.reason` `persist_companion_failed` (a failure to plan a `#@ persist` source is `materialize_companion_failed`), also gone from the `publisher_materialization_plan_omitted_total` metric's `reason` values;
- `persist` in `SourceMaterialization.origin` (v0) and `kind` (v1): a `#@ persist` source reports `materialize`.

`persist` stays in the plan entry's `origin` and `kind`, where an extract of a query-shaped source still names it.

**[fix] A persisted view, named query or rollup over a query-shaped `#(materialize)` source is built over its table.** It was refused as `upstream_table_unusable` ("does not compile") and answered live.

**[fix] A persisted view, named query or rollup over a source that joins two or more stored sources, or over a stored base in another file, is built over those tables, when the downstream's own model imports each stored base's file.** This holds for both spellings. A base reached only through another file's refinement is refused, and so is a join of two stored sources built by the same SQL and placed apart by `name=` (see "One rule for stored bases across files" and the note on identically-built stored sources). Under `#(materialize)` it was refused and answered live. Every upstream the query reads is read from its table; none is recomputed from the warehouse.

**[fix] A query over a `#@ persist` source reads its table, whichever annotation the query carries** (`monthly is daily -> { … }`), in its file or in a file whose model imports `daily`'s file itself, as Malloy's own persistence read it: its upstream is never recomputed from the warehouse, at the address the table had. One exception is a current-time upper bound in that source's `where:` (`where: ts < now - 1 day`), which its build leaves out and applies at read (such a source was refused before 0.25.0): the query would consume rows that bound excludes, so it is built from the warehouse instead. So is a query whose own statement refines the `#@ persist` source inline (`monthly is daily extend { join_one: … } -> { … }`): it names no source over `daily`, so it recomputes `daily` from the warehouse; name the refinement as a source (`source: daily_x is daily extend { … }`, then `monthly is daily_x -> { … }`) to read `daily`'s table.

**[fix] A host reference that names no connection, where another connection shares its digest, fails a chained build with `upstream_connection_unproven`**, not an uncoded refusal.

**[fix] A list or record column that a `#(materialize)` table holds in another type is answered live.** For example, a BigQuery list held as JSON. The answer names the type the table holds, as `#@ persist` did. Read from the table, it could come back as that type.

See [docs/upgrading-to-0.25.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.25.md) for what changes by who has to act, and [docs/materialization-migration.md](https://github.com/malloydata/publisher/blob/main/docs/materialization-migration.md#upgrading-to-0250-persist-on-a-source-is-materialize).
