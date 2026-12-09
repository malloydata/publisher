---
"@malloy-publisher/server": minor
---

`#@ persist` on a source is read as `#(materialize)`

**[breaking] A `#@ persist` on a source, bare or keyed, is a synonym of `#(materialize)`.** Its own `#@` lines are read together as the `#(materialize)` line they mean, without the `persist` directive, and every `#(materialize)` rule applies: the plan entry (`origin` and `kind` are `materialize`), refusals and warnings (`materialize-not-built`, `materialize-invalid` and the rest, where a source written with `#@ persist` was `persist-not-built` or `persist-invalid`), the readable table name, freshness, `query_metadata`, the served copy and the schedule. A keyed line still warns `deprecated-persist-keys` and does not fail the load; its rewrite, the `#(materialize)` line, now rebuilds nothing. A source that carries both stays `materialize-invalid`. `#@ persist` on a view or a named query is unchanged.

**Migration.**

- **Every `#@ persist` source rebuilds once.** Its content address is now the `#(materialize)` one, so after the upgrade it answers live until the next build writes its table, at the same `name=` when it has one. Run a build after upgrading.
- **Stricter: a persisted view, named query or rollup over a source that joins two or more stored sources is refused** (`upstream_table_unusable`, answered live), where it was built over each upstream's table. Store the joined result as a source of its own with `#(materialize)` and point the view at it.
- **Looser: a table-shaped `#@ persist` source** (a filtered pass-through, a table with added fields, an inline join) **builds**, where it failed the load as `persist-not-materializable`, which is no longer produced. A source over another `#@ persist` source that leaves a given-reading `where:` out of its build, or stores hidden fields, now builds, and a rollup on a gated extension of a stored source is planned over the base's table with its gate applied at read, as over a `#(materialize)` base.
- **Different: a stored source whose query reads another** (`monthly is daily -> { … }`) is built from the warehouse, as `#(materialize)` builds it, rather than over `daily`'s table: the same rows, recomputed. An extension that writes its own `#@` line no longer inherits its base's `refresh=`, `watermark=` or `freshness.*`.

**[fix] A persisted view, named query or rollup over a query-shaped `#(materialize)` source is built over its table.** It was refused as `upstream_table_unusable` ("does not compile"), so it answered live.

See [docs/materialization-migration.md](docs/materialization-migration.md#upgrading-to-0230-persist-on-a-source-is-materialize).
