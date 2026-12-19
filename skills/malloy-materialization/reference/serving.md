<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Where a table is built, and how a stored table is served

A materialized source is built **in its own connection**: the warehouse runs the build and the table lands beside the data, at the name the plan gives it (`reference/annotation.md`). A rollup is built beside its base, and a persisted view or named query beside its source.

```malloy
#(materialize) name="analytics.daily_orders"
source: daily_orders is orders -> { group_by: order_date; aggregate: total is amount.sum() }
```

- **A copy in a lake is an extract, not a materialization.** To keep a copy of a query's rows in a managed DuckLake database, read in place of the origin and never answered live, write `#(extract) into="<managed connection>.<name>"` on a query-shaped target (a named query, a view, or a query-shaped source): `reference/extract.md`, and `docs/extracts.md` in the Publisher repository in full. Never write `storage=`: it will fail the load in a future release, and each `storage-rewritten` warning names the `#(extract)` to write instead. A `storage=` on a source is rewritten at load into a generated extract, with a `storage-rewritten` warning, and is then answered only from that copy (409 `SOURCE_REFUSED`, `load-table-unbuilt`, until its first build), never live; a declaration the rewrite cannot convert fails the package's load. A `storage=` on a view or a named query fails the load (`materialize-retired-key`, `persist-retired-key`), with the `#(extract)` line to write. A `storage=` on a rollup is dropped with a `storage-rewritten` warning, and the rollup is built in its base's warehouse. To keep a table in the source's own warehouse, drop `storage=`.
- **A source on a managed DuckLake connection** (`managed: true`) is built in that connection's own catalog, on a build session that attaches it read-write, and served as any database table. Its `name=` must place the table in `main` or a schema the connection's `readableSchemas` lists, or its build is refused. That session runs only SQL Malloy generated: a source with `.sql()` or a `sql_*` expression anywhere beneath it, or a table read from a file or URL, is refused at load (`materialize-not-built`, reason `managed_author_sql`) and answered live. A build whose SQL reads a view, or a table outside the schemas the connection reads, is refused before anything is written.
- **A connection that cannot create tables** (SQL Server today) refuses the source (`connection_cannot_hold_table`), and it answers live.
- **Hidden columns are stored.** A stored table holds every column its source declares, `private:` and `internal:` ones included (a renamed one under the name its query gives it; an `except:`-ed one not at all, unless another source with identical SQL shares the table and stores it), and the served copy hides them again: a measure over a hidden column is answered from the table, and a caller is refused a hidden column in live's words. The values are at rest in the warehouse, readable by anyone with direct access to the table, never through Publisher. To keep a value out of the table, leave it out of the source's query, do not just hide it. `#(carries)` checks what a caller can reach, not what a table stores.
- `partition=` is not supported: a stored table is written unpartitioned, and a package whose `#(materialize)` carries `partition=` fails the publish and the load (`materialize-retired-key`). Remove the key; it was a layout only, so the cost is scan time and no answer changes.

## Where a given may sit

A materialized table is built once, with no caller present, so a `given` has to be somewhere the build never reads it.

- **In the materialized source's own `where:` - honoured per caller.** `#(materialize)` on `fact is raw extend { where: org_id = $ORG_ID }` leaves the term out of the build, stores every caller's rows in one table, and re-applies the term per caller at read. One table serves every tenant, and a term a caller writes on an extension of it still scopes what is read. A dimension of its own that reads a given is not stored; the served copy computes it at read.
- **Inherited from a base - refused, answered live.** `#(materialize)` on `r is scoped extend { ... }`, where `scoped is raw extend { where: org_id = $ORG_ID }`, is not built: only the materialized source's own declaration is re-applied over its table at read. It is refused with a `materialize-not-built` warning and answers live, correctly but at live speed. The same holds for a given-reading dimension a base declares. To serve it from a table, move the given-reading `where:` onto the materialized source itself, and let extensions that materialize nothing read its table. An extension that declares its own `#(materialize)` over such a parent is refused too (`upstream_table_unusable`), and its queries are answered from the parent's table.
- **Inside a persisted view's or named query's result - refused.** A view or query whose result reads a given differs per caller, so it is not built (`reads_given`, `persist-view-not-built` / `persist-query-not-built`).

A `#(access_filter)` gate is the same shape with a different source of truth; see `reference/access-filter.md`.

## Shaping a rollup for its reads

A stored rollup pays at build time so that reads are cheap; the grain and the inputs decide whether they are.

- **Grain to the reads, not to the data.** Group by exactly the columns the queries filter or group by. Every extra dimension multiplies the row count, and a rollup that approaches the fact table's size saves nothing.
- **A source's own filters shrink its table.** The `where:` a materialized source already declares is applied by the build. A term that reads a given is left out of the build and re-applied at read, and a rolling time window is re-applied at every read.
- **A distinct count needs its field in the grain.** `#(rollup)` stores `count(x)` only when `x` is a grain entry (`grain=["region", "customer_id"]` for `count(customer_id)`); the rollup keeps one row per value of `x`, and a coarser query counts the stored values, exactly. With `x` outside the grain the load fails (`rollup-not-mergeable`). Size the grain before adding `x`: a high-cardinality `x` can make the rollup nearly as large as the fact, so check its rollup reduction and flag it under 10x (`reference/estimating.md`).
- **An average is a sum and a count, rolled up, and a measure over them.** Put `#(rollup)` on the sum and the count at the grain the reads need, and declare `avg is total / nullif(n, 0)` with no line of its own: it is served from any rollup that stores both. A measure with an aggregate of its own (`total / count()`) or a filter on a dimension is not, without a `#(rollup)` line of its own; one with `all()` or `exclude()` cannot be rolled up. Their queries answer live with `MISSING_FIELD`. Publisher 0.18.9 and earlier serve the declared average only with its own `#(rollup)` line at the parts' grain, so when the path report skips the rollup with `MISSING_FIELD` for it, add that line.
- **Give a ratio both halves.** A percentage whose numerator is a rollup and whose denominator is a count over the fact table still scans the fact per query. Put `#(rollup)` on the denominator's existing measure at the same grain first.
- **Strings compare as the table records them.** A rollup, persisted view or persisted query answers a query only when every string the query filters, groups or orders by compares in the table as it does live; otherwise that query is answered live and its path report names the skip (`COMPARISON_SEMANTICS`).

Three more shapings change the model, so each is a tier-2 change (`reference/estimating.md`), proposed only after the annotations above fall short, as its own diff with its own approval: adding a `where:` to bake a filter into a source, a new source holding the denominator at its own grain, and `except:`-ing columns no reader uses from a wide stored copy.

## How a stored table is served

A query against a package with bound tables is compiled over the **served copy**: your own files, held in memory, with each materialized source's definition replaced by its stored table under the same name. Its `extend` blocks, annotations and every other line are your text, so an extension, a join to it, a view, a named query or a source in a file that imports it reads the stored table with no change to how it is written. A table past its freshness window still serves, marked stale; a reader whose query reaches a stored source whose table is past its **bound** (`freshness.max`, else twice the window) is served **live** instead under `fallback="live"`, and refused (409 `SOURCE_REFUSED`, `load-table-expired`) under `fallback="refuse"`.

Routing is decided per query, not per source, so one source can serve some queries from its table and others live:

- **The served copy reads the author's own text** over the stored table (its views, joins, measures and filters as written), so nothing is thinned: a source whose re-root does not compile is left as written and answers live, with a `served-copy-not-served` warning, and the model's other stored sources still serve.
- A table past its freshness bound (`freshness.max`, else twice the declared window; the declaration alone decides, never a manifest field), with `fallback` `live`, leaves the serving set, and a run-time read failure under `fallback: live` degrades that query to live.

What the server reports:

- `QueryResult.servedFrom`: `database` when a stored table in the source's own connection answered, `live_fallback` when a stored table was chosen but a run-time read failure degraded the query to a live recompute, `extract` when an extract's copy answered the query or part of it, the path report saying which parts (each extract's data age is `path.servedBy.extracts[].dataAsOf`), and empty when no table answered (no binding, or an ineligible query; the path report says which).
- `publisher_query_route_total{leg, outcome, reason}` counts each leg the router considered (`used`, `skipped` with the path report's reason, `fallback` when a stored run failed and live answered), and each query's path report names the table that answered (`servedBy.via: served_copy`) or why each one was skipped.
- A query's full result carries the SQL it ran; served from a table, its `FROM` names the physical table.

## Rollups

`#(rollup) grain=["category", "order_day"]` on a **measure** stores a rollup Publisher derives at that grain, in its base's warehouse, and routes to it when a query groups by a subset of the grain; queries do not change. Write one line per grain. It builds through the same plan, manifest and scheduler as `#(materialize)`, inherits the base source's freshness, and refuses a gated source unless its gate holds on the rollup's rows (`reference/access-filter.md`). A rollup on a measure the published surface hides is not built; the package loads and warns. A hidden (`private` or `internal`) grain dimension is stored and stays hidden; a `where:` of the source's own that reads a given over grain dimensions is left out of the build and re-applied per caller at read; and a query that sets its own `timezone:` but reads no date or timestamp is answered from the rollup. See `docs/preaggregation.md` for grain choice.
