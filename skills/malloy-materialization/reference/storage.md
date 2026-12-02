<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# The storage tier: `storage=`, and how a stored table is served

By default a materialized source is built **in its own connection** (database): the warehouse runs the build and the table lands beside the data. `#(materialize) storage="<destination>"` builds it into a **storage destination** the environment declares instead - today a DuckLake catalog over local or object storage - and serves it from there, so a query served from the table never runs in the warehouse at all.

```malloy
#(materialize) name="daily_orders" storage="lake"
source: daily_orders is orders -> { group_by: order_date; aggregate: total is amount.sum() }
```

- `storage=` names a **storage destination**, never a connection. Destinations are declared on the environment (`storageDestinations: [{ "name": "lake", "type": "ducklake", "ducklakeConnection": { "catalog": {...}, "storage": {...} } }]`, by config or by environment PATCH); a build naming one the environment does not hold fails the run with a `DestinationNotFoundError`. Reads of the environment report a destination's name and type only, never its config.
- The build is a native **query passthrough**: the source warehouse (Postgres, BigQuery or Snowflake) computes the source and only the result crosses into the store, through DuckDB. A source on any other connection, the package's DuckDB sandbox (`duckdb.sql(...)`, `duckdb.table(...)`) and an environment DuckDB connection included, is refused at load: it is not built, it is answered live, and the route's `*-not-built` warning (reason `storage_source_unsupported`) names the connection. Drop `storage=` to build it in its own connection, or move the source to a warehouse connection. A DuckLake source builds only into its own catalog. A source with a row-level gate of its own (`#(authorize)`, `#(access_filter)`) is admitted here as on the database tier, and its table puts every caller's rows, ungated, at rest in the destination, where anyone with direct access to it reads them: say so before choosing this tier. An inherited gate, or one reached through a join, is refused (`reference/access-filter.md`).
- **A source already in the destination's own catalog is the exception to the passthrough** (the gate rules above still apply): a DuckLake connection whose catalog is the destination's, matched not by name but by the catalog database's `host`, `port` and `databaseName` (a `connectionString` config never matches), its metadata schema, and its data path when both configs state one (`docs/ducklake.md`). Its build runs inside the catalog with no passthrough. That session can write the catalog, so it runs only SQL Malloy generated: a source with `.sql()` or a `sql_*` expression anywhere beneath it is refused, as is a table read from a file or URL: refused at load (`materialize-not-built`, reason `storage_source_unsupported`) and answered live, never left to fail its build. On a connection configured `managed` this holds without `storage=` too, since a managed catalog's tables are always built inside it. It uses the DuckDB dialect, so `refresh="incremental"` is refused on it, as on any DuckDB source.
- The tier is always on: a `storage=` source is built into its destination and served from it, never built in the database tier instead. The former `PERSIST_STORAGE_MODE` switch was removed; a server that still sets it warns at startup that it is ignored. A `storage=` source that "did nothing" was not built (no run, or a server in simulation), refused (its `*-not-built` warning), or not served (its serve verdict); see the main skill's **Why does this answer live?**
- **Hidden columns are stored.** A `storage=` table holds every column its source declares, `private:` and `internal:` ones included (a renamed one under the name its query gives it; an `except:`-ed one not at all, unless another source with identical SQL shares the table and stores it), and the served copy hides them again: a measure over a hidden column is answered from the table, and a caller is refused a hidden column in live's words. The values are at rest in the destination, readable by anyone with direct access to it, never through Publisher. To keep a value out of the destination, leave it out of the source's query, do not just hide it. `#(carries)` checks what a caller can reach, not what a table stores.
- A package may name several destinations; each source routes to its own.
- `partition=` is not supported: a stored table is written unpartitioned, and a package whose `#(materialize)` carries `partition=` fails the publish and the load (`materialize-retired-key`). Remove the key; it was a layout only, so the cost is scan time and no answer changes.

## Collation: the destination compares bytes

A storage destination compares strings **byte for byte**: `'a' = 'A'` is false there, and strings order by their bytes. The source warehouse may not: a Postgres column under a case-insensitive or locale collation, a BigQuery column with a collation, a DuckDB instance with a `default_collation`. A stored table can only answer what it compares as live does, so Publisher judges every string comparison on the destination side against the source side:

| How the source compares a string column live | Downstream of a stored copy, it may be |
|---|---|
| byte order (a binary collation: Postgres `C` / `POSIX` / `C.UTF-8`, BigQuery or DuckDB with no collation) | grouped, filtered and ordered |
| deterministic, but not byte order (a Postgres ICU or libc locale collation) | grouped and compared by equality, **not ordered** |
| nondeterministic (case- or accent-insensitive) | neither: answered live |
| not known (the connection cannot report collation, or its read did not complete) | neither, until it is known |

What it means:

- **A query over a stored table** that groups, filters or orders a string the destination would compare unlike live is answered live for that query only; its path report names the skip. The source's other queries still read the table.
- **A chained build** (a `storage=` extension with its own `#(materialize)` over a parent stored there, or a legacy `#@ persist` chain) runs in the destination, so each string it groups, filters or orders must be one its **upstream's table records as compared like live**, in the column contract the upstream's build wrote (`compare`). Otherwise it is refused at plan, `upstream_table_unusable`, "it groups or compares 'x', which the table of its upstream 'y' records as compared by … only", and the message ends with what to do: drop `storage=` here and on the upstreams it reads so the chain builds in the warehouse, or, where the upstream's warehouse reports collations, make its read find byte order and rebuild the upstream: on Postgres, give the column the `C` collation (on the table's column, or a `COLLATE "C"` in the upstream's SQL); on DuckDB, compare it as bytes (no `default_collation` on the instance and no `COLLATE` in any table, view or macro it holds, the upstream's build included, since even a binary one reads as unknown); on BigQuery, remove the collation from the tables the upstream's build reads, and any `COLLATE` from its SQL (a collated dataset elsewhere in the project can also leave it unknown). In a legacy `#@ persist` chain, a string it compares that Publisher could not trace to a stored upstream's column (through a named base or an inline extend) is refused too; the remedies are the named-base rule in `reference/chaining.md`.
- **An upstream's string columns are the thing to read before chaining.** A column whose source collates by locale can be grouped downstream but not ordered; one whose collation is case-insensitive can be neither. Collation is read only on DuckDB, Postgres and BigQuery: a Snowflake, MySQL or Trino column's collation is not known, so a chained build that compares a string from one is refused. An upstream whose contract says its catalog read did not complete fails the downstream's build `upstream_contract_unread` (retryable: rebuild that upstream, the main skill's ladder). On BigQuery an `.sql()` source's strings are read column by column from a dry run of its SQL; when they cannot be (setup SQL on the connection, a failed dry run, a referenced table holding a collated column, ...), the package's `stored-strings-compare-unknown` warning names the table, the columns and the fix.
- **The database tier keeps the warehouse's own collation.** When a chain over strings cannot satisfy the destination, build that chain in the warehouse (no `storage=` on the downstream or on the upstreams it reads, since a database table cannot read a `storage=` one) rather than reshaping the model. That is an annotation change, so it belongs in the first tier of `reference/estimating.md`.

In simulation, each string column's collation is read off the build SQL (`WHERE false`), as a real build's contract capture reads it, and recorded on the predicted contract (fact `collation`, `basis: exact`, `method: build_sql`), so a collation refusal or a `NOT_SERVED` skip shows on the local server before anything is built. On a dialect whose collations are not read (Snowflake, MySQL, Trino and others), or a column whose read did not answer, the fact is `not_knowable_locally`, and a database string column whose read failed is recorded as compared by nothing (`compare: none, compareFrom: unread`), never as if it had been read.

## Where a given may sit

A materialized table is built once, with no caller present, so a `given` has to be somewhere the build never reads it.

- **In the materialized source's own `where:` - honoured per caller.** `#(materialize) storage="lake"` on `fact is raw extend { where: org_id = $ORG_ID }` leaves the term out of the build, stores every caller's rows in one table, and re-applies the term per caller at read. One table serves every tenant, and a term a caller writes on an extension of it still scopes what is read. A dimension of its own that reads a given is not stored; the served copy computes it at read.
- **Inherited from a base - refused, answered live.** `#(materialize)` on `r is scoped extend { ... }`, where `scoped is raw extend { where: org_id = $ORG_ID }`, is not built: only the materialized source's own declaration is re-applied over its table at read. It is refused with a `materialize-not-built` warning and answers live, correctly but at live speed. The same holds for a given-reading dimension a base declares. To serve it from a table, move the given-reading `where:` onto the materialized source itself, and let extensions that materialize nothing read its table. An extension that declares its own `#(materialize)` over such a parent is refused too (`upstream_table_unusable`), and its queries are answered from the parent's table.
- **Inside a persisted view's or named query's result - refused.** A view or query whose result reads a given differs per caller, so it is not built (`reads_given`, `persist-view-not-built` / `persist-query-not-built`).

A `#(access_filter)` gate is the same shape with a different source of truth; see `reference/access-filter.md`.

## Shaping a rollup for its reads

A stored rollup pays at build time so that reads are cheap; the grain and the inputs decide whether they are.

- **Grain to the reads, not to the data.** Group by exactly the columns the queries filter or group by. Every extra dimension multiplies the row count, and a rollup that approaches the fact table's size saves nothing.
- **A source's own filters shrink its table.** The `where:` a materialized source already declares is applied by the build. A term that reads a given is left out of the build and re-applied at read, and a rolling time window is re-applied at every read.
- **A distinct count needs its field in the grain.** `#(rollup)` stores `count(x)` only when `x` is a grain entry (`grain=["region", "customer_id"]` for `count(customer_id)`); the rollup keeps one row per value of `x`, and a coarser query counts the stored values, exactly. With `x` outside the grain the load fails (`rollup-not-mergeable`). Size the grain before adding `x`: a high-cardinality `x` can make the rollup nearly as large as the fact, so check its rollup reduction and flag it under 10x (`reference/estimating.md`).
- **Give a ratio both halves.** A percentage whose numerator is a rollup and whose denominator is a count over the fact table still scans the fact per query. Put `#(rollup)` on the denominator's existing measure at the same grain first.

Three more shapings change the model, so each is a tier-2 change (`reference/estimating.md`), proposed only after the annotations above fall short, as its own diff with its own approval: adding a `where:` to bake a filter into a source, a new source holding the denominator at its own grain, and `except:`-ing columns no reader uses from a wide stored copy.

## How a stored table is served

A query against a package with bound tables is compiled over the **served copy**: your own files, held in memory, with each materialized source's definition replaced by its stored table under the same name. Its `extend` blocks, annotations and every other line are your text, so an extension, a join to it, a view, a named query or a source in a file that imports it reads the stored table with no change to how it is written. A reader whose query or joins reach a source that is not materialized there - a warehouse table, or a stored source whose table is stale past its freshness window - is served **live** instead.

Routing is decided per query, not per source, so one source can serve some queries from its table and others live:

- **A join to a source not stored with it** serves live for the queries that traverse it; queries on the fact's own fields still route to the table. A join between two sources stored in one destination routes both legs.
- **A nested column** (`nest:`, a repeated record) a destination cannot hold as one is left out of the stored source, so every query that traverses it answers live while the scalar columns serve from storage. The source looks fully materialized and is, for its flat fields.
- **The served copy reads the author's own text** over the stored table (its views, joins, measures and filters as written), so nothing is thinned: a source whose re-root does not compile is left as written and answers live, with a `served-copy-not-served` warning, and the model's other stored sources still serve.
- A **stale** table (past its freshness window, with `fallback` `live` or `fail`) leaves the serving set, and a run-time store failure under `fallback: live` degrades that query to live.

What the server reports:

- `QueryResult.servedFrom`: `storage` when the tier answered, `database` when a table in the source's own database did, `live_fallback` when the tier was bound but a run-time store failure degraded the query to a live recompute, and empty when no table answered (no binding, or an ineligible query; the path report says which).
- The package's `storageServeBindings`, in its serving state at `GET /api/v0/environments/{env}/packages/{pkg}/status` (an older server: its entry in `GET /api/v0/status`, or the package read), lists the stored tables the package is currently bound to, with each entry's origin. `manifestEntryCount` does not count them.
- `publisher_query_route_total{leg, outcome, reason}` counts each leg the router considered (`used`, `skipped` with the path report's reason, `fallback` when a stored run failed and live answered), and each query's path report names the table that answered (`servedBy.via: served_copy`) or why each one was skipped.
- A query's full result carries the SQL it ran; served from the store, its `FROM` names the destination and the physical table.

## Rollups use the same tier

`#(rollup) grain=["category", "order_day"]` on a **measure** stores a rollup Publisher derives at that grain and routes to it when a query groups by a subset of the grain; queries do not change. Write one line per grain. It builds through the same plan, manifest and scheduler as `#(materialize)`, inherits the base source's freshness, and refuses a gated source unless its gate holds on the rollup's rows (`reference/access-filter.md`). A rollup on a measure the published surface hides is not built; the package loads and warns. A hidden (`private` or `internal`) grain dimension is stored and stays hidden; a `where:` of the source's own that reads a given over grain dimensions is left out of the build and re-applied per caller at read; and a query that sets its own `timezone:` but reads no date or timestamp is answered from the rollup. See `docs/preaggregation.md` for grain choice.
