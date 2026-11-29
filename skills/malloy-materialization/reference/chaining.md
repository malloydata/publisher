<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Chaining: one stored source built over another

A stored source can be built over another stored source's table instead of recomputing it from the warehouse. Under `#(materialize)` that link is an **extension**: a source that `extend`s a materialized source and declares its own `#(materialize)` gets a table of its own, built over its parent's stored table. When both are `storage=` in the same destination, the build runs in the destination's own engine over the parent's table, never re-scanning the warehouse, and the child is a pure function of the parent's stored rows.

```malloy
#(materialize) name="daily_orders" storage="lake"
source: daily_orders is orders -> { group_by: order_date; aggregate: total_amount is amount.sum() } extend {
  measure: amount_total is total_amount.sum()
}

// Its own table, built over daily_orders' stored table (the plan's buildsOver and dependsOn name daily_orders).
#(materialize) name="recent_orders" storage="lake"
source: recent_orders is daily_orders extend {
  where: order_date >= @2024-02-01
}
```

**A query-shaped `#(materialize)` source over another does not chain.** `#(materialize) storage="lake"` on `monthly_orders is daily_orders -> { group_by: order_month is order_date.month; … }` starts a build of its own: it depends on nothing, and its build recomputes `daily_orders`' query from the warehouse. That is correct, only not cheaper. To roll a stored source up to a coarser grain without re-reading the warehouse, put `#(rollup) grain=[…]` on its measure instead (a `storage=` rollup over a base stored in the same destination may be built from the base's table; `docs/preaggregation.md`).

**Legacy `#@ persist` chains** do link through a query: `#@ persist storage="lake"` on both `daily_orders` and `monthly_orders is daily_orders -> { … }` builds `monthly_orders` over `daily_orders`' table. In such a chain the downstream need not name the upstream directly. Non-materialized sources between them - a `select: *` wrapper, an `extend` that adds a dimension, a named source over an inline `(parent extend { ... }) -> { ... }`, a query over the upstream, a parent reached only through an `import` - are carried into the build in dependency order, under the `##!` flags of the files that declare them, and declaring the author model's `given:`s, so the downstream still reads the upstream's table through them.

## The four rules that decide reuse

1. **Declare the stored roots before the sources that read them.** Malloy resolves names in file order. A rollup rewired to read a stored root that is declared further down fails to compile with `Reference to undefined object`, and so does everything after it. When you chain an existing package onto its roots, move the roots up.
2. **An extension decides for itself whether it is a new table.** `rollup_base is daily_orders extend { ... }` with no `#(materialize)` of its own reads the parent's table and is not a build target. With its own `#(materialize)` it gets a table of its own, built by reading the parent's table rather than recomputing the chain. The same holds for an extension of a source that still carries v1 `#@ persist`: its own `#(materialize)` builds over the base's stored table.
3. **Every join on the path must land on a stored table.** An intermediate that joins a source nothing materializes - a `join_cross: sp is species_live` where only `species_base` is stored - reaches the warehouse, and the downstream is refused (no engine reads both the lake and the warehouse), never recomputed from the warehouse with the upstream inlined. The annotation-only fixes come first: materialize the joined source too (`#(materialize)` on it, in the same destination), or build the downstream in the warehouse with no `storage=` (and on the upstreams it reads). Re-pointing the join at a stored sibling changes the model's shape: a tier-2 change (`reference/estimating.md`), shown as its own diff and approved on its own.
4. **A chained build runs in the destination's engine, under its memory bound.** The rows are read from the lake and rolled up in DuckDB with the build session's `memory_limit`. A grouped rollup fits; a self-join or a wide hash aggregate over a large fact may not, and fails with DuckDB's `Out of Memory Error` on every attempt. Such a source belongs in the warehouse: keep its input unmaterialized so it is built there and only its result is copied in. Placement is a cost decision the build does not make for you.

## The named-base rule, for a string Publisher cannot trace (legacy `#@ persist` chains)

The destination compares strings byte for byte (`reference/storage.md` § Collation), so Publisher checks that each string a chained downstream groups, orders or filters compares there as it does live. This rule is about legacy chains written with v1 `#@ persist`: a `#(materialize) storage=` downstream over an extend of a `#(materialize)` base is built from the warehouse, not over the base's table, so none of this applies to it.

For a `#@ persist storage=` downstream over a `#@ persist` stored source, string reads are followed to the stored upstream's columns through a named base, or through the fields, `where:`s and joins an inline extend of the stored source declares. So `(orders_base extend { dimension: r is lower(region_name) }) -> { group_by: r … }` is judged exactly as the same extend declared as a named source. Each string is judged by the column it reads, whatever the downstream names it.

A read that cannot be traced is refused (`upstream_table_unusable`) with "the base its strings are read on is not named". The fix depends on why:

- **An unnamed query, or a base more than one source declares:** declare the base as a named source and build over it.
- **A string read through a join to a source not stored in this downstream's destination** (stored nowhere, in another destination, or in its warehouse): join a source stored in the same destination.
- **Raw SQL** (a `sql_` function or a `name!(…)` call) in what the extend declares, or in a source it joins: no chained build carries raw SQL, named base or not, so the downstream answers live. Write the expression in Malloy instead.

Each of those fixes changes the model's shape (it extracts a named base, re-points a join, or rewrites an expression): show the diff and get explicit approval for it on its own, after the annotation-only options (`reference/estimating.md`): building the chain in the warehouse with no `storage=`, leaving the downstream unmaterialized, or moving the chain to `#(materialize)` (a `#(materialize) storage=` downstream over an extend of a `#(materialize)` base is built from the warehouse, so this check does not apply to it). Read the refusal's message before proposing anything: it names which case applies.

## What the build does when it cannot reuse

A chained build (an extension with its own `#(materialize)`, or a legacy `#@ persist` downstream) that cannot be built over the stored tables is **refused, never built by recomputing its upstreams from the warehouse**, in every build, standalone or orchestrated. A query-shaped `#(materialize)` source over another materialized source is not a chained build: it is built from the warehouse, as above. Where the plan can tell, it refuses when the package is planned, as `upstream_table_unusable` with a message naming the upstream and why: it reaches the warehouse through an intermediate (rule 3), its upstream lives in a _different_ destination (except an extension with its own `#(materialize)`, which reads a parent in another destination attached read-only), or it groups, filters or orders a string its upstream's table records as compared otherwise than live (its column contract's `compare`). What only a run can find fails that run's build: a materialized upstream the build neither materialized nor was handed by reference, or a shape over stored upstreams the build could not carry (a refinement the ladder below drops). Either way the source answers live. `strictUpstreams` and `warehouseReach` are accepted and ignored.

A chained build re-declares on each parent's binding what the parent's `extend` block adds - its `where:`, dimensions, measures, joins and views - and thins them when they do not compile in the destination, in tiers: a view first, then a join, then a dimension or measure that reads a join the destination cannot bind. **The `where:` is never thinned**: a stored source declared `extend { where: total > 100 }` holds every row and is filtered when read, so a child built over it without that filter would sum the unfiltered rows.

## Reading which happened

A manifest entry for a chained build carries `upstreamReuse: "reused"`: every materialized upstream was read from its table, so the rows are a function of those snapshots. A chained build that cannot read its upstreams' tables is refused or fails, and carries no `upstreamReuse`. `upstreamReuse: "recomputed"` (with `upstreamRecomputeReason`) is retained in the API and no longer planned; an entry is not expected to carry it. A query-shaped `#(materialize)` source over another is not a chained build, so its entry carries neither: it was built from the warehouse, and its rows reflect the warehouse at _that build's_ time rather than the upstream's snapshot, so the two can disagree when their refresh cadences differ. The field is not a location and never names a table.

The `publisher_storage_chained_build_total{outcome}` counter reports the path each chained build took: `parent_reuse`, `strict_refused` (no build over its stored upstreams exists), `infra_failure` (the destination was unreachable or the build died in it - kept distinct so a store outage or an out-of-memory is not read as an un-carriable shape). `inline_fallback` and `strict_shape_fallback` are retained but no longer produced.

## Three limits to know

- A refresh of a chained `refresh="incremental"` source always rebuilds in full (`chained_storage` reason): its parent's delta can restate rows below the child's own frontier where no delta of the child's would revisit them. The exception is a `#(materialize)` extension of a `#(materialize)` parent on one tier: it follows the parent's refresh. On the parent's watermark it deltas from no later than the parent's delta start. On another watermark it rebuilds whenever the parent changed (`upstream_watermark_differs`). After a missed parent refresh it rebuilds (`upstream_generation_skipped`).
- A database `#(materialize)` (no `storage=`) cannot read a `storage=` upstream's table, because the warehouse cannot see the lake: a database extension of a `storage=` parent is refused at plan (`upstream_table_unusable`) and answers live.
- A chained build carries the intermediates' _text_, written for the source warehouse, into the destination's dialect. A construct the destination lacks fails the carry, and under strict that is a refusal rather than a recompute.
