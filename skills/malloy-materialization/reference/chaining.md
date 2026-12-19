<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Chaining: one stored source built over another

A stored source can be built over another stored source's table instead of recomputing it from raw. Under `#(materialize)` that link is an **extension**: a source that `extend`s a materialized source and declares its own `#(materialize)` gets a table of its own, built in the warehouse over its parent's stored table, so the child is a function of the parent's stored rows.

```malloy
#(materialize) name="analytics.daily_orders"
source: daily_orders is orders -> { group_by: order_date; aggregate: total_amount is amount.sum() } extend {
  measure: amount_total is total_amount.sum()
}

// Its own table, built over daily_orders' stored table (the plan's buildsOver and dependsOn name daily_orders).
#(materialize) name="analytics.recent_orders"
source: recent_orders is daily_orders extend {
  where: order_date >= @2024-02-01
}
```

**A query-shaped `#(materialize)` source over another `#(materialize)` source does not chain.** `#(materialize)` on `monthly_orders is daily_orders -> { group_by: order_month is order_date.month; … }` starts a build of its own: it depends on nothing, and its build recomputes `daily_orders`' query from the warehouse. That is correct, only not cheaper. To roll a stored source up to a coarser grain without recomputing it, put `#(rollup) grain=[…]` on its measure instead (a rollup over a persisted base builds from the base's table; `docs/preaggregation.md`).

**A query over a query-shaped `#@ persist` source does chain.** `#@ persist` on a source is `#(materialize)` (since 0.25.0), with one exception: when `daily_orders` is a query-shaped `#@ persist` source, its table is its own query output, so `monthly_orders is daily_orders -> { … }`, under `#(materialize)` or `#@ persist`, in its file or another, builds over `daily_orders`' table, as Malloy's own persistence read it (its `dependsOn` names `daily_orders`). A refresh of it reads that table's snapshot, not the warehouse's current rows. Not when `daily_orders`' `where:` holds a current-time upper bound (`where: order_date < now - 1 day`), which its build leaves out and applies at read: the query would consume the rows that bound excludes, so it is built from the warehouse. Nor when a source between the query and `daily_orders` opts out with its own `#@ -persist` (`fresh is daily_orders extend { … }` marked `#@ -persist`, then `monthly_orders is fresh -> { … }`): the opted-out source, and every source built on it, recomputes from the warehouse. Nor when `daily_orders`' `where:` reads a given (`where: region = $REGION`): one shared table cannot serve every caller, so the query does not read `daily_orders`' table, and since its own build would bake the given's default into its rows it is refused (`reads_given`) and answered live. Nor when the query refines `daily_orders` inline in its own statement (`monthly_orders is daily_orders extend { … } -> { … }`): it names no source over `daily_orders`, so it recomputes from the warehouse, one rule with `#(materialize)`, and its rows can differ from `daily_orders`' snapshot. Declare the refinement as a named source (`source: daily_x is daily_orders extend { … }`, then `monthly_orders is daily_x -> { … }`) to keep reading the snapshot.

## The two rules that decide reuse

1. **Declare the stored roots before the sources that read them.** Malloy resolves names in file order. A rollup rewired to read a stored root that is declared further down fails to compile with `Reference to undefined object`, and so does everything after it. When you chain an existing package onto its roots, move the roots up.
2. **An extension decides for itself whether it is a new table.** `rollup_base is daily_orders extend { ... }` with no `#(materialize)` and no `#@ persist` line of its own reads the parent's table and is not a build target. With its own `#(materialize)` it gets a table of its own, built by reading the parent's table rather than recomputing the chain. The same holds for an extension of a source that carries `#@ persist`: its own `#(materialize)` builds over the base's stored table. An extension that writes its own `#@ persist` line (`#@ persist name="daily_with_avg_tbl"`) also gets a table of its own, with its own plan entry. Where that extension is query-shaped (its chain starts at a query, as `daily_orders extend { … }` does), the table is its own build from the warehouse, as a `#@ persist` extension's always was. Where it is table-shaped (an extension of a stored `raw extend { … }` source), it is read as `#(materialize)` and built over the parent's stored table, so a refresh reads the parent's snapshot.

## What the build does when it cannot reuse

A chained build (an extension with its own `#(materialize)`) that cannot be built over its upstreams' stored tables is **refused, never built by recomputing its upstreams from raw**, in every build, standalone or orchestrated. A query-shaped `#(materialize)` source over another `#(materialize)` source is not a chained build: it is built from the warehouse, as above (a query over a query-shaped `#@ persist` source reads its table, also above). Where the plan can tell, it refuses when the package is planned, as `upstream_table_unusable` with a message naming the upstream and why (for example an upstream that is itself refused, or not planned, so it has no table). What only a run can find fails that run's build: a materialized upstream the build neither materialized nor was handed by reference, or an upstream table altered since its build (`schema_incompatible`, retryable: the plan is derived again). Either way the source answers live. `strictUpstreams` and `warehouseReach` were removed: a build instruction that sends either is a 400.

**The `where:` is never dropped**: a stored source declared `extend { where: total > 100 }` holds every row and is filtered when read, so a child built over it applies that filter too.

## Reading which happened

A manifest entry for a chained build carries `upstreamReuse: "reused"`: the build read the parent it extends from that parent's table, so those rows are a function of its snapshot. A stored source it joins with `inline=` is inlined from its warehouse SQL instead, so the joined rows reflect the warehouse at this build. A chained build that cannot read its upstreams' tables is refused or fails, and carries no `upstreamReuse`. A query-shaped `#(materialize)` source over another `#(materialize)` source is not a chained build, so its entry carries no `upstreamReuse`: it was built from the warehouse, and its rows reflect the warehouse at _that build's_ time rather than the upstream's snapshot, so the two can disagree when their refresh cadences differ. The field is not a location and never names a table.

## A limit to know

A `#(materialize)` extension of an incremental `#(materialize)` parent follows the parent's refresh. On the parent's watermark it deltas from no later than the parent's delta start. On another watermark it rebuilds whenever the parent changed (`upstream_watermark_differs`). After a missed parent refresh it rebuilds (`upstream_generation_skipped`).
