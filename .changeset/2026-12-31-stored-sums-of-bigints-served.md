---
"@malloy-publisher/server": patch
---

A stored sum of `BIGINT`s is answered from its table

Postgres stores a `sum()` over a `BIGINT` as `numeric`, and a build into DuckLake stores it as `DECIMAL(38,0)`. Both keep every digit, but Publisher found no exact way to read either, so a query that read the sum was answered live. Where the model itself read the sum by name, as a measure of an extension does, the whole source was taken out of serving: answered live, or refused with 409 `SOURCE_REFUSED` under `freshness.fallback="refuse"`.

Both are now read exactly, with the value and the type that a live query gives. That holds for a `#(materialize)` source, and in DuckLake for the columns that an inlined join brings in too. (A `#(rollup)` and a stored view or query already answered such a sum from their tables.) On Postgres, a sum that an `inline=` join brings in is answered live, as before.

**Tables that were built and not read now start to answer**, with no rebuild. Their rows are as old as their last build, so a source that answered live until now can show older rows. For a source with no `freshness.window` or `freshness.max`, nothing bounds that age: run its materialization, or declare a bound.

The `served-copy-not-served` warning now names a column's type as the warehouse has it, such as `numeric`, where it said `DOUBLE`.
