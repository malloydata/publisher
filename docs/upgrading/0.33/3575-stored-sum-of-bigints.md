---
section: authors
breaking: no
situation: A `#(materialize)` source whose table holds a `sum()` over a `BIGINT`, built in Postgres (where it is `numeric`) or in DuckLake (where it is `DECIMAL(38,0)`)
before: a query that reads the sum is answered live. Where the model's own text reads it, as a measure of an extension does, every query on the source is answered live, or is refused with 409 `SOURCE_REFUSED` under `freshness.fallback="refuse"`, and the package warns `served-copy-not-served` with reason `column_types`
after: the stored table answers, with the value and type that live gives. A table that was built and not read starts to answer with no rebuild, so its rows are as old as its last build. On Postgres a sum that an `inline=` join brings in is still answered live
action: where a source has no `freshness.window` and no `freshness.max`, run its materialization after the upgrade, or declare a bound
check: Find `served-copy-not-served` warnings with reason `column_types` that name a sum of `BIGINT`s, and look at when those tables were last built.
---
