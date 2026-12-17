---
"@malloy-publisher/server": patch
---

A declared average over rolled-up measures is served from the rollup

**[fix] A measure declared over rolled-up measures is served from the rollup, with no `#(rollup)` line of its own.** For example, `#(rollup) grain=["rider_type"]` on `ride_seconds is duration.sum()` and on `rides is count()`, then `measure: avg_minutes is ride_seconds / nullif(rides, 0) / 60`. A query that asked for `avg_minutes` answered live, and the path report skipped the rollup with `MISSING_FIELD`, although the same expression written in the query was served. A declared measure is now read the way that expression is when every field it reads is a measure the rollup stores, or another measure read that way, and it has no aggregate of its own, no `all()` or `exclude()` and no raw SQL. A grain dimension that fans out applies to it as to the measures it reads. An extension's own measure of that shape is served from its base's rollups too. Answers do not change; they come from the rollup instead of the warehouse. A measure of any other shape, a filter on a dimension included, and a query that reaches the measure through a join, still answer live with `MISSING_FIELD`; `docs/preaggregation.md` has the rule. **What to do:** nothing; a `#(rollup)` line already on such a measure keeps working.

Covers #2182
