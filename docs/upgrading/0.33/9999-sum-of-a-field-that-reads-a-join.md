---
section: authors
breaking: yes
situation: A `#(materialize)` source, view or query that says `freshness.fallback="refuse"`, is built from the table of a stored source with `inline=`, and takes a sum or an average of a dimension of that source that reads a field of the join (`rate.sum()`, or a measure that has it)
before: up to 0.32.7 it is built, and can hold a wrong total. From 0.32.8 it is not built, with the warning `upstream_table_unusable`, and its queries run live
after: it is not built, and its queries answer `409 SOURCE_REFUSED`, as for every table that can never be built. Where it is an extension of the stored source, that source's table still answers the queries that it can. Each stored table that reads it and says `refuse` too answers 409 as well. With `freshness.fallback="live"`, the default, they run live. What 0.33.0 does not change: a `#(rollup)` like this is not built either, and its queries, as every other query that the stored source's own good table cannot answer, run live, also under `refuse`
action: take the `inline=` off the source, or write the sum through the join (`carriers.rate.sum()`), and the table is built. Or set `freshness.fallback="live"`. For a table that is refused because another one is, the warning names that other one: change it there
check: Look for `*-not-built` warnings with `upstream_table_unusable` and "once per row of that join" in each package's `warnings`: 0.32.8 already reports them, and each names the field.
---
