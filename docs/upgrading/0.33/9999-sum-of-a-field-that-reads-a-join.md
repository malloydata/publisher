---
section: authors
breaking: yes
situation: A `#(materialize)` source, view or query, or a `#(rollup)`, that says `freshness.fallback="refuse"`, is built from the table of a stored source with `inline=`, and takes a sum or an average of a dimension of that source that reads a field of the join (`rate.sum()`, or a measure that has it)
before: up to 0.32.7 it is built, and can hold a wrong total. From 0.32.8 it is not built, with the warning `upstream_table_unusable`, and its queries run live
after: it is not built, and its queries answer `409 SOURCE_REFUSED`, as for every table that can never be built. So do those of each stored table that reads it and says `refuse` too. With `freshness.fallback="live"`, the default, they run live
action: take the `inline=` off the source, or write the sum through the join (`carriers.rate.sum()`), and the table is built. Or set `freshness.fallback="live"`. For a table that is refused because another one is, the warning names that other one: change it there
check: Look for `*-not-built` warnings with `upstream_table_unusable` and "once per row of that join" in each package's `warnings`: 0.32.8 already reports them, and each names the field.
---
