---
section: authors
breaking: no
situation: (0.32.8) A sum or an average of a dimension that reads a field of an `inline=` join (`rate.sum()`, or a measure that has it), over a source with a stored table, on every database
before: the stored table answers it, and the total can be another than live gives. A stored table, view, query or rollup that takes such a sum over the source's table can hold a wrong total
after: it is answered live, also where the source says `freshness.fallback="refuse"`. A stored table, view, query or rollup that takes one is not built, with the warning `upstream_table_unusable`, and is answered live from the first start, also where it says `freshness.fallback="refuse"`, and not with a 409. An extract that takes one is built from its origin. `sum(rate)`, which counts each row of the source, is answered from the table as before
action: queries are right after the upgrade, but an extract that takes such a sum is not until it is built again: a standalone server does that at its next run, and a host has to instruct a new generation. The old copy is served until then. Expect these queries to take as long as they would without the table, and the load of them on the warehouse. To have a stored table of such a sum built again, take the `inline=` off the source, or write the sum through the join (`carriers.rate.sum()`). Check totals that you took from such a query or extract before
check: Search your models for sums and averages of a dimension that reads an `inline=` join, and after the upgrade look for `upstream_table_unusable` in what `--check` prints or in the server's log.
---
