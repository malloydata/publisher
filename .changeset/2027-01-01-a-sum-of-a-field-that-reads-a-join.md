---
"@malloy-publisher/server": patch
---

A sum or an average of a field that reads an `inline=` join is answered live

**[fix] On every database, a sum or an average of a dimension that reads a field of an `inline=` join (`rate.sum()`, or a measure that has it) is answered live.** Before, the table of the source could give a wrong total. Such a query is slower, as it no longer reads the table, also where the source says `freshness.fallback="refuse"`. `sum(rate)`, which counts each row of the source, is answered from the table as before. A stored table, view or query that took such a sum over the source's table could hold a wrong total too: it is no longer built, a warning says `upstream_table_unusable`, and it is answered live from the first start, also where it says `freshness.fallback="refuse"`, and not with a 409. An extract that has such a sum is built from its origin.

**What to do:** upgrade. Queries are right after the upgrade, but an extract that takes such a sum is not until it is built again: a standalone server does that at its next run, and a host has to instruct a new generation. The old copy is served until then. Check totals that you took from such a query or extract before. To have a stored table of such a sum built again, take the `inline=` off the source, or write the sum through the join (`carriers.rate.sum()`). The first start after the upgrade plans each version again, once.
