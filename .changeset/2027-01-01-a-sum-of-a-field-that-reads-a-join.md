---
"@malloy-publisher/server": patch
---

A sum or an average of a field that reads an `inline=` join is answered live

**[fix] On every database, a sum or an average of a dimension that reads a field of an `inline=` join (`rate.sum()`, or a measure that has it) is answered live.** Such a query is slower, as it no longer reads the table, also where the source says `freshness.fallback="refuse"`. `sum(rate)`, which counts each row of the source, is answered from the table as before. A stored table, view or query that took such a sum over the source's table is no longer built, a warning says `upstream_table_unusable`, and it is answered live from the first start. One that says `freshness.fallback="refuse"` answers 409 `SOURCE_REFUSED` until the model changes, as every table that can never be built does. An extract that has such a sum is built from its origin.

**What to do:** upgrade. Coming from 0.32.7 or earlier: such a total, from the table of the source or from a stored table or an extract over it, could be wrong, which 0.32.8 already fixes. Build the extracts that have such a sum again right after the upgrade, since the old copy is served until then, as the note on extracts built from their origin says. To have a stored table of such a sum built again, take the `inline=` off the source, or write the sum through the join (`carriers.rate.sum()`). The first start after the upgrade plans each version again, once.
