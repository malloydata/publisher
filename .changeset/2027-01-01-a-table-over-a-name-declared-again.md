---
"@malloy-publisher/server": patch
---

A stored table that would read a stored field over a name declared again is not built

**[fix] A `#(materialize)` source, view or query, or a `#(rollup)`, that reads another stored source and declares one of its names again (`except: a`, then `dimension: a is ...`) is no longer built where it reads a stored field that reads that name.** Its table could hold the field as it was before the name was declared again. This is so only where the build reads the other source's table. Where it reads the tables of the database themselves, as it often does when the other source extends a `.table()` source, nothing changes. A warning says `upstream_table_unusable` and names the field, and the source is answered live from the first start, as is each stored table that reads it. A source, view or query of this kind that says `freshness.fallback="refuse"` answers 409 `SOURCE_REFUSED` until the model changes, as every table that can never be built does. An extract that reads such a source is built from its origin. Every other stored table stays as it is and is not built again.

**What to do:** upgrade. Coming from 0.32.7 or earlier: such a table, or an extract over it, could hold an old value, or rows that a filter on that field leaves out, which 0.32.8 already fixes. Build the extracts that read such a source again right after the upgrade, since the old copy is served until then, as the note on extracts built from their origin says. To have a stored table built again, declare the field that the warning names again too, in the same extension, or give the new definition a name of its own. The first start after the upgrade plans each version again, once.
