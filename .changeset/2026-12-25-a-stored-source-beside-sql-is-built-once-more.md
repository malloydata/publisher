---
"@malloy-publisher/server": minor
---

A stored source that joins a table to a `.sql()` source, or holds a SQL expression, is built once more after its next publish

From the next publish on 0.31.0, a `#(materialize)` source that joins a table to a `.sql()` source, or holds a SQL expression (`sql_number()` and the like), where no other stored source reads that table without either, has a new address, so its table is built once in full. Until then its queries are answered live, or 409 `load-table-unbuilt` where it says `freshness.fallback="refuse"`.

**What to do:** run the materialization right after the publish. A version that is not published again keeps its table. A package under development, which is never published, gets the new address at its first load.
