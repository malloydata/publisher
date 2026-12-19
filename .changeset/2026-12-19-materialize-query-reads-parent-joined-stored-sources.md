---
"@malloy-publisher/server": patch
---

A query-shaped `#(materialize)` source over a `#(materialize)` parent reads the stored sources the parent joins from their tables, at any depth and in any file

A query-shaped `#(materialize)` source over a `#(materialize)` parent in another file read a stored source the parent joins from the warehouse, and one over a parent beside it whose joined source was in another file was refused `upstream_table_unusable`. Both now build over the joined source's table, as `#@ persist` did: `dependsOn` names it, and the query source's address moves, so it rebuilds once (the parent's and the joined source's do not). A stored source joined with arguments, or declared under a dot-directory, is still read from its origin.
