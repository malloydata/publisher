---
section: authors
breaking: no
situation: Queries that read a `#(rollup)` measure through a join, or on a source that extends the rollup's source
before: many were answered from the rollup
after: they are answered live, with the same rows. A rollup answers queries on its own source, and on another name for it with nothing added. The query's `path.considered` lists the rollup as skipped, with `queryKind` `through_join` or `extension`
action: where such a query must stay fast, declare the measure and its `#(rollup)` on the source that the query names, or store the querying source with `#(materialize)` and `inline=`
check: Before the upgrade, look for queries whose answer names a rollup of another source in `path.servedBy`; after it, count `through_join` and `extension` in the access record.
---
