---
"@malloy-publisher/server": patch
---

A rollup, persisted view or persisted query in a file that declares an extract is served from its table

**[fix] A database-tier `#(rollup)`, `#@ persist` view or `#@ persist` query (`query:`) is now answered from its stored table when the file that declares it, or a file that imports it, also declares an `#(extract)`.** Before, the table was built, but every query on the source was answered live: the path report said `MISSING_FIELD` (`the query does not compile against the rollup`), and the log warned `A #(rollup) rollup variant did not compile` with `<file> is not the text its extracts were bound from`. The text Publisher generates over the stored table for the declaring file, and for each file that imports it, was checked as if it were an unreloaded edit of that file. It is now read as written. Every author file is still checked as before.

**Who is affected:** packages that declare an extract in the same file as a database-tier rollup, persisted view or persisted query, or in a file that imports one. **What to do:** nothing. Those queries are answered from the stored tables.
