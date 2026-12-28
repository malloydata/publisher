---
"@malloy-publisher/server": patch
---

A Postgres or BigQuery rollup of text that ignores case or padding is no longer used

A rollup holds one row for all the spellings of a value that its column reads as equal. A query on such a rollup is now answered from the source, or from the source's own stored table. This covers a rollup that stores a column of a nondeterministic Postgres collation, of a BigQuery collation such as `und:ci`, or of the Postgres types `citext`, `interval` and `bpchar` with no length, and one that stores text whose collation the build did not record, such as a column of a Postgres domain over text. The path report of a live answer skips it with the reason `COMPARISON_SEMANTICS` and the new `declineCode` `rollup_merged_spellings`. Rollups of other text and of numbers and dates are used as before. For a `citext` or `bpchar` column, put a dimension that is its plain text in the grain instead (`region::string` for `citext`, `concat(region, '')` for `bpchar`) and query by that.
