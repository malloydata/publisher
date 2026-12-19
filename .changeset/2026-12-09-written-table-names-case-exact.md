---
"@malloy-publisher/server": minor
---

BREAKING: a table Publisher writes is read back by its case-exact name, so an incremental Snowflake table stops reseeding

**[breaking] Every read of a table Publisher built now names it the way the build created it: each part of a plain dotted name quoted and case-exact.** The build has always created `analytics.orders` as `"analytics"."orders"`, but the incremental refresh's probe of the target's columns looked for it folded, as `ANALYTICS.ORDERS` on Snowflake and `analytics.orders` for `Analytics.Orders` on Postgres. It found no such table, so an incremental source with a lower-case name on Snowflake, or a mixed-case name on Postgres, reseeded (rebuilt whole, `table_unreadable`) on every run instead of applying the delta. The probe now reads the name the build wrote, so those sources start applying deltas.

The rule, now owned by one helper: a name Publisher or its host writes (a build target, a manifest entry) is case-exact when it is a plain dotted name; a name written as SQL (one holding a quote character) folds its unquoted parts as the dialect does; a table an author or caller names (`.table('analytics.orders')`, the table route) folds as the warehouse does. Nothing is renamed and nothing rebuilds because of this change.

**Who is affected:** a host or author with incremental (`refresh="incremental"`) sources on Snowflake whose table name has lower-case letters, or on Postgres whose name has upper-case letters. **What to do:** nothing; the next run applies a delta instead of reseeding. A query or tool of your own that reads such a table by an unquoted name on Snowflake must quote it (`"analytics"."orders"`). See [docs/upgrading-to-0.24.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.24.md).
