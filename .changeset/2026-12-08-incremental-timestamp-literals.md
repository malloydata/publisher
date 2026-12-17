---
"@malloy-publisher/server": minor
---

A stored incremental table's timestamp bounds keep their fraction of a second

**[change] A stored incremental table (`#(materialize) refresh="incremental"`) with a timestamp watermark now bounds its delta to the fraction of a second, with the timestamp literal an extract's bound already uses.** Before, each bound was cut to the whole second. Which rows can differ: in a table whose watermark has sub-second values, a row stamped within the same second as the previous mark but not after it (`12:00:00.25` when the mark is `12:00:00.25`) is no longer read again, and a row stamped later in the same second as the source's newest value (`14:00:00.75`) is read in this refresh instead of the next. The recorded boundary (`covered_through`, and the manifest entry's `ledger.coveredThrough`) now carries the fraction, as `2026-01-01 14:00:00.75`. On BigQuery the literal names UTC (`TIMESTAMP '… +00'`) and on Snowflake it is `'…'::TIMESTAMP_NTZ`, which read the same instant as before. **What to do:** nothing; a boundary an earlier release recorded in whole seconds is read as it is.
