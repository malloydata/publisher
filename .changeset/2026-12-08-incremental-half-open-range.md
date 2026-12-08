---
"@malloy-publisher/server": minor
---

Incremental stored tables and extracts read one range: past the previous mark, through the new one

**[change] A delta reads the rows past the previous mark, less `lookback=`, and through the new mark: the data's newest watermark when the read starts.** Both incremental mechanisms (`#(materialize) refresh="incremental"` and `#(extract) refresh="incremental"`) now read this one range. Which rows can differ from the previous release:

- **A row stamped exactly at the previous mark is no longer read again**, in both. One that lands late at that very instant, or a row there restated in place, is missed unless `lookback=` covers it. A range-replace refresh (no `merge_key=`) no longer deletes the stored rows at the previous mark, so a row restated there with a later watermark is kept beside its new copy, as one restated anywhere else in a range replace already was.
- **A stored table records the source's newest value as its boundary**, not the run's start time, and its range ends there. For a date or timestamp watermark that mark is no later than the run's clock, in both mechanisms: a row stamped in the future moves no mark and causes no later row to be skipped; it is read by the first refresh after its time arrives. A number watermark has no clock, so its mark is the source's newest value. A refresh whose source has nothing past the previous mark (and no `lookback=` reaching back) skips (`not_advanced`) instead of running a delta that re-read only its NULL-watermark rows; those are re-read by the next delta.
- **A stored table with a number or string watermark reads the row at the source's newest value in the same run**; before, that row waited for the next run.
- **A stored table whose source's newest watermark is not finite** (an `infinity` timestamp, a NaN number) skips with `frontier_unreadable` until that value is gone. A timestamp watermark was bounded by the run's clock before, and left such a row out.

An extract reads every row past the mark in one statement, through the run's clock for a date or timestamp watermark; its NaN and infinite rows stay in every delta, as NULL rows are. **What to do:** where rows can land late at the newest stamp, declare `lookback=` to cover how late. [Incremental refresh](https://github.com/malloydata/publisher/blob/main/docs/materialization.md#incremental-refresh) has the rule.
