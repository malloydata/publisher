---
"@malloy-publisher/server": minor
---

Incremental stored tables and extracts read one range: from the previous mark through the new one, no later than the clock

**[change] A delta reads the rows from the previous mark, less `lookback=`, through the new mark, both inclusive.** The new mark is the data's newest watermark when the read starts, and for a date or timestamp watermark it is no later than the run's clock. Both incremental mechanisms (`#(materialize) refresh="incremental"` and `#(extract) refresh="incremental"`) now read this one range. Reading either end again is safe, because every incremental write either replaces exactly the range it reads or merges by key. Which rows can differ from the previous release:

- **A stored table records the source's newest value as its boundary**, not the run's start time, and its range ends there. For a date or timestamp watermark the mark is no later than the run's clock, in both mechanisms. So a row stamped in the future moves no mark and causes no later row to be skipped; the first refresh after its time arrives reads it. A number watermark has no clock, so its mark is the source's newest value.
- **A stored table with a number or string watermark reads the row at the source's newest value in the same run**; before, that row waited for the next run.
- **A refresh re-reads the rows at its previous mark**, and only skips (`not_advanced`) when its range is empty. Before, a number watermark with no new rows skipped. A row landing late at the mark therefore arrives.
- **A stored table whose source's newest watermark is not finite** (an `infinity` timestamp, a NaN number) skips with `frontier_unreadable` until that value is gone. A timestamp watermark was bounded by the run's clock before, and left such a row out.
- **The late-row check's window** (`lateRows`) now includes its upper end, the delta's lower bound. The delta reads that value itself, so the count does not change.

- **An extract records its boundary as each generation commits**, full or delta, in the snapshot's tag: the newest finite watermark its copy holds at or below the build's clock, for a date or timestamp (`max(watermark) FILTER (WHERE finite AND watermark <= clock)`), so the boundary is always a value the copy holds and never a future-stamped row. Its next delta starts there, where before it started from the copy's newest value. So a future-stamped row a full generation copied never becomes the mark, and rows stamped before it still arrive. A generation built by an earlier release records none, and its next delta derives the mark from the data by the same rule, at or below the time that generation's snapshot was committed.

An extract reads in one statement, through the run's clock for a date or timestamp watermark. Its NaN and infinite rows stay in every delta, as NULL rows are. A row at the mark that is gone at the origin is removed by a range replace, as before. **What to do:** nothing. [Incremental refresh](https://github.com/malloydata/publisher/blob/main/docs/materialization.md#incremental-refresh) has the rule.
