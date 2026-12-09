---
"@malloy-publisher/server": minor
---

Incremental stored tables and extracts read one range, and record a mark that never passes real data

**[change] A delta reads the rows from the previous mark, less `lookback=`, through the source's newest watermark, both inclusive.** Both incremental mechanisms, `#(materialize) refresh="incremental"` and `#(extract) refresh="incremental"`, now read this one range. Reading either end again is safe, because every incremental write either replaces exactly the range it reads or merges by key.

**The mark a refresh records is capped.** For a date or timestamp watermark, an extract records `max(watermark) FILTER (WHERE finite AND watermark <= cap)`, a value its copy holds. A stored table records the source's newest value at or below the cap, which may be the cap itself, a value no row holds; its next delta starts at the newest stored value at or below it. Either way the mark is never past the source's newest value. The cap is the UTC clock for a `timestamptz` watermark. For a zone-less `timestamp` or `date` it is twelve hours earlier, because its source may write any zone's wall time; every stored table's date or timestamp watermark counts as zone-less. A number watermark has no clock, so it records the source's newest value.

Which rows can differ from the previous release:

- **A row stamped in the future is copied at once**, and read again by each refresh until the cap passes it. A range replace replaces it each time, and a merge rematches it, so it is never duplicated. It never becomes a mark, so a row stamped before it that lands later still arrives.
- **A stored table records the source's newest value as its boundary**, capped, where before it recorded the run's start time.
- **A number or string watermark reads the row at the source's newest value in the same run.** Before, that row waited for the next run.
- **A refresh re-reads the rows at its previous mark**, and skips (`not_advanced`) only when its range is empty. Before, a number watermark with no new rows skipped. A row landing late at the mark now arrives.
- **A refresh re-reads further back**: at least twelve hours on a timestamp watermark, one to two days on a date watermark. The gain: a row that lands late within those twelve hours, below the newest stored row, now arrives. The cost: a forward-dated watermark (a booking date, say) re-reads every future row on every run, so use an ingest or updated time as the watermark instead.
- **A range replace (no `merge_key=`) now matches live over that longer range.** A source that trims recent rows, such as a staging table that keeps only the latest day, has the stored rows it dropped inside the re-read range deleted. Before, they were kept.
- **A stored table whose source's newest watermark is not finite** (an `infinity` timestamp, a NaN number) skips with `frontier_unreadable` until that value is gone.
- **The late-row check's window** (`lateRows`) now includes its upper end, the delta's lower bound. The delta reads that value itself, so the count does not change.
- **An extract records its boundary as each generation commits**, full or delta, in the snapshot's tag, and its next delta starts there. Before, an extract started from the copy's newest value. A generation built by an earlier release records none, so its mark is derived from the data by the same rule, capped at the time that generation's snapshot was committed.

An extract's NaN and infinite rows stay in every delta, as NULL rows do. A row at the mark that is gone at the origin is removed by a range replace, as before. **What to do:** nothing. [Incremental refresh](https://github.com/malloydata/publisher/blob/main/docs/materialization.md#incremental-refresh) has the rule.
