---
"@malloy-publisher/server": patch
---

A column named `minutes`, `hours` or another plural timeframe word no longer leaves its source unbuilt

**[fix] A `#(materialize)` source or a `#(rollup)` over a column named by a plural timeframe word is built and served.** Malloy reads `seconds`, `minutes`, `hours`, `days`, `weeks`, `months`, `quarters` and `years` as keywords, so an author writes such a column quoted (`` `minutes`.sum() ``). The Malloy that Publisher generates for the build and the read wrote it bare, did not compile, and the source answered live with no table: for example `#(materialize)` on a source with `` measure: total_minutes is `minutes`.sum() ``. The singular words were already quoted. **What to do:** nothing; the next build creates the table.

Covers #2182
