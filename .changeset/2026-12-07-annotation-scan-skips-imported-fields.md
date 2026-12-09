---
"@malloy-publisher/server": patch
---

The annotation scan no longer reads imported sources' fields that carry none of the file's own notes

**[perf] A model that imports many sources scans its annotations faster.** The load reads each model's own annotations for its warnings and its load gate, and it used to read every field and join of every source the model imports before setting aside the notes another file wrote. It now first checks whether a field list carries any note written in the model's own file, and skips it when none does. A note the file writes on an imported source's field through `extend` or `include` is still read. On a generated package whose `index.malloy` imports 144 sources, the scan of that file drops from about 11 ms to about 1 ms. Findings, codes, lines and messages do not change. **What to do:** nothing.
