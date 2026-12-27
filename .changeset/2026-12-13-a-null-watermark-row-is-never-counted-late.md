---
"@malloy-publisher/server": patch
---

A row whose watermark is NULL is no longer counted as a late row

**[fix] The late-row check reads the window's range only.** An incremental source with NULL watermarks, which the docs support, got a spurious `lateRows` count and an `incremental-late-rows` warning on every delta that advanced, because the check read the delta's rows (the range plus every NULL-watermark row) and compared them with the stored table inside the range alone. A `reseed` did not clear it, since the next delta counted the same rows again. A NULL-watermark row is in no window, so the check no longer counts it. **What to do:** nothing; the next delta reports the true count.
