---
"@malloy-publisher/server": patch
---

A view over a join of identically-built stored sources builds

A persisted view, named query or rollup over a source that joins two `#(materialize)` sources built by the same SQL (`a` and `b`, both `raw -> { select: k, v }`) builds over their stored tables, and answers what live answers. Before, it was refused as `generated_build_failed` ("a Publisher bug worth reporting") and answered live: the plan's check that the build reads the stored tables keyed both sources under the one key Malloy reads them by, and the second overwrote the first. No content address changes.
