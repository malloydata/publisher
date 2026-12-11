---
"@malloy-publisher/server": patch
---

A view over a join of identically-built stored sources builds

A persisted view, named query or rollup over a source that joins two `#(materialize)` sources built by the same SQL (`a` and `b`, both `raw -> { select: k, v }`) builds over their one stored table, and answers what live answers. Before, it was refused as `generated_build_failed` ("a Publisher bug worth reporting") and answered live. The plan's check that the build reads the stored tables filed both sources under the one key Malloy reads them by, and the second overwrote the first.

When `name=` stores the two as separate tables, such a downstream is now refused as `upstream_table_unusable`, which names both sources, and is answered live. A build reads a table by its SQL alone, so it could read only one of the two tables, and that table might be older than the other. No content address changes.
