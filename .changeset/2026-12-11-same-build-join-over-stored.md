---
"@malloy-publisher/server": patch
---

A view over identically-built stored sources placed apart by `name=` is refused, not built from the wrong table

Two `#(materialize)` sources built by the same SQL but stored as separate tables by `name=` share the one key a build reads a table by. A persisted view, named query or rollup over a join of them would read one of the tables in both places, and that table might be older than the other. Such a downstream is now refused as `upstream_table_unusable`, which names both sources, and is answered live. Without `name=`, the two are one stored table, and the downstream builds over it as before. No content address changes.
