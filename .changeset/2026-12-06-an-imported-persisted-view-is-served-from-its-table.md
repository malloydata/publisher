---
"@malloy-publisher/server": patch
---

A persisted view called on a source imported from another file is served from its table

**[fix] A query that calls a `#@ persist` view on a source the model imports from the file that declares it (`import "f.malloy"`, then `run: a -> by_id`) is now answered from the view's stored table.** Before, the view leg declined it as `SHAPE_MISMATCH` ("the query does not call `by_id` on the source that declares it"), so the query ran live. An extract over such a view failed its build ("no stored table answers its query") instead of reading the stored table. A call through an import alias, or through an extension, is still not answered by the view leg. A `#(rollup)` over an imported base, and a `#@ persist` query whose source is imported, were already answered from their tables, with the base's gates re-applied for each caller, and still are: the three legs now read an imported run target by one rule.

**Who is affected:** packages that call a persisted view from a file other than the one that declares it. **What to do:** nothing.
