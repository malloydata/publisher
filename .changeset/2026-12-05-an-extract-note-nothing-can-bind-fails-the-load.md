---
"@malloy-publisher/server": patch
---

An extract note nothing can bind fails the load

**[change] Packages that loaded before can now fail to load: a `#(extract)` that no definition carries fails the load with `extract-invalid`.** A note on a `run:`, an import, a join, a field, a query stage, a view inside a query, or the model (`##(extract)`, a `##|(extract)` block) was ignored. Nothing was declared, so the target its author meant to copy was read through the managed connection, as any table is. The load now refuses it with a finding that says where the note sits and that an extract annotates a named query, a view, or a source written as a query, such as `#(extract) on a run: statement is not read: …`. Move the note onto one of those, or delete it. A note on a named query, a view or a query-shaped source declares as before, and a file with a syntax error gets Malloy's error, not this finding. See [Targets, and running them](docs/extracts.md#targets-and-running-them).

**[fix] A view declared in a join's own source is never read as a view of the outer source.** `#(extract)` on `view: v` inside `join_one: u is … extend { … }` was declared as the outer source's `s.v`. Its copy could not build when `s` has no view `v`; when `s` has one, it copied and served `s`'s view, which nothing annotated. Such a note is now refused as `#(extract) on a view inside a join`, so a package that relied on it fails to load.
