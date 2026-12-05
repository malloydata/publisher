---
"@malloy-publisher/server": patch
---

An extract note nothing can bind fails the load

**[change] A `#(extract)` that no definition carries fails the package's load with `extract-invalid`.** A note on a `run:`, on a field, or on the model (`##(extract)`, a `##|(extract)` block) was ignored: nothing was declared, so the target its author meant to copy was read through the managed connection, as any table is. The load now refuses it with a finding that says where the note sits and that an extract annotates a named query, a view, or a source written as a query: `#(extract) on a run: statement is not read: …`. A note on a named query, a view or a query-shaped source declares as before. See [Targets, and running them](docs/extracts.md#targets-and-running-them).
