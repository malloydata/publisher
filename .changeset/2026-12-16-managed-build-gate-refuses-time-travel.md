---
"@malloy-publisher/server": patch
---

A build on a managed DuckLake catalog refuses a read of a table at a past snapshot, as model text does

**[fix] The managed-catalog build gate refuses `AT (VERSION => n)`, `AT (TIMESTAMP => t)` and any other time-travel read in a build's SQL.** Model text on a managed connection never reads a table at a version (refused at load with `extract-read-out-of-scope`, since 0.25.1), but the gate that holds a `#(materialize)` build on a managed catalog to what the connection reads did not apply that check, so it would have built a past snapshot of a table the connection reads. It now applies the same check, and such a build is refused as any other out-of-scope read of the gate is: `Cannot materialize source '…' on managed connection '…': its build names '…' at another version, …`, with nothing written. **Who is affected:** no one in practice. A build's SQL is generated from the model, and no model that loads can produce a time-travel read: Malloy refuses `AT (…)` in a `.table()` path, and a `.sql()` source or `sql_*` expression that time-travels fails the package load first. The gate now holds by itself. **What to do:** nothing.
