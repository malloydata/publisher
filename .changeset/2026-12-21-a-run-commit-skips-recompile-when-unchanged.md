---
"@malloy-publisher/server": patch
---

A materialization run's commit no longer recompiles the package when its tables are unchanged

**[fix] A run that commits the same tables, or tables whose freshness alone moved, binds them without recompiling every model.** A host's manifest bind already skipped the recompile in those cases; a run's own commit recompiled the whole package each time, which is most of a load's cost. A run that names a new table still recompiles and serves it. **What to do:** nothing.

Covers #2746
