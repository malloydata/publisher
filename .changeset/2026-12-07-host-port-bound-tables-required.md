---
"@malloy-publisher/server": patch
---

Embedders: the host port's bound-table methods are required

`MaterializationPackage.boundTableNames`, `boundStorageTableNames` and `incompatibleTables` are now required on the host port. A host object without one (built against older types, or plain JS) fails closed: its table drops are refused (`TABLE_IN_USE`), its retired versions' tables are kept, and a run rebuilds in full every table it would otherwise carry. Publisher's own package implements all three.
