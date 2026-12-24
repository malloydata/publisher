---
"@malloy-publisher/server": patch
---

A `#(materialize)` source reached through an import of an import is served from its table

A model that reached a stored source only through an import of an import answered live, with no reason given, for three shapes: a stored source with its own `where:`, a query stage over the stored source, and a query stage over an inline extension of it. Each is now served from its table, as it already was in the importing model one level down. A gated source reached the same way still answers live, and its serve verdict (`inherited_gate`) and path report (`served_copy_not_served`) now say why.
