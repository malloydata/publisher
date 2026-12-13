---
"@malloy-publisher/server": patch
---

A served model names a package's own extracts by their targets, and another package's by no name

**The `modelDef` a model route serves names extract tables by one rule.** A table of this package's extract is named by its declared target, such as `credible.orders`, never by its address or a generation of it; before, it was named by the bare table name, such as `orders`. A table of another package's extract is named by no name, only as "a table that is not one of this package's extracts"; before, its bare table name showed. A refusal that names what a statement read already followed this rule. **What to do:** nothing, unless something reads table names out of `modelDef`.
