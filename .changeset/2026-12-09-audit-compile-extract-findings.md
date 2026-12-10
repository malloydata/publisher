---
"@malloy-publisher/server": patch
---

`compile_model` with `scope: "package"` reports unbindable extract declarations as findings

**[fix] A package-scope compile of a package whose `#(extract)` declarations cannot be bound answers the 400 and findings a load or publish of it answers**, not a 503 "worker unavailable" that a retry would never clear.
