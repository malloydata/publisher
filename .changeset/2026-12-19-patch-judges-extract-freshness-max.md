---
"@malloy-publisher/server": patch
---

A policy PATCH judges an extract's own freshness.max under the package window it proposes

A package `PATCH` that raises `materialization.freshness.window` above the `freshness.max=` of an `#(extract)` that takes the package default window is now refused (400) with that extract's `freshness-max-below-window` line, and nothing of it applied. On 0.28.0 it was accepted and the next load refused the package; a load under a stored package window above the max is refused the same way. An extract that declares its own `freshness.window=` is unaffected. The check runs once the package's extracts are planned.
