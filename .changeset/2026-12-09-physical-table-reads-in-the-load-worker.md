---
"@malloy-publisher/server": patch
---

A package load no longer spends main-thread time finding reads of Publisher's tables by name

The `physical-table-read-by-name` warning is found by the package-load worker as it compiles each model, so the main thread no longer walks every compiled model for it after each load. On a large package this removes most of the main-thread time a load gained in 0.23.0, which `/status` and queries were waiting behind. The warnings are unchanged.
