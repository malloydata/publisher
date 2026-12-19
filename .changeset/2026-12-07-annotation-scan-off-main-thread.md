---
"@malloy-publisher/server": patch
---

A package load no longer scans its annotations again on the main thread

**[perf] The annotation scan runs once per model, in the load worker.** The load worker already scanned every model's annotations for its build plan, and the main thread then scanned them again for the package's warnings and its load gate. The worker now sends its findings with the compiled model, so a large package spends less main-thread time per load and reload. A reload whose annotations did not change reuses the worker's earlier findings. Findings, codes, lines and messages do not change. **What to do:** nothing.
