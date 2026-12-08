---
"@malloy-publisher/server": patch
---

A load its invalid annotations refuse fails in the load worker

**[perf] A package load that an invalid annotation refuses fails before the main thread hydrates the package.** The load worker already knows which annotations fail the load. It now refuses the load itself, so the main thread no longer hydrates every model, discovers reports and derives the package's state only to refuse it. On the bundled `storefront` package with one refused file, the main thread's CPU after the worker answers drops from about 55 ms to about 5 ms. The error does not change: the same HTTP status, code, message and `loadErrors` entry, notebook lines included, and author SQL that is not one SELECT is still reported ahead of an invalid annotation. A package that declares an `#(extract)`, or has a model that does not compile, is judged on the main thread as before. **What to do:** nothing.
