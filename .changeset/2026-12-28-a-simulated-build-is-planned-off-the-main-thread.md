---
"@malloy-publisher/server": patch
---

A simulated build no longer compiles the package on the main thread

With `PUBLISHER_MATERIALIZE_SIMULATE`, a load worker now makes the plan of the simulated build, as it does for a build run, so the server answers queries meanwhile. What is predicted is the same. If the worker cannot make it, the log says why and the package answers live.
