---
section: clients
breaking: no
situation: The load worker that plans a build run exits, or runs past twice `packageLoad.jobTimeoutMs`
before: a run is planned on the server's main thread, so it does not fail this way
after: the run settles `FAILED` before it builds anything, with `errorRetryable: true` in its `metadata`. The tables built before stay
action: start the run again. If its error says that it ran out of time, raise `PUBLISHER_PACKAGE_LOAD_JOB_TIMEOUT_MS`
---
