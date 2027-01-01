---
"@malloy-publisher/server": patch
"@malloy-publisher/create-malloy-package": patch
---

`packageLoad.jobsAfterReady` sets how many package loads run at once after the server is ready

The new setting (`PUBLISHER_PACKAGE_LOAD_JOBS_AFTER_READY`, `--package-load-jobs-after-ready`) is an integer of at least 1, and any other value stops the start. Its default is 2, the number that was fixed until now, so a server that does not set it runs as before. After ready, the smaller of it and `packageLoad.workers` applies, and the default of `packageLoad.workers` is 1: raise both to load more packages at once beside queries. Each further job takes a core from queries, and keeps one more worker alive, with its memory.
