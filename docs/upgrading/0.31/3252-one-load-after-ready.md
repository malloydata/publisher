---
section: operators
breaking: yes
situation: A server with `packageLoad.workers` above 1 that loads packages after it is ready
before: up to that many packages load at once, during the start and after it
after: the setting speeds up the start only. Once the server is ready, packages load one after another, whatever the setting says, so that queries keep the other cores. Publishing or reloading many packages or versions at once can take longer than before, and the server uses less memory while it does. With the default of 1 worker nothing changes here
action: allow more time where you publish or reload many at once: each request waits its turn, and that wait counts towards `packageLoad.timeoutMs`. To shorten the start, keep the setting above 1
check: Look for `PUBLISHER_PACKAGE_LOAD_WORKERS`, `PACKAGE_LOAD_WORKERS`, `--package-load-workers` or `packageLoad.workers` with a value above 1.
---
