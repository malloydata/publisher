---
"@malloy-publisher/server": patch
---

Two gauges report the server root's disk: its free space, and the stores set aside under `.unusable/`

`publisher_root_free_bytes` is the space the server can still write on the filesystem that holds its root, so an alert can fire before `publisher.db` has no room. `publisher_store_set_aside` counts the stores that `store.onUnusable=recreate` set aside, each of which keeps its disk space until it is deleted; more than one means an older one could not be removed.

Both are read every 15 seconds in the background, so a scrape never waits for the disk. While a value is unknown (the root is missing, the filesystem reports no size, or it has not answered for 60 seconds) it reads `NaN` rather than 0. An alert on a low value does not fire on `NaN`, so alert on that too.
