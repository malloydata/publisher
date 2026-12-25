---
"@malloy-publisher/server": patch
---

Two gauges report the server root's disk: its free space, and the stores set aside under `.unusable/`

`publisher_root_free_bytes{directory}` is the space the server can still write, so an alert can fire before `publisher.db` or a publish has no room. It has one series for the server root (`directory="root"`) and one for `publisher_data/` in it (`directory="publisher_data"`), which the documented Docker setup puts on a volume of its own. On one filesystem both read the same. `publisher_store_set_aside` counts the stores that `store.onUnusable=recreate` set aside, each of which keeps its disk space until it is deleted; more than one for long means an older one could not be removed.

Both are read every 15 seconds in the background, so a scrape never waits for the disk. While a value is unknown (the root is missing, the filesystem reports no size, or the disk has not answered for 60 seconds) it reads `NaN` rather than 0. An alert on a low value does not fire on `NaN`, so alert on `publisher_root_free_bytes != publisher_root_free_bytes` too.
