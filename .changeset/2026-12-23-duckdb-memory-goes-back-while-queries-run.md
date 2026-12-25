---
"@malloy-publisher/server": patch
---

Memory DuckDB frees goes back to the operating system while queries run

DuckDB 2.0's idle threads give back less freed memory than 1.5's did, so a server kept several hundred MiB after a burst of queries. On Linux, Publisher now has DuckDB hand freed memory back every 5 seconds while its queries run, and once more after they stop. There is nothing to set. `publisher_memory_releases_total` counts these under a new `action`, `periodic_flush`: an alert that sums every action as a sign of memory pressure should leave it out.
