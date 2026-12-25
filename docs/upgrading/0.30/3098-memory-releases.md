---
section: operators
breaking: no
situation: Alerts that sum every `action` of `publisher_memory_releases_total`
before: each count is a release the memory governor made under pressure
after: on Linux the server also has DuckDB hand back freed memory every 5 seconds while its queries run, and counts that as the new `action` `periodic_flush`
action: leave `periodic_flush` out of an alert on memory pressure
check: Find alerts on `publisher_memory_releases_total`.
---
