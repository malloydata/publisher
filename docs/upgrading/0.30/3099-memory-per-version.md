---
section: operators
breaking: no
situation: The memory a server needs for its open package versions
before: about 22 MiB for each open version
after: about 24 MiB for each open version, of which DuckDB 2.0.1 takes about 1.7 MiB more than 1.5.5 for each DuckDB instance the server has open. 15 and 30 open versions ran in a container limited to 4 GiB; about 60 need 4.5 GiB, because a server with `memory.maxBytes` set to the container's limit refuses queries and package loads from 80 percent of it on. Each package-load worker (`packageLoad.workers`, 1 by default) needs memory of its own on top, 24 to 43 MiB of JS heap each in a load test with four and more outside that heap, so a server with more of them needs a higher limit. These figures come from load tests on 2 cores with generated packages; yours will differ
action: if a server on 0.29.x already runs near 80 percent of its limit, raise the container's memory limit, and `memory.maxBytes` with it, before you upgrade. With `memory.maxBytes` unset the server refuses nothing for memory, and it does not take that value from the container. The share is `memory.highWaterFraction`
check: Compare the highest `publisher_process_rss_bytes` of each server with 80 percent of its memory limit.
---
