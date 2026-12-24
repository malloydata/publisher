---
section: operators
breaking: no
situation: The memory a server needs for its open package versions
before: about 22 MiB for each open version
after: about 24 MiB for each open version. 15 and 30 open versions ran in a container limited to 4 GiB; about 60 need 4.5 GiB, because the server refuses queries from 80 percent of its limit on. These figures come from one load test on 2 cores with generated packages; yours will differ
action: if a server on 0.29.x already runs near 80 percent of its limit, raise the container's memory limit, and `memory.maxBytes` with it, before you upgrade. The server refuses queries for memory only when `memory.maxBytes` is set; it does not take that value from the container. The share is `memory.highWaterFraction`
check: Compare the highest `publisher_process_rss_bytes` of each server with 80 percent of its memory limit.
---
