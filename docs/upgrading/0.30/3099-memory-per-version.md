---
section: operators
breaking: no
situation: The memory a server needs for its open package versions
before: about 22 MiB for each open version
after: about 24 MiB for each open version. 15 and 30 open versions ran in 4 GiB; about 60 need 4.5 GiB, because the server refuses queries from 80 percent of its limit on. These figures come from one load test on 2 cores with generated packages; yours will differ
action: if a server on 0.29.x already runs near 80 percent of its limit, raise the limit before you upgrade. The limit is `memory.maxBytes`, and the share is `memory.highWaterFraction`; with `memory.maxBytes` unset, the server refuses nothing for memory
check: Compare the highest `publisher_process_rss_bytes` of each server with 80 percent of its `memory.maxBytes`.
---
