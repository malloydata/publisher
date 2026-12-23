---
"@malloy-publisher/server": patch
---

`/status` reports the worker's memory and CPU use

**[feature] `GET /api/v0/status` (and `get_status`) now carries an optional `resourceUsage` block.** It holds the process's memory (RSS) and CPU (cores used, every thread included), each as an average and a peak over the last 60, 600 and 3600 seconds, with the limits to compare them to. `memory.limitBytes` is the tightest cgroup memory limit on the process, else the host's memory; `cpu.limitCores` is the cgroup CPU quota, unrounded, else the host's CPUs. `memory.highWaterBytes`, where the memory governor starts back-pressure, is present only while back-pressure can start (`memory.maxBytes` set and `memory.backpressureEnabled` not false). Each window's `coveredSeconds` says how much of it the process has actually been sampled for.

The server samples every 5 seconds on its own timer and stores the block, so a poll does no extra work. The block is absent until the first sample, a few seconds after startup. A host placing work on the worker with the most headroom can read it; others can ignore it. See [docs/host-integration.md](docs/host-integration.md#status-what-a-host-may-rely-on).
