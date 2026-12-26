<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# k6-tests

The package-load and query performance harness for Publisher, in [`perf/`](perf/). It boots its own
Publisher (port 4200, from `packages/server/dist/`), generates a package of configurable size, and
measures throughput and average and p95 latency of package loads and queries, alone and
concurrently, with [k6](https://k6.io) against the current `environments` API.

## Prerequisites

- `bun install && bun run build` at the repo root. The harness runs the production build and
  builds nothing itself.
- `k6` on your `PATH`.
- `bun install` in this directory, for the k6 types and TypeScript.

## Run it

```bash
bun run perf:loads      # package load latency/throughput
bun run perf:queries    # query latency/throughput per query class
bun run perf:mixed      # queries at a fixed rate while packages load
bun run perf:all        # all three, one server boot
bun run perf:baseline   # the full baseline run
bun run perf:tenants    # multitenant fleet: many environments, skewed traffic (perf/fleet.ts)
bun run perf:scale      # one environment grown 10 → 1,000 packages, then memory per loaded version (M0)
bun run perf:churn      # catalog churn under query load
bun run perf:compare    # scale + tenants against the last pre-catalog release, then this checkout
bun run typecheck:perf  # typecheck the harness
```

Results land in `results/perf-<timestamp>/` and `results/fleet-…/` (git-ignored); `bun run perf:report <dir>` regenerates
a run's `report.md`, and `bun run clean` deletes `results/`.

[docs/load-test.md](../../../docs/load-test.md) states what the fleet scenarios are meant to falsify. See
[docs/performance.md](../../../docs/performance.md) for the scenarios, options and how to read
the report, and [docs/performance-profile.md](../../../docs/performance-profile.md) for profiling a
load with the tools in [`perf/profile/`](perf/profile/).

[`perf/storage/`](perf/storage/) compares starts, cold loads and compiles between two servers; see
[docs/load-test.md](../../../docs/load-test.md#cold-loads-starts-and-compiles).

`utils/logger.ts` is the one shared helper; `perf/lib/k6.ts` imports it.
