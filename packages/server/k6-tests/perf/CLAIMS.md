<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# What the fleet scenarios are meant to falsify

The storage redesign made the catalog the system of record. That was step 3 of
[docs/publisher-v1.md](../../../../docs/publisher-v1.md), and it shipped in **0.26.0**. Before it,
several operations fetched, loaded or rewrote a whole environment to change one thing. This file
lists those failures, then states each as a claim the new architecture has to satisfy. The claims
use shapes and thresholds, never production numbers. The `scale`, `tenants` and `churn` scenarios
(`perf/fleet.ts`) measure them, and `perf/compare.ts` runs the same fleets against the old release.

**The comparison baseline is 0.25.5**, the last release before 0.26.0. It is published on npm as
`@malloy-publisher/server@0.25.5`. It reads the same flag and variable names as main, since the
settings registry predates it, so one harness drives both. By default `compare.ts` installs it and
runs it under Bun, as it runs this checkout, so the comparison is not also a Node-versus-Bun
comparison. `--release-runtime npx` runs it the way `npx` users do instead. 0.25.5 exports none of
the event-loop or session-pool gauges, so its side of those columns is empty.

## How the old architecture failed

| #   | Operation                                                    | What it did                                                                                                                                                                                                                                                                                                 | Cost class                                                                                                                             | Fixed                                                                                                                                                                                           |
| --- | ------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A   | Environment create, environment PATCH, config load or reload | Mirrored the whole environment into the store. It upserted every connection (a read and a write each, under the connection lock) and upserted and pruned every storage destination. It loaded and compiled every package not in memory, then wrote each package's row in turn, each under its package lock. | Latency grows with packages × compile time. Every package ends up resident. Locks are held in sequence. One bad row fails the request. | 0.26.0 (#2544, #2510): one transaction, only the rows that change. **Partly open**: main still loads every package in memory on environment create, config reload and the v0 environment PATCH. |
| B   | Package publish or PATCH                                     | Listed packages to find its own row, which loaded every registered package. A load failure could land on a package nobody touched.                                                                                                                                                                          | Write latency and memory grow with environment size.                                                                                   | 0.21.0 (#2213, #2249). This predates the baseline and is kept here as a regression check.                                                                                                       |
| C   | Every catalog statement                                      | One embedded store file per process behind one mutex, shared by retrieval tables and derived tables.                                                                                                                                                                                                        | Contention: a fast read waits behind any slow write.                                                                                   | 0.26.0 added a pooled Postgres store (#2525). 0.27.0 added per-connection session pools (#2595).                                                                                                |
| D   | Package load, build, rebind and reclaim                      | Folded the package's full run history, with no limit, parsing manifests per row.                                                                                                                                                                                                                            | Latency and memory grow with run history.                                                                                              | 0.21.0 (cache) and 0.27.0 (`serving_line` / `run_history`, #2669).                                                                                                                              |
| E   | Boot                                                         | Loaded and compiled every package of every environment before reporting ready, and read every version row of the environment.                                                                                                                                                                               | Time to ready grows with packages × compile time. CPU stalls at boot.                                                                  | **Open**: #2749 (also #2744, #2753).                                                                                                                                                            |
| F   | Assorted whole-package work                                  | A report write recompiled the package. A reload rewrote the retrieval tables wholesale. Every `GET …/models/{path}` rebuilds the served model on the main thread.                                                                                                                                           | Main-thread stalls grow with package or model size.                                                                                    | Partly. #2577 is open.                                                                                                                                                                          |

Sources: docs/publisher-v1.md §2.4 and §4 (steps 2–3), docs/upgrading-to-0.26.md, issues #1560,
#2510, #2249, #2385, #2577, #2749 and the PRs named above.

## Claims

Each claim names the scenario that measures it and its pass threshold. A smoke-size run proves the
harness works and decides nothing. The thresholds apply to `--size default` or larger, on an idle,
fixed machine (docs/performance.md, "What limits accuracy").

### `scale`: one environment grown 10 → 100 → 1,000 packages, with versions

These claims answer A, B, E and the core question: does a request for one package touch only that
package?

| Claim | Statement                                                                                                                                                                                                                                                                                            | Threshold                                                                                                                                                     |
| ----- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| S1    | Warm single-package operations do not grow with the environment: `pkg_get`, `models`, `versions`, `env_get`, `query_hot` (one package) and `query_any` (a package chosen uniformly). The probe touches every package before it measures, so S1 compares warm costs. The cost of a first touch is S5. | p95 at the largest N ≤ 1.5 × p95 at the smallest N, or within 5 ms                                                                                            |
| S2    | Listing reads the catalog only: no package is loaded to list it. Its cost grows with what it returns. On the unpaged v0 list, and on `status`, that is N. Once the paged v1 list is served, the claim becomes "grows with the page size, not with N".                                                | v0 and status: p95 ratio ≤ N ratio. v1: p95 ratio ≤ 1.5 at a fixed page size                                                                                  |
| S3    | A warm start (same root, no `--init`) is bounded: it does not load and compile every package before ready.                                                                                                                                                                                           | warm boot at the largest N ≤ 2 × the smallest N. **Expected to fail on main until #2749 lands**; this is the measurement for it.                              |
| S4    | Memory after a warm start is bounded by what has been asked for, not by N. A lazy server leaves untouched packages `not_requested`.                                                                                                                                                                  | RSS after warm start at the largest N ≤ 2 × the smallest N. A build that loads everything at boot can pass S4 and S5 trivially at small N: read them with S3. |
| S5    | The first request to a cold package after a warm start costs one package's load, whatever N is.                                                                                                                                                                                                      | median (GET + query) over three untouched packages at the largest N ≤ 1.5 × the smallest N, or within 5 ms                                                    |
| S6    | Cold boot with `--init` publishes N packages, so it is O(N) by construction. It may grow linearly, and no faster. Publishing an extra version of every package grows the same way.                                                                                                                   | informational: compare the old and new curves                                                                                                                 |

### `tenants`: many environments, mixed sizes, skewed traffic

These claims answer A and C under a representative mix of status, discovery, `get_context`, queries,
reports, reloads and publishes. A few hot tenants carry most of the traffic over a long cold tail.

| Claim | Statement                                                                                                                                   | Threshold                                                                                                                                                               |
| ----- | ------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| T1    | The cold tail does not tax the hot set. Hot-tier query latency stays what a warm package costs while cold packages load on first touch.     | hot-tier `query` p95 within 1.2 × a hot-only window of the same views. **Not judged yet**: step 2 adds the hot-only window. The report prints cold/hot for information. |
| T2    | A publish in one tenant's environment does not stall the others.                                                                            | `publish` p95 and hot-tier `query` p95 do not grow with the number of environments. **Not judged yet**: step 2 runs two environment counts.                             |
| T3    | No request fails at the nominal rate: no 5xx, no `get_context` tool error, no admission or pool rejection, no dropped iterations.           | error rate 0. Rejection counters 0                                                                                                                                      |
| T4    | Against 0.25.5, per-package ops are no slower, and memory peaks lower. Memory follows the working set; on 0.25.5 every package is resident. | compare.md: p95 new/old ≤ 1.2. RSS peak new < old                                                                                                                       |

### `churn`: publishes, version archive and delete, reloads, the scheduler and the memory governor, against query traffic

These claims answer C and D: catalog writes must not serialize reads behind them, and nothing may
leak.

| Claim | Statement                                                                                                                  | Threshold                                                                                                                                  |
| ----- | -------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| C1    | Queries keep their latency while the catalog changes underneath them.                                                      | churn-window query p95 ≤ 1.5 × the baseline window, at the same arrival rate                                                               |
| C2    | Catalog writes interleave without lock waits turning into errors. A version's archive and delete only unload that version. | 0 errors on every churner op. No `VERSION_*` refusal other than the expected ones                                                          |
| C3    | No growth that does not come back. RSS, heap and DuckDB instances return to a plateau once churn stops.                    | multi-hour soak (step 3, weekly): RSS slope over the last hour ≈ 0                                                                         |
| C4    | Session pools and query slots do not saturate at the nominal rate.                                                         | `publisher_db_sessions_waiting` max 0. `publisher_db_sessions_exhausted_total` and `publisher_query_concurrency_rejections_total` deltas 0 |

## What is not measured yet

- **Catalog statements per request.** Publisher exports no per-request count of store statements,
  so S1 and S2 are inferred from latency and memory, not counted directly. A counter of store
  statements by route, or by request, would turn "touches only that package's rows" into a direct
  measurement. It belongs with the telemetry the distillation pass adds.
- **Environment PATCH and create as N grows** (A, partly open). The v0 PATCH still loads every
  package. A `scale` op for it is a step 2 addition.
- **Builds, reclaim and GC.** The generated templates declare no materializations, so the scheduler
  sweeps find nothing due, no build runs and no reclaim runs. The only reclaim exercised is a
  version delete. A materializing template is a step 2 addition. Until then, old failure D (the
  run-history fold) has no claim.
- **Recompiles.** Every fleet package is published from a location, so it is an immutable version,
  and `?reload=true` answers it unchanged. Reloads in `tenants` and `churn` therefore exercise the
  route, not a recompile. A watch-mode fleet, or an unversioned package, would exercise the real
  reload path in step 2. Old failure F (whole-package work on a write) waits on that too.
- **Old failure B per publish.** `scale` reports the total time to publish one more version of
  every package. It does not report per-publish cost against N. That is a single `churn` publish
  at two environment sizes, which is step 2.
- **The mix itself.** `tenants`' default request mix and Zipf skew are a stand-in shape. Step 2
  sets them from an aggregated production profile, with weights only and no names or values.
