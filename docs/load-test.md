<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Load test: multitenant workload, storage architecture

The [performance harness](performance.md) measures one package at a time. This page covers its
fleet scenarios. `duckdb` and `storage` put DuckDB and package versions under load and check every
answer; [their section](#duckdb-and-storage-every-answer-checked) says what they claim. `tenants`,
`scale` and `churn` measure many packages across many environments. Those three answer two
questions:

- Does the storage architecture that made the catalog the system of record (0.26.0, step 3 of
  [publisher-v1.md](publisher-v1.md)) serve one package without loading, fetching or reading a
  whole environment?
- How does Publisher behave under a typical multitenant workload: a few hot tenants, a long cold
  tail, and catalog writes concurrent with queries?

The plan is tracked in [#2903](https://github.com/malloydata/publisher/issues/2903). This page
states what the previous architecture did, turns each behaviour into a claim with a threshold,
and says how to run the scenarios that test the claims. It gives shapes and thresholds only. No
deployment's numbers appear here.

## What the previous architecture did

Before 0.26.0, the store was one embedded DuckDB file behind one mutex. Packages and environments
lived in memory and were bulk-synced to that store. Several operations fetched, loaded or rewrote
a whole environment to change or serve one thing.
[publisher-v1.md §2.4](publisher-v1.md#24-the-storage), "Where it falls short", is the audit this
list comes from.

| #   | Operation                                                    | What it did                                                                                                                                                                                                                                                                                                                                        | Cost shape                                                                                                                             | Where it stands                                                                                                                                                                                                                                                                             |
| --- | ------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A   | Environment create, environment PATCH, config load or reload | `addEnvironmentToDatabase` mirrored the whole environment into the store. It upserted every connection, with a read and a write each under the connection lock. It upserted and pruned every storage destination. It loaded and compiled every package that was not in memory, then wrote each package's row in turn, each under its package lock. | Latency grows with packages × compile time. Every package ends up resident. Locks are held in sequence. One bad row fails the request. | The store writes were fixed in 0.26.0 by [#2544](https://github.com/malloydata/publisher/pull/2544) (`5e70707375`; issue [#2510](https://github.com/malloydata/publisher/issues/2510)): one transaction, only the rows that change. **The loads are still there**; see the next section.    |
| B   | Package publish or PATCH                                     | Called `environment.listPackages()` to find its own row, and that loaded every registered package that was not resident. A load failure could be recorded against a package nobody touched ([#2249](https://github.com/malloydata/publisher/issues/2249)).                                                                                         | Write latency and memory grow with environment size.                                                                                   | Fixed in 0.21.0 by [#2213](https://github.com/malloydata/publisher/pull/2213) (`2cae249fab`). This predates the comparison baseline, so it stays here as a regression check.                                                                                                                |
| C   | Every store statement                                        | One store file per process behind one `async-mutex`, shared by the registry tables and the retrieval tables.                                                                                                                                                                                                                                       | Contention: a fast read waits behind any slow write.                                                                                   | 0.26.0 added a pooled Postgres store, `store.backend=postgres` ([#2525](https://github.com/malloydata/publisher/pull/2525), `afe30e63ac`). 0.27.0 added per-connection session pools and the catalog connection ([#2595](https://github.com/malloydata/publisher/pull/2595), `0652e336c5`). |
| D   | Package load, build, rebind and reclaim                      | Folded the package's whole run history with no limit (`newestServingEntries` over `listMaterializations`), parsing both JSON blobs per row.                                                                                                                                                                                                        | Latency and memory grow with run history.                                                                                              | A cached run history in 0.21.0 (#2213). In 0.27.0, `serving_line` and `run_history` replaced the fold ([#2669](https://github.com/malloydata/publisher/pull/2669), `f00971d82f`).                                                                                                           |
| E   | Boot                                                         | Loaded and compiled every package of every environment before reporting ready.                                                                                                                                                                                                                                                                     | Time to ready grows with packages × compile time. RSS after boot grows with N. CPU stalls at boot.                                     | **Open**: [#2749](https://github.com/malloydata/publisher/issues/2749), with [#2744](https://github.com/malloydata/publisher/issues/2744) (hydrate from a stored compiled model) and [#2753](https://github.com/malloydata/publisher/issues/2753).                                          |
| F   | Whole-package work on a read or a write                      | A report write recompiled the whole package. A reload rewrote the retrieval tables wholesale. Every `GET …/models/{path}` rebuilt the served model on the main thread ([#2577](https://github.com/malloydata/publisher/issues/2577)).                                                                                                              | Main-thread stalls grow with package or model size.                                                                                    | #2577 is closed (2026-12-20). The retrieval rewrite is step 3's derived-state work. A report write still compiles the package.                                                                                                                                                              |

### What still loads a whole environment on main

Read at `7e8ef07a68`, in `packages/server/src/service/server_root/environment_store.ts`. Each of
these calls `Environment.loadRegisteredPackages()`, which loads every registered package that is
not resident (the `latest` of each versioned package):

- **Boot, warm start** (old failure E): `restoreEnvironmentFromDatabase` loads every package of a
  restored environment (l.1698 and l.1791). This is what #2749 changes.
- **Environment create and the first config load** (old failure A): `addEnvironmentUncounted`
  (l.3863) and `writeEnvironmentRows` (l.2852) call `writePackageRows`, which loads every package
  before writing the missing rows (l.2885).
- **The v0 environment PATCH** (old failure A): `updateEnvironment` loads every package so the v0
  answer lists them loaded, as before (l.4108).

Per-package reads (`GET …/packages/{p}`, models, queries) do not load other packages. On the
Postgres store, the smoke run below shows a warm `pkg_get`, `models` or query reads no catalog
row at all.

## Claims

Each claim names its scenario and its threshold. A smoke run proves the harness works and decides
nothing. The thresholds apply at `--size default` or larger, on an idle, fixed machine (see
[What limits accuracy](performance.md#what-limits-accuracy)). A ratio of milliseconds that differ
by less than 5 ms holds whatever its value, because at a few milliseconds that difference is
timer noise.

**The comparison baseline is 0.25.5**, the last release before 0.26.0
(`@malloy-publisher/server@0.25.5` on npm). It reads the same flag and variable names as main,
so one harness drives both.

### `scale`: one environment grown 10 → 100 → 1,000 packages, with versions

These claims answer A, B and E, and the core question: does a request for one package touch only
that package?

| Claim | Statement                                                                                                                                                                                                                                                                       | Threshold                                                                                                                                               |
| ----- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------- |
| S1    | Warm single-package operations do not grow with the environment: `pkg_get`, `models`, `versions`, `query_hot` (one package) and `query_any` (a package chosen uniformly). The probe touches every package before it measures, so S1 compares warm costs; S5 is the first touch. | p95 at the largest N ≤ 1.5 × p95 at the smallest N                                                                                                      |
| S2    | Listing reads the catalog, and loads no package to list it. Its cost grows with what it returns: N on the unpaged v0 list, on `status`, and on `env_get`, which embeds the package list. Once a paged list is served, it grows with the page size, not with N.                  | v0 list and status: p95 ratio ≤ N ratio. A paged list: p95 ratio ≤ 1.5 at a fixed page size                                                             |
| S3    | A warm start (same root, no `--init`) is bounded: it does not load and compile every package before ready.                                                                                                                                                                      | warm start at the largest N ≤ 2 × the smallest N. **Expected to fail on main until #2749 lands**; this is its measurement                               |
| S4    | Memory after a warm start follows what has been asked for, not N.                                                                                                                                                                                                               | RSS after warm start at the largest N ≤ 2 × the smallest N. A build that loads everything at boot can pass S4 and S5 at small N: read them with S3      |
| S5    | The first request to a cold package after a warm start costs one package's load, whatever N is.                                                                                                                                                                                 | median (GET + query) over three untouched packages at the largest N ≤ 1.5 × the smallest N                                                              |
| S6    | Cold boot with `--init` publishes N packages, so it is O(N) by construction. It may grow linearly, and no faster.                                                                                                                                                               | informational: compare the old and new curves                                                                                                           |
| S7    | **A one-package request reads only that package's rows.** Catalog statements and rows per request of `env_get`, `pkg_get`, `models`, `versions` and a query do not grow with N. `status` and the list read rows that grow with N at most.                                       | statements and rows per request at the largest N ≤ 1.5 × the smallest N, or within one. List and status: rows ratio ≤ N ratio. Needs `--store-postgres` |

#### M0: memory per loaded version

The first measurement of the storage work planned for 0.31.0 (M0, from [#2454](https://github.com/malloydata/publisher/issues/2454)
"Measure first") is measured in `scale` too. One package of the `--m0-preset` is published as V
versions. The server restarts warm and loads versions one by one, a query naming each
(`--m0-load read` loads them with a package read, which queries nothing). At each step
(`--version-steps`, default 1, 10, 50, 100) the runner records RSS, every thread's heap, the
package-load workers' part of it, and external memory (RSS less the heap). For the local build it
also forces a full garbage collection on the server's main thread (`perf/lib/heap-probe.ts`) and
records what is left. The least-squares slope over the steps is the memory one more loaded version
costs. The report then gives the number of loaded versions that 512 MiB, 1, 2 and 4 GiB would
hold at that cost. The default of the loaded versions' byte budget (the plan's D27, proposed
`packageLoad.loadedVersionsMaxBytes`) starts from that table. The budget counts a version's
serialized size times a factor, which is the live heap per version over the size the script below
measures. After the last step it queries every loaded version on eight more sources, for what use
adds to a load, and then deletes every version but one, for what an unload does not give back.
`m0.json` in the results directory holds the raw points.

The shapes (`--m0-shapes`):

- `identical`: the versions differ only in `publisher.json`'s `version`.
- `changed`: one model file also differs. Each version adds a source to `model_01`.
- `unbound`: identical versions that also declare four materialized rollups, none built.
- `bound`: the same, with a manifest bound to each version that names the four rollups' tables. The
  difference from `unbound` is the cost of a binding.

To run M0 alone, pass `--steps none --fingerprint-loads 0`. `--m0-max-rss-mib` loads no further
version once the server passes that size and reports the steps it reached. `--m0-roots DIR` keeps the
published versions, so a repeat, or a run that was interrupted, does not publish them again.

The size of a compiled package once encoded, raw and compressed, is measured by a separate script
that starts no server: `bun tests/perf/compiled-model-size.ts DIR…` in `packages/server`.

##### Checking the budget on Linux

M0 measures a server that fills up. `perf/loaded-version-memory.ts` measures what a byte budget on
loaded versions depends on besides, on the system it runs on:

| Check      | Question                                                                                                                                 |
| ---------- | ---------------------------------------------------------------------------------------------------------------------------------------- |
| `steps`    | Live heap and RSS per loaded version, bound and unbound. Under Node, also how near the heap comes to its ceiling                         |
| `replace`  | Where RSS settles while versions are loaded and unloaded at the budget, one every 10 seconds and one every 2                             |
| `unload`   | Whether the runtime collects on its own after an unload, what a collection returns, and whether the process's RSS and the kernel's agree |
| `governor` | What RSS does while the memory governor, over its high-water mark, refuses loads with idle versions loaded                               |
| `saved`    | Versions loaded from a save. Skipped until saved compiled models exist                                                                   |

In the Docker image, which has the server but not the harness, mount the harness beside it. `/m0`
must be writable by uid 1000, the image's user. On a machine only you use, `chmod 777 "$OUT"` does it
without `sudo`; not on a shared one, where any account could then change the packages and server
roots a later run reads:

```bash
OUT="$PWD/packages/server/k6-tests/results/m0-linux"   # git-ignored
mkdir -p "$OUT" && sudo chown 1000 "$OUT"
docker run --rm --init --memory 8g --memory-swap 8g \
  -v "$PWD/packages/server/k6-tests:/publisher/packages/server/k6-tests:ro" \
  -v "$OUT:/m0" \
  <image> bun packages/server/k6-tests/perf/loaded-version-memory.ts --out /m0
```

On a Linux machine or a CI runner, after `bun run build`, in `packages/server`. Repeat with
`--runtime node` for Node 24, which the image does not have:

```bash
bun k6-tests/perf/loaded-version-memory.ts --out DIR
bun k6-tests/perf/loaded-version-memory.ts --out DIR-node --runtime node
```

Each `replace` check runs until every version held has been replaced twice (`--turnovers`), and for
at least `--minutes`. At 1 GiB that is 162 replacements of the small package, about half an hour at
the slow pace.

`--checks`, `--presets` and `--budgets-mib` narrow a run, and one that is repeated with the same
`--out` reuses the versions it published. Loading stops at 85% of the container's memory limit
(`--max-rss-mib`), so a limit that is too small cuts the larger packages short. The script prints one
summary per check and writes every sample to `loaded-version-memory.json`. A server that exits on its
own is recorded there with its exit code, signal and last sample, since one that is killed logs
nothing. A check that could not reach what it measures, such as a `governor` run in which back-pressure
never set in, says `NOT ANSWERED`, and the script then exits 1, as it does for a failure. Stopped
with Ctrl+C or SIGTERM, the script stops its server first; killed with SIGKILL, it leaves the server
running (in the container, both end with it). Until the budget itself exists, the script holds the number of versions the budget would
allow and unloads with `DELETE`.

#### Entity fingerprints per load (#1727)

Every package load plans the package's entities. For each `#(index)` dimension, the plan compiles
one fingerprint query, and only `GET …/entities` reads the result
([#1727](https://github.com/malloydata/publisher/issues/1727)). To size that cost, `scale`
publishes one `--m0-preset` package `--fingerprint-loads` times under new names (each publish is
one load), first with no `#(index)` (`plain`), then with the four indexable dimensions of every
source tagged (`indexed`). It reports, per load, the mean of each phase of
`publisher_package_load_phase_duration_ms` (`worker`, `entities`, `total`, and `index_upstreams` of a build before 0.31.0),
plus the fingerprinted dimensions and the worker's entities-plan time from the "Package entities
computed" log line. The `indexed − plain` row is what the fingerprints cost one load. It is a
measurement for deciding #1727's fix; the harness changes nothing about how loads plan entities.
`fingerprints.json` holds the raw figures.

### `tenants`: many environments, mixed sizes, skewed traffic

These claims answer A and C under a representative mix: status, package lists, discovery,
`get_context`, queries, reports, reloads and publishes. A few hot tenants carry most of the
traffic over a long cold tail.

| Claim | Statement                                                                                                                                  | Threshold                                                                                                                            |
| ----- | ------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------ |
| T1    | The cold tail does not tax the hot set. Hot-tier query latency stays what a warm package costs while cold packages load on first touch.    | hot-tier `query` p95 within 1.2 × a hot-only window of the same views. **Not judged yet**: needs a hot-only window                   |
| T2    | A publish in one tenant's environment does not stall the others.                                                                           | `publish` p95 and hot-tier `query` p95 do not grow with the number of environments. **Not judged yet**: needs two environment counts |
| T3    | No request fails at the nominal rate: no 5xx, no `get_context` tool error, no admission or pool rejection, no dropped iterations.          | error rate 0; rejection counters 0                                                                                                   |
| T4    | Against 0.25.5, per-package ops are no slower and memory peaks lower. Memory follows the working set; on 0.25.5 every package is resident. | `compare.md`: p95 new/old ≤ 1.2, or within 5 ms; RSS peak new < old                                                                  |

### `churn`: catalog writes, the scheduler and the memory governor, against query traffic

These claims answer C and D: catalog writes must not serialize reads behind them, and nothing may
leak.

| Claim | Statement                                                                                                                  | Threshold                                                                                                                                  |
| ----- | -------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| C1    | Queries keep their latency while the catalog changes underneath them.                                                      | churn-window query p95 ≤ 1.5 × the baseline window, or within 5 ms, at the same arrival rate                                               |
| C2    | Catalog writes interleave without lock waits turning into errors. A version's archive and delete unload only that version. | 0 errors on every churner op; no `VERSION_*` refusal other than the expected ones                                                          |
| C3    | No growth that does not come back. RSS, heap and DuckDB instances return to a plateau once churn stops.                    | multi-hour soak: RSS slope over the last hour ≈ 0                                                                                          |
| C4    | Session pools and query slots do not saturate at the nominal rate.                                                         | `publisher_db_sessions_waiting` max 0; `publisher_db_sessions_exhausted_total` and `publisher_query_concurrency_rejections_total` deltas 0 |

### `duckdb` and `storage`: every answer checked

These two measure memory, CPU and latency, and compare every answer by value, so a run that is fast
and wrong fails. The harness writes data that is integer arithmetic on the row number and works out
each expected answer in JavaScript from that arithmetic, using neither Malloy nor DuckDB
(`perf/lib/answers.ts`). Every package and version has a number of its own, in a constant of its model
and again in every row of its files, so an answer proves whose model and whose files gave it. One wrong
answer fails the run at any size; so does an error where an answer was due, which is counted apart.

A refusal proves nothing, so a check on answers also needs answers: at least 20, at least one to every
kind of question asked, and at most 1% refused with a 503 where no memory limit is set (5% in S3, whose
load is short), 90% under one.
The report prints how many were answered and how many refused. Under a memory limit a package's sandbox
may be too small for the largest aggregate, and says so (D5); those are counted apart, and that
aggregate alone may go unanswered.

Each sample splits memory into the main heap, the load workers' heaps, DuckDB's own count and, on
Linux, the process's private memory. Memory is judged on Linux only: on macOS a process's size does
not fall when it frees memory.

A check's outcome is `holds`, `FAILS`, or one of three that are not a pass: `not judged`
(this run or machine cannot answer it), `not measured` (a reading it needs did not come) and
`reported` (a figure with no bar). With `--must-measure`, which `load-test.yml` passes, one check
`not measured` fails the run. So does a check named in `--checks` that is `not measured` or gives no
verdict. "vs" marks a bar
against the comparison baseline, which `compare.md` judges. A comparison fails when this checkout fails a
check, is over one of those bars or has no figure for one. What the baseline fails is listed and fails
nothing.

| `duckdb` | What it does                                                                                                   | Holds when                                                                                                                                                                                                |
| -------- | -------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| D1       | Many packages, each with its own sandbox, asked in turn and then together                                      | right; no more sandboxes than loaded versions; private memory per package, after a flush, ≤ 1.5 × (vs): DuckDB 2.0's sandbox is larger than 1.5's                                                         |
| D2       | The same rows as Parquet, CSV and JSON                                                                         | right; p95 ≤ 1.25 × (vs)                                                                                                                                                                                  |
| D3       | Results at the row and byte limits, and past them                                                              | 200 and complete at the limit, 413 past it, right after ten refusals                                                                                                                                      |
| D4       | Scans, joins, large aggregates, sorts and pages from many clients                                              | right; the only refusal is a 503; p95 ≤ 1.25 × (vs)                                                                                                                                                       |
| D5       | An aggregate that outgrows a low `duckdb.memoryLimit`, in a package's sandbox and through a connection         | the sandbox, which may not spill, says it ran out and answers the next query; the connection spills and is right, alone and three at once; no spill file is left                                          |
| D6       | Idle after the load, a collection, then one flush of DuckDB's allocator                                        | idle private memory ≤ 1.15 × what the flush leaves: the server gave freed memory back by itself. What the flush leaves ≤ 1.3 × what one left before the load, and ≤ 1.25 × (vs): nothing is kept for good |
| D6b      | The same load over the memory governor's high-water mark                                                       | reported: what the governor's own releases give back. Answers stay right, or `not judged` when too few came or the mark was not crossed                                                                   |
| D7       | A stored table, a rollup and an extract rebuilt while they are read                                            | right before, during and after; then `servedFrom` names the table or the extract; p95 during builds ≤ 2 × before, judged from the default size up                                                         |
| D8       | Versions published and deleted under query load                                                                | an answer from `latest` is from a version that was `latest` during the request, one from a named version is that version's; replaced sandboxes close                                                      |
| D9       | Clients that hang up, and queries past their `timeoutMs`                                                       | the query stops and its slot is free within 30 s; 504 within 2 s of the limit                                                                                                                             |
| D10      | The whole mix, steady, with rebuilds                                                                           | every rebuild succeeds; over the last half: private memory ≤ 1% a minute; open files and threads flat. Judged at 5 minutes or longer                                                                      |
| D10b     | Queries, loads and replacements in a memory limit the kernel enforces, governor on, default load workers and 4 | right; memory the kernel cannot take back stays under the limit from when the server is ready; nothing is killed                                                                                          |

| `storage` | What it does                                                                                                                                                                                           | Holds when                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| --------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| S1        | Restart with many versions: time and CPU to ready, to every `latest`'s first answer, to every version's                                                                                                | right; nothing is compiled; time and CPU to ready ≤ 1.25 × (vs)                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| S2        | Restart with the saves of the compiled models deleted                                                                                                                                                  | right; they are made again before the server is ready                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| S3        | Kill the server under queries and publishes, then restart                                                                                                                                              | every version whose publish answered is there and right; the one cut off is whole or absent                                                                                                                                                                                                                                                                                                                                                                                                                                |
| S4        | Replace versions under load, then delete all but one of each package                                                                                                                                   | right; the deleted ones unload and their sandboxes close                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| S5        | Versions that change no model file, one, or the file all others import                                                                                                                                 | reported: memory and disk per version                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| S6        | A build plan asked for once, again, and by eight clients at once                                                                                                                                       | the same plan each time                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| S7        | Reads over every version, and replacements, in the memory limit of D10b                                                                                                                                | as D10b                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| S10       | A server root an earlier release made (`--upgrade-from`), opened by this build                                                                                                                         | every version answers right                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| S13       | Steady reads over three times the versions the limit on compiled models holds, while versions are published, built and deleted. A restart every half hour; from two hours on, the second half has none | right, and every version and stored table read; a restart compiles nothing; a deleted version stays deleted, and the saves are exactly those a start makes for the live versions; only a publish, a build and a bind compile, and a bind with only new tables nothing; compiled models stay inside their limit. Judged in stretches of 5 minutes or longer: memory ≤ 1.15 × at the end of the last equal one; open files flat. Judged from four hours on: memory ≤ 10% over the last half of the stretch without a restart |

Specs prove what S5, S6 and S13 leave out: that two versions share the saves of the files they do not
change (`make_saves.spec.ts`), that no start works out a plan by compiling (`compile_goal.integration.spec.ts`),
that a damaged save is made again (`make_once.spec.ts`), and what a full disk does (`full_disk.spec.ts`,
`kept_versions.spec.ts`).

D10b and S7 run the server in a container to set the limit, so their memory is `not measured` without
Docker on Linux with cgroup v2, and the outcome names what is missing. The container has the harness's
version of Bun and the host's network, and its data, databases and spill files are on the host's disk.
The page cache fills any limit and is given back on demand, so they count what cannot be given back.
D7's extract needs `--extract-postgres`, a Postgres to make the managed database in. S13 keeps its
stored tables there; without it they are in each package's own database, which a restart empties.

S13 judges a leak only in a run of four hours or longer: in the stretch without a restart, from an hour
after its start. **A shorter run says nothing about a leak there.** The limit of 1.15 × compares separate
processes, so it sees only what grows on over a restart, such as versions or saves. The reason for the
hour is that a server first fills up: with S13's load both 0.30.2 and a build shortly before 0.31.0 grew
by roughly half a percent a minute over the second half of a 75-minute run, and that build by 0.04% in the
second hour of a longer stretch. This rests on few runs, so look at the curve before you call a rise just
over the limit a leak. The figures of every stretch are printed.

What one run does not settle: a difference near a bar (runs on GitHub's hosted machines varied by 10
to 20%; other machines have not been measured, so repeat it), a leak slower than about 1% a minute in D10, or any leak in S13
(use `--duration 14400`, which sets D10's length and S13's, without a comparison: one build takes over four hours, and the CI job stops
at six), and a fault that shows once in thousands of queries.

Two checks say less than their names:

- **D6b** has given no verdict on answers at the default size: past the governor's high-water mark
  every request was refused with a 503, so there was no answer to check.
- **D10** reads memory's slope over the last half of the run only. The first half, where a server
  still fills up, is neither judged nor reported.

## Run it

From `packages/server/k6-tests`, after `bun install && bun run build` at the repository root and
with `k6` on your `PATH`:

```bash
bun run perf:tenants --size smoke     # many environments, mixed sizes, skewed traffic
bun run perf:scale   --size smoke     # one environment grown, then M0's loaded versions
bun run perf:churn   --size smoke     # publishes, version archive/delete, reloads under query load
bun run perf:duckdb  --size smoke     # DuckDB under load, every answer checked
bun run perf:storage --size smoke     # restarts, replacements, a crash, an upgrade
bun run perf:fleet all                # tenants, scale and churn at the default size
bun run perf:compare --size smoke     # scale + tenants against 0.25.5, then this checkout
```

`--checks D1,S3` runs only those phases of `duckdb` and `storage`; an unknown name is an error. To compare them with a release,
name both: `bun run perf:compare --baseline 0.29.1 --scenarios duckdb,storage`.

Each is `bun perf/fleet.ts <scenario> [options]`; `--help` lists every option. `--size smoke`
finishes each scenario in a few minutes on a laptop. `--size default` is the regular run, with
steps 10, 100 and 1,000 and M0 at 1, 10, 50 and 100 versions of a medium package. `--size large`
is the exhaustive one. [performance.md](performance.md#fleet-scenarios-tenants-scale-and-churn)
says what each scenario does and how to read its report.

**Catalog statements per request.** Publisher exports no count of its store statements. To
measure S7, put the catalog on a Postgres that preloads `pg_stat_statements`:

```bash
docker run -d --rm --name publisher-loadtest-pg -p 127.0.0.1:55432:5432 \
  -e POSTGRES_USER=pf -e POSTGRES_PASSWORD=pf postgres:16 \
  -c shared_preload_libraries=pg_stat_statements -c pg_stat_statements.max=20000 \
  -c max_connections=300
bun run perf:scale --size smoke --store-postgres postgres://pf:pf@127.0.0.1:55432/postgres
```

With `--store-postgres`, every fresh server root gets a database of its own on that server
(`store.backend=postgres`), dropped when the run ends. The resources table gains the catalog
statements per k6 request and the store's peak open connections. After each `scale` step's k6
run, a serial probe sends each op alone and counts the statements, rows and shared pages each
request costs, less what the idle server does in the same time. A statement count includes the
`BEGIN` and `COMMIT` of each transaction, since `pg_stat_statements` counts them as statements. It applies to `--server local`
only, since 0.25.5 has no Postgres store, and `compare.ts` refuses it, so both sides of a
comparison read the same kind of store. The search index and other derived tables stay in
`publisher.db` either way, so what it counts is the catalog of record.

**In CI.** [`load-test.yml`](../.github/workflows/load-test.yml) runs any scenario at any size,
with the Postgres catalog (except in a comparison), by hand or from
[`nightly.yml`](../.github/workflows/nightly.yml), the one nightly suite
([#1897](https://github.com/malloydata/publisher/issues/1897)). There its `load-test` job (the
regression profile: all three scenarios at `default`) and its `soak` job (an hour of `churn` after an hour's baseline) are
off on the schedule until the repository variables `NIGHTLY_LOAD_TEST` and `NIGHTLY_SOAK` are
`'true'`; turning them on changes no file. `load-test.yml` runs on Credible's on-demand runners only.

## Cold loads, starts and compiles

The scripts in [`perf/storage/`](../packages/server/k6-tests/perf/storage/) compare one server with
another on one machine: a published image (`--server image:0.30.0`), a published npm release
(`npm:0.30.0`) or a built checkout (`dir:/path/to/packages/server`). Each needs `--home` (where it
keeps what it prepares) and `--out` (its results: one file for each finished run, so a stopped script
goes on where it was). The head of each file lists its options.

| Script            | What it measures                                                                                                                                                           |
| ----------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `start.ts`        | A start, over a kept disk and an empty one: time to ready, and until every version has answered.                                                                           |
| `cold.ts`         | The first query on a version that is not in memory, while others serve steady traffic.                                                                                     |
| `whole.ts`        | One load on a quiet server: CPU, first answer, the longest time the main thread answered nothing, memory. `--hold` is `small` (10 versions), `main` (50) or `large` (200). |
| `phases.ts`       | Each event in a server's life (a restart, a publish, a bind, a connection edit) against the steady state beside it, its busiest ten seconds included.                      |
| `recompile.ts`    | One version's compile, by part.                                                                                                                                            |
| `report.ts`       | The tables that set two servers' results side by side.                                                                                                                     |
| `compile-goal.ts` | Whether the server compiles models while it serves; below.                                                                                                                 |

**An idle server.** `whole.ts` also says what the server uses with nothing asked, over `--idle-s`
seconds (240 by default) after the last query: the average, and the spread over steps of five seconds.
An idle server works in short bursts, so compare two servers over minutes; a window of seconds says
mostly whether a burst fell in it. Compare the median of three runs of each: runs of one build differ by
up to about 30%.

**Compiles while serving.** A server that is ready should compile a model only for a reason it can
name, and never one it compiled before. `publisher_model_compiles_total` counts compiles by reason
([configuration.md](configuration.md#package-load-metrics)). `compile-goal.ts` takes a server through a
start, a publish, first queries, two builds with their binds, a connection edit and a restart, and
exits 1 when a step compiled for a reason it may not have. The spec
`tests/integration/compiles/compile_goal.integration.spec.ts` runs the same steps in CI and holds the
server to its list of what still compiles.

## Not measured yet

- **Catalog statements on the DuckDB store**, the default. The count needs the Postgres store; on
  DuckDB, S7 is inferred from latency and memory.
- **Environment PATCH and create as N grows** (A, still loading every package). A `scale` op for
  each is the next addition.
- **Builds, reclaim and GC**, outside `duckdb`'s D7 and D10. The other scenarios' templates declare no materializations, so the
  scheduler sweeps find nothing due and no build or reclaim runs. The only reclaim exercised is a
  version delete. Old failure D has no claim until a materializing template exists.
- **Recompiles.** Every fleet package is published from a location, so it is an immutable version,
  and `?reload=true` answers it unchanged. Reloads in `tenants` and `churn` exercise the route,
  not a recompile. Old failure F waits on a watch-mode or unversioned fleet.
- **B per publish.** `scale` reports the total time to publish one more version of every package,
  not the cost of one publish against N.
- **The mix itself.** The default `tenants` mix and Zipf skew are a stand-in shape, to be set from
  an aggregated profile: weights only, no names or values.
