<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Performance: package loads and queries

> What this is: a load-test harness that measures **throughput and latency (average and p95, plus
> p50/p99/max)** of Publisher's two expensive operations — **loading a package** and **running a
> query** — each in isolation and both at once. It lives in
> [`packages/server/k6-tests/perf/`](../packages/server/k6-tests/perf/) and drives a dedicated
> Publisher with [k6](https://k6.io).

One command boots a fresh Publisher from this checkout's production build, generates the workload,
runs the scenario at each concurrency level, scrapes the server's `/metrics` around every run, stops
the server, deletes its temp directory and writes a results directory with a `report.md`.

## Run it

Prerequisites: `bun install && bun run build` at the repo root (the harness runs
`packages/server/dist/server.mjs` and builds nothing itself), and `k6` on your `PATH` (tested with k6 v2.0).
The data generator uses `@duckdb/node-api`, which the root install already provides.

From `packages/server/k6-tests`:

```bash
bun run perf:loads      # package load latency/throughput (register+delete, reload)
bun run perf:queries    # query latency/throughput per query class
bun run perf:mixed      # queries at a fixed rate while packages load
bun run perf:all        # all three, one server boot
```

Every script takes the runner's options after it, for example a quick check:

```bash
bun run perf:all --duration 10 --load-concurrency 1,2 --query-concurrency 1,4
```

**The baseline run** — the command whose numbers belong in [Baseline](#baseline). Run it on an
otherwise idle machine (no other test suites, builds or servers), on AC power:

```bash
bun run perf:baseline                                     # all scenarios, medium package, 60 s per run
# package-load cost vs. package size, one preset at a time:
bun run perf:loads --targets gen --preset small  --duration 60 --warmup-rounds 3
bun run perf:loads --targets gen --preset medium --duration 60 --warmup-rounds 3
bun run perf:loads --targets gen --preset large  --duration 120 --warmup-rounds 2
```

`perf:baseline` is `bun perf/run.ts all --preset medium --duration 60 --warmup-rounds 3`: about
25 minutes. Results land in `packages/server/k6-tests/results/perf-<timestamp>/` (git-ignored);
`report.md` there is the summary, and `bun run perf:report <dir>` regenerates it from the raw files.

### Options

| Option                          | Default             | Meaning                                                                                    |
| ------------------------------- | ------------------- | ------------------------------------------------------------------------------------------ |
| `<scenario>`                    | (required)          | `loads`, `queries`, `mixed`, a comma list of them, or `all`.                               |
| `--targets storefront,gen`      | `storefront,gen`    | Which packages each scenario measures (see [Workloads](#workloads)).                       |
| `--preset small\|medium\|large` | `small`             | Size of the generated package.                                                             |
| `--rows N` / `--seed S`         | `1000000` / `42`    | Fact-table rows and data seed for the generated package.                                   |
| `--duration S`                  | `20`                | Seconds per measured run; `mixed` uses S for each of its two windows.                      |
| `--warmup-rounds N`             | `1`                 | Warm-up before each measured run (see each scenario).                                      |
| `--load-ops register,reload`    | both                | Which load operations `loads` measures.                                                    |
| `--load-concurrency 1,2,4`      | `1,2,4`             | Concurrency levels for `loads`.                                                            |
| `--query-concurrency 1,4,16,32` | `1,4,16,32`         | Concurrency levels for `queries`.                                                          |
| `--rate R`                      | `10`                | `mixed`: query arrival rate, requests/s.                                                   |
| `--loader-vus N`                | `1`                 | `mixed`: VUs in each loader scenario.                                                      |
| `--weights a,b,c,d,e`           | `40,35,20,2.5,2.5`  | Query mix: cheap, medium, heavy, report list, report get.                                  |
| `--max-error-rate R`            | `0.05`              | Sanity threshold on `http_req_failed`; crossing it makes k6 exit 99 and the run say so.    |
| `--server-env KEY=VALUE`        | none                | Extra server environment, repeatable — e.g. `PACKAGE_LOAD_WORKERS=4`.                      |
| `--port P` / `--mcp-port P`     | `4200` / `4240`     | The dedicated server's ports. 4000/4040 and 4100/4140 are refused: other servers own them. |
| `--out DIR`                     | `results/perf-<ts>` | Results directory.                                                                         |
| `--keep-temp`                   | off                 | Keep the temp server root and generated package for inspection.                            |

### What the runner does

1. Generates the package into a fresh temp directory, and copies `examples/storefront` beside it
   (nothing in the repo is touched).
2. Writes a config with one environment, `perf`, serving both, and starts the server with
   `NODE_ENV=production DISABLE_RESPONSE_LOGGING=true LOG_LEVEL=warn`:

   ```bash
   bun run dist/server.mjs --server_root <temp> --config <temp>/publisher.config.json \
     --port 4200 --mcp_port 4240 --host 127.0.0.1 --no-mcp-config --init
   ```

   It waits for the `PUBLISHER_READY` line, and refuses to start if a package failed to load.

3. For each scenario × target × concurrency (× load op), scrapes `/metrics`, runs one k6 process with
   `--summary-export`, scrapes `/metrics` again and checks `/api/v0/status` for load errors.
4. Stops the server (SIGTERM, then SIGKILL after 15 s), deletes the temp directory, and writes
   `context.json`, `runs.json` and `report.md`. Ctrl-C does the same cleanup.

## Workloads

**storefront** — [`examples/storefront`](../examples/storefront) as it ships: four parquet/CSV
tables, ~25k order lines, one model and three reports. Queries run against `storefront.malloy`.

**gen** — a package generated by [`perf/gen-package.ts`](../packages/server/k6-tests/perf/gen-package.ts):

- `data/`: a fact table (`fact.parquet`, `--rows` rows, default 1M ≈ 18 MB) and three dimension
  tables (customers = rows/50, 2,000 products, 200 stores), written by DuckDB. Every value is a hash
  of the row number and the seed, so the same arguments always write the same data.
- `base.malloy`: the three dimension sources.
- `model_NN.malloy` × _models_: each declares _sources per model_ fact sources `sales_<m>_<s>` that
  join all three dimensions and carry seven fixed dimensions, six fixed measures and four fixed views
  (`kpis`, `by_month_status`, `by_category_region`, the nested `overview`), plus the preset's extra
  generated dimensions, measures and views.
- `index.malloy`: the surface — exports every fact source; the dimension sources stay hidden. Queries
  run against `index.malloy`, so every query passes the surface check.
- `overview.malloy` (grid) and `story.malloy` (linear): two reports over the first model.

| Preset   | Model files | Fact sources | Extra dims / measures / views per source | Malloy text |
| -------- | ----------: | -----------: | ---------------------------------------: | ----------: |
| `small`  |           2 |            4 |                                8 / 8 / 4 |      ~13 KB |
| `medium` |           8 |           32 |                              16 / 12 / 6 |     ~112 KB |
| `large`  |          24 |          144 |                              24 / 16 / 8 |     ~593 KB |

Generate one on its own to look at it: `bun run perf:gen-package /tmp/gen --preset medium`.

## Scenarios

Every measured request carries `phase=measure` and an `op` tag; warm-up requests carry
`phase=warmup` and are excluded from every number in the report. Thresholds exist only as an
error-rate sanity check (`--max-error-rate`); latency never fails a run.

### `loads`

One k6 run per load op × concurrency, executor **constant-vus** (N VUs back to back for
`--duration`): a closed loop, so the result is the throughput the server sustains at that concurrency
and the latency that costs.

| Op         | What one iteration does                                                                                                           |
| ---------- | --------------------------------------------------------------------------------------------------------------------------------- |
| `register` | `POST /api/v0/environments/perf/packages` with a unique name and the target's location: a cold install (copy, compile, register). |
| `delete`   | `DELETE …/packages/{name}` of the package that iteration just registered (reported, as it is part of the cycle).                  |
| `reload`   | `GET …/packages/{name}?reload=true`. Setup registers N copies of the target and each VU reloads its own, so N loads overlap.      |

Warm-up: `--warmup-rounds` rounds of N operations in parallel (`http.batch`) in `setup()`.

### `queries`

One k6 run per concurrency, executor **constant-vus**. Each iteration sends one request from a
fixed, interleaved weighted schedule, so two runs issue the same mix:

| Op             | Weight | storefront                                                | gen (rotated over up to 8 sources from different model files)     |
| -------------- | -----: | --------------------------------------------------------- | ----------------------------------------------------------------- |
| `query_cheap`  |     40 | one aggregate over `order_items`, no join                 | `-> kpis`: two counts over the fact table                         |
| `query_medium` |     35 | `-> sales_by_month`, `-> by_status`                       | `-> by_month_status`: group-by over the fact table                |
| `query_heavy`  |     20 | `-> business_overview` (nests), `-> category_performance` | `-> overview` (three joins, three nests), `-> by_category_region` |
| `report_list`  |    2.5 | `GET …/reports`                                           | `GET …/reports`                                                   |
| `report_get`   |    2.5 | `GET …/reports/{path}`, rotating                          | `GET …/reports/{path}`, rotating                                  |

Queries go through `POST …/models/{path}/query` with `compactJson: true`. Each VU holds one request
in flight, so the concurrency level is also the server-side query concurrency — note the server's
default `PUBLISHER_MAX_CONCURRENT_QUERIES` is 32, so at 32 VUs the cap is exactly reached.

Warm-up: every query text and report once, then `--warmup-rounds` × N requests of the mix.

### `mixed`

One k6 run per target, 2 × `--duration` long:

```
0 ─────────── D ─────────── 2D
queries  ═════════════════════════   constant-arrival-rate, --rate req/s, the same mix as `queries`
         window=baseline │ window=under_load
reload_same          ═════════════   --loader-vus VUs reloading the package being queried
load_other           ═════════════   --loader-vus VUs: register a copy of the OTHER package, reload it, delete it
```

Queries run at a **fixed arrival rate** (an open model), so the load-time window cannot hide
slowness by sending fewer requests: both windows see the same offered load. A query's window is the
one it started in. If k6 cannot start requests on time it reports `dropped_iterations`, and the
report says so. The loaders run with **constant-vus**.

## Reading the report

`report.md` opens with the context: Publisher version, git SHA and branch (and whether the tree was
dirty), CPU model, cores, RAM, OS, the 1-minute load average at the start and end of the run (a high
start value means something else was running), Bun/Node/k6 versions, server environment knobs, the
time to `PUBLISHER_READY`, and the size of each package.

Then one table per scenario, a row per target × concurrency × op:

| Column            | Meaning                                                                                            |
| ----------------- | -------------------------------------------------------------------------------------------------- |
| `conc` / `rate/s` | VUs (`loads`, `queries`) or the arrival rate (`mixed`).                                            |
| `reqs`            | Completed measured requests of that op.                                                            |
| `req/s`           | `reqs` ÷ the measured window (setup's end to teardown's start; for `mixed`, the window length).    |
| `avg` … `max`     | Client-side `http_req_duration` in ms (shown in s above 10 s): time from sending to the last byte. |
| `err %`           | Share of that op's requests that were not 2xx.                                                     |

For `mixed`, a second table compares each query op's avg and p95 in the `under_load` window with the
`baseline` window of the same run, as a ratio: 1.00× means loads did not disturb queries.

Under each scenario, a collapsed section lists the server's own histograms, as the difference
between the `/metrics` scrapes before and after the run: `malloy_package_load_duration` and its
compile / schema-fetch breakdown, `publisher_report_discovery_duration_ms`,
`publisher_report_read_duration_ms`, `malloy_model_query_duration`, and
`http_server_request_duration_ms` per route. Use them to cross-check the client timings: client
minus server is time on the wire and in Express; for a load that compiled, load duration minus
compile is copy, queueing and schema fetches. Server counts include warm-up, and their p50/p95 name the histogram bucket the
quantile falls in, because the buckets are too coarse to say more.

Raw files beside the report: per run, `*.summary.json` (k6 `--summary-export`), `*.k6.log`, and
`*.metrics-before.prom` / `*.metrics-after.prom`; plus `server.log`, `context.json` and `runs.json`.

## Fleet scenarios: tenants, scale and churn

The scenarios above measure one package. Three more measure a fleet. They check that the catalog
architecture 0.26.0 introduced never fetches or loads a whole environment to serve one package, and
they capture a multitenant workload. Each claim they test, and what the previous architecture did
that it checks, is in [load-test.md](load-test.md).

```bash
bun run perf:tenants --size smoke     # many environments, mixed sizes, skewed traffic
bun run perf:scale   --size smoke     # one environment grown 10 → 100 → 1,000 packages
bun run perf:churn   --size smoke     # publishes, version archive/delete, reloads under query load
bun run perf:fleet all                # all three at the default size
bun run perf:compare --size smoke     # scale + tenants against 0.25.5, then this checkout
```

All of them are `bun perf/fleet.ts <scenario> [options]`, and `--help` lists every option. The
runner writes `results/fleet-<server>-<timestamp>/report.md`. `bun run perf:fleet-report <dir>`
regenerates it.

- **Fleets from templates.** The generator writes one package per size (`tiny`, `small`, `medium`,
  the [gen presets](#workloads)) and per version (`1.0.1`, `1.0.2` …) into `--data-dir`. It reuses
  them while rows, seed and versions match. Every fleet package is registered from its template's
  directory, so a thousand packages cost one generated tree.
- **`--size smoke|default|large`** sets the fleet shape, durations, rates and scale steps
  (`SIZE_PRESETS` in `fleet.ts`). `smoke` only proves the scenarios run. `default` is the regular
  run. `large` is the exhaustive one.
- **`tenants`** runs an open-model arrival rate. A Zipf skew (`--skew`) concentrates traffic, so a
  hot set carries `--hot-share` of it and the rest is a long cold tail. Each request comes from a
  weighted mix (`--tenant-mix`, in the order `tenants.ts` lists): status, package list, discovery,
  MCP `get_context`, queries, reports, reloads and publishes. Every request is tagged `hot` or
  `cold`, and the report splits each op by tier.
- **`scale`** boots a fresh server per step with `--init`, publishing N packages, then publishes
  `--versions` − 1 more versions of each. It touches every package once, then runs a fixed round
  robin of single-package ops, status and the list. Then it restarts on the same root without
  `--init` for a warm start, and times the first GET and query of three packages nothing has
  touched. The report draws each op's p50/p95 over N. Then it measures memory per loaded version
  (the 0.30.0 plan's M0): one package published as `max(--version-steps)` versions and loaded one
  by one after a warm start, with RSS, heap and external memory at each step. It writes them to
  `m0.json` and to a table that sizes a cap on loaded versions
  ([load-test.md](load-test.md#m0-memory-per-loaded-version)).
- **`churn`** has a baseline window and a churn window. During the churn window, publishers
  register, query and delete packages. Versioners publish the next version, make it latest, archive
  the old one and delete it. Reloaders reload fleet packages. The materialization scheduler and the
  memory governor run on 1 s timers. The report compares query latency between the two windows.
  Fleet packages are published versions, which a reload answers unchanged, so reloads here exercise
  the route and not a recompile.
- **Every report** ends each scenario with a verdict row per claim: holds, FAILS, or not measured.
- **Per run**, besides k6 latency (p50/p95/p99), throughput and error rate, the runner samples the
  server once a second. It records the server process's RSS (from `ps`, so it works on any
  release, and an npx wrapper is not counted) and Publisher's own gauges: heap, event-loop delay,
  query slots, database session pools and DuckDB instances. It also takes deltas of the rejection and pool-exhaustion counters. 0.25.5
  exports none of the event-loop or session gauges. Publisher exports no per-request count of
  catalog statements. With `--store-postgres <url>` the runner puts the catalog on Postgres and
  counts them from `pg_stat_statements` ([load-test.md](load-test.md#run-it)).
- **`perf:compare`** runs the fleet scenarios twice on the same templates and machine: first
  against a released version (`--baseline`, default `0.25.5`), then against this checkout. It
  writes `compare.md` side by side, with the T4 verdict. By default the release is installed once
  under `results/releases/<version>` and run under Bun, like this checkout. With
  `--release-runtime npx` it runs through `npx` under Node, as `npx` users run it. Every ratio then
  also compares runtimes, and recent releases need Node 24 or newer.
- **Settings** go to the server by their registry names (`PUBLISHER_…`). 0.25.0 and later read
  those names, so `--server-env` works the same against both builds.

## What limits accuracy

- **Client and server share the machine.** k6, the Publisher process, its package-load worker and
  DuckDB compete for the same cores, and nothing else should be running. The report records load
  average for that reason; a run whose start load average is well above zero is suspect.
- **One package-load worker by default.** `PACKAGE_LOAD_WORKERS` defaults to 1, so concurrent loads
  queue for the worker: `loads` at concurrency 2 and 4 measures that queue as much as compile speed.
  Re-run with `--server-env PACKAGE_LOAD_WORKERS=4` to see the pool's effect.
- **DuckDB and OS caching.** Parquet files are read through the OS page cache and DuckDB's own
  caches; after warm-up the queries measure warm reads, not first reads. Each package also has its
  own DuckDB connection, so concurrent queries against one package may serialize there.
- **First load vs. warm.** The server boot and the first load of each package (JIT, module loading,
  extension loading) happen before any measured run, and warm-up absorbs the rest. Boot time is in
  the context table; a cold first load is not measured separately.
- **Register includes a copy.** A register copies the package directory, data included, into the
  server root, so it scales with data size (18 MB at 1M rows) as well as model size. Reload re-reads
  the package from its location as well.
- **Closed-loop latency.** `loads` and `queries` use constant-vus, so latency there is measured at
  saturation; for latency at a given offered load use `mixed`'s baseline window, which is an open
  model.
- **Short windows.** At a 10–20 s window a heavy op contributes few samples and its p95/p99 is
  noisy; the baseline uses 60 s, and large packages need 120 s or more for enough reloads.

## Baseline

Recorded on 2026-11-08 with `perf:baseline` (all three scenarios, medium preset, 60 s per run, 3
warm-up rounds), against Publisher 0.12.5 at `main` (`3c3ef1bd8`, after the architecture refactor).
The October figures are the first baseline (Publisher 0.9.7, 2026-10-12, same machine). Latencies are
client-side `http_req_duration` in ms; every run finished with 0 % errors, no dropped iterations and
no load errors.

| item         | value                                                                                                                     |
| ------------ | ------------------------------------------------------------------------------------------------------------------------- |
| machine      | Apple M5 Pro, 18 cores, 48 GiB, macOS (Darwin 25.5.0 arm64)                                                               |
| runtimes     | Bun 1.4.2, Node v24.6.0, k6 v2.0.0                                                                                        |
| server knobs | defaults: `PACKAGE_LOAD_WORKERS=1`, `PUBLISHER_MAX_CONCURRENT_QUERIES=32`                                                 |
| load average | 3.3 at the start, 3.4 at the end (1 min). Not idle (other sessions were open), so treat differences under ~10 % as noise. |
| packages     | storefront: 6 files, 0.9 MB. gen (medium): 10 Malloy files, 112 KB of Malloy, 1M fact rows (18 MB parquet)                |

**Queries are not comparable with October.** Before this run the query mix picked each op's query
text by its slot in the schedule, which skipped some texts entirely (gen's `report_get` always
fetched the same report, and two of gen's eight sources never got a cheap or medium query). The mix
now covers every text, which lowers throughput; October's query numbers had the same skew. Loads are
unaffected and compare directly.

### Loads

| target     | op       | c1 req/s | c1 avg (Oct) | c2 avg (Oct) | c4 avg (Oct) | c4 p95 (Oct) |
| ---------- | -------- | -------: | -----------: | -----------: | -----------: | -----------: |
| gen        | register |     1.28 |    726 (950) |  1107 (1377) |  2251 (2687) |  2395 (3584) |
| gen        | reload   |     1.42 |    706 (940) |  1134 (1497) |  2221 (2766) |  2344 (3636) |
| storefront | register |     5.12 |    187 (241) |    318 (408) |    636 (747) |          721 |
| storefront | reload   |     5.66 |    177 (216) |    274 (374) |    548 (691) |          599 |

A large-preset register (593 KB of Malloy), timed sequentially in a profiling window, takes 3.3 s
(October: 5.6 s). Loads still serialize: throughput is nearly flat from 1 to 4 concurrent loads while
latency grows with concurrency, because loads queue for the single package-load worker. The server's
own phase metric (`publisher_package_load_phase_duration_ms`) puts ~89 % of a medium load in that
worker: 568 of 637 ms.

### Queries

Closed loop (`constant-vus`), 60 s per row. Each cell is that op's `req/s · p95 ms`; `total` is every
op together.

| target     | VUs | total req/s |  query_cheap | query_medium | query_heavy |  report_get |
| ---------- | --: | ----------: | -----------: | -----------: | ----------: | ----------: |
| storefront |   1 |         288 |  115.2 · 1.8 |  100.8 · 2.8 | 57.6 · 19.4 |   7.2 · 0.3 |
| storefront |   4 |         418 | 167.3 · 20.2 | 146.4 · 20.7 | 83.7 · 34.5 |  10.5 · 1.8 |
| storefront |  16 |         437 | 174.9 · 70.1 | 153.1 · 71.5 | 87.5 · 75.6 |  10.9 · 3.6 |
| storefront |  32 |         431 |  172.5 · 164 |  150.9 · 172 |  86.3 · 173 | 10.8 · 62.0 |
| gen        |   1 |          53 |   21.3 · 5.6 |  18.7 · 15.8 |  10.7 · 107 |   1.3 · 0.4 |
| gen        |   4 |          53 |   21.3 · 147 |   18.7 · 157 |  10.7 · 253 |   1.3 · 0.7 |
| gen        |  16 |          52 |   21.0 · 479 |   18.3 · 494 |  10.5 · 611 |   1.3 · 0.6 |
| gen        |  32 |          52 |  20.8 · 1271 |  18.2 · 1138 | 10.4 · 1159 |   1.3 · 452 |

storefront levels off at ~435 req/s from 4 VUs; gen does not scale past one VU at all (~53 req/s at
every concurrency), and its latency grows linearly with the VU count.

### Mixed

Queries at 10 req/s (open model), 60 s without loads, then 60 s with one VU reloading the queried
package and one VU registering, reloading and deleting a copy of the other package. p95 ms, with
October's in parentheses where comparable.

| target     | op           | p95 base | p95 under load (Oct) |  p95 × (Oct) |
| ---------- | ------------ | -------: | -------------------: | -----------: |
| storefront | query_cheap  |      7.6 |           74.1 (167) |  9.8× (26.7) |
| storefront | query_medium |      9.7 |           66.6 (163) |  6.9× (18.1) |
| storefront | query_heavy  |     37.7 |           72.9 (174) |   1.9× (4.5) |
| storefront | report_list  |      1.9 |          55.7 (97.9) | 28.8× (68.0) |
| storefront | report_get   |      2.0 |           21.6 (124) | 11.0× (72.9) |
| gen        | query_cheap  |     17.7 |           66.0 (169) |  3.7× (12.2) |
| gen        | report_get   |      1.5 |                 65.0 |        42.9× |

### Router

`bun run perf:router --sources N` (in `packages/server`): what today's routing decision
(`ModelServing.run`) costs per query, in process, on the
[R4 harness](../packages/server/tests/component/r4/harness.ts)'s real build-and-bind path. It has no
HTTP, so it isolates the routing from transport. Materialization v2 replaces this chain with a
variant router, and its phase 1 is held to these numbers. The numbers below were recorded on an
earlier serve shape; a rerun measures the served copy. The script is
[`tests/perf/router_bench.ts`](../packages/server/tests/perf/router_bench.ts); `--rows`,
`--iterations` and `--sources` take `--name value` or `--name=value`.

The workload is a 200,000-row fact table with a `join_one` to an unstored dimension table. `--sources
N` declares N persisted sources over the fact table, all bound. Queries read the first, so the stored
table holds the same rows as its source and served minus live is roughly the routing overhead.
`cheap` is one aggregate, and `grouped` a group-by. `miss` goes through the unstored join, which the
serve shape cannot carry, so the storage variant fails to compile and the query runs live; the run
checks it reports no tier, so a storage run that fell back would fail it. *Warm* keeps the bindings,
so the serve shape stays memoized. *Cold* re-sets them before each query, outside the stopwatch, so
the timed query compiles the shape.

Each path runs on its own fixture, so measuring one never disturbs another's state, and each
iteration times live, warm and cold in a rotating order, so no path is always measured first. The
logger is raised to `error` while timing, so no log line falls inside the stopwatch.

Recorded on 2026-11-11 with `bun run perf:router --sources 1`, `8` and `32` (defaults: 200,000 rows,
30 iterations after 5 warm-up each), on the same machine as above but under load (load average
about 6), so treat sub-millisecond differences as noise. Each cell is `median · p95` ms, with served
minus the live median in parentheses.

| sources | query   | live        | served, warm         | served, cold          |
| ------: | ------- | ----------- | -------------------- | --------------------- |
|       1 | cheap   | 2.09 · 3.03 | 2.82 · 4.94 (+0.74)  | 5.00 · 6.80 (+2.92)   |
|       1 | grouped | 2.58 · 2.88 | 3.22 · 4.00 (+0.65)  | 4.62 · 5.78 (+2.04)   |
|       1 | miss    | 2.85 · 4.10 | 3.24 · 4.65 (+0.39)  | 4.85 · 6.48 (+2.00)   |
|       8 | cheap   | 1.00 · 1.46 | 1.50 · 2.02 (+0.50)  | 3.95 · 8.15 (+2.95)   |
|       8 | grouped | 2.40 · 3.20 | 3.01 · 3.97 (+0.61)  | 5.54 · 8.76 (+3.14)   |
|       8 | miss    | 3.09 · 4.21 | 3.29 · 4.31 (+0.19)  | 5.71 · 6.88 (+2.62)   |
|      32 | cheap   | 1.46 · 2.40 | 1.95 · 3.39 (+0.49)  | 8.79 · 13.19 (+7.33)  |
|      32 | grouped | 2.63 · 3.56 | 3.07 · 4.77 (+0.44)  | 9.25 · 11.59 (+6.62)  |
|      32 | miss    | 2.65 · 3.31 | 3.04 · 3.60 (+0.38)  | 8.59 · 11.04 (+5.93)  |

- **The warm decision is cheap:** under a millisecond at every size (+0.2 to +0.7 ms).
- **Compiling the serve shape grows with the package**, because it is compiled over every binding:
  about 2 to 3 ms of overhead at 1 and 8 sources, and 6 to 7 ms at 32. With binding installation
  now outside the stopwatch this is the compile alone.
- **A miss pays for the failed variant compile:** cold, about the same as a hit's compile; warm,
  under half a millisecond. A router that compiles several variants per query pays the cold cost
  once per variant it rules out.

An earlier recording (same day, unloaded machine, paths measured in a fixed order with the logger on)
put warm overhead at 0.1 to 0.6 ms and cold at 1 to 6 ms. The shape of the result is unchanged; the
absolute numbers here are higher mainly because of the load, so rerun on a quiet machine before
gating phase 1 on them.

Not covered yet: database routing (the manifest tier) and pre-aggregation rollups. They need a
package directory and the rollup companion model, so they come with the variant router itself.

### What the baseline shows

- **Loads got faster, and they no longer stall the server.** A medium load is ~25 % faster, a large
  one ~40 %. The persist build plan and render-tag validation, which ran on the main thread in
  October and blocked it for up to 1.1 s, now cost the main thread almost nothing. During loads,
  cheap-query p95 rises 3.7–10× (October: 12–27×). Report reads are the exception: their p95 still
  rises 11–43×, from 1–2 ms to 22–65 ms.
- **Loads still serialize** on the single package-load worker, where compiling accounts for ~89 % of
  a load.
- **Query throughput per package is capped by its single DuckDB connection.** From 4 VUs up (gen:
  from 1) the connection has a query running 100 % of the time and the in-flight count equals the
  VU count, while the server uses 3.8 (storefront) to 10 (gen) of 18 cores.

[performance-profile.md](performance-profile.md) attributes each of these to code, with the tooling
to reproduce it, and ranks what to change.

## Storage destinations: memory, threads and cache validation

How a storage destination's own DuckDB settings change a read of a large stored table from object
storage: `duckdb.destinationMemoryLimit`, `duckdb.destinationThreads` and
`duckdb.destinationCacheValidation` (see [configuration.md](configuration.md)). Each sets one value on
the destination's DuckDB instance only, so it can be raised without raising every package sandbox.

### Run it

From `packages/server/k6-tests`:

```bash
bun run perf:destination-read --rows 45000000 --delay-ms 100
```

It drives DuckDB directly with the statements Publisher issues on a destination's instance; the server
is not involved. It writes a Parquet file shaped like a stored table (`--rows` rows, about 91k a row
group, the shape 32MB row groups give a narrow table) and serves it over HTTP with `--delay-ms` before
every request, standing in for an object store's round trip. It reads the file on a fresh DuckDB
instance per configuration, so each starts with an empty cache: a distinct count over a 2M-value
column, one over the unique column, then both again. Each output line is one statement, a JSON
object with its `config` and `statement` labels, its time in `seconds`, the `get` and `head` requests it
made, and `peakSpillMB`, the most spill seen in its temp directory; the table below uses those labels. It needs
about 1 GB of free disk for the file and the spill.

### Result

DuckDB 1.5.5, Apple M-series host (18 CPUs), 45M rows in 489 row groups (645 MB), 100 ms a request.

| config | statement | seconds | get | head | peakSpillMB |
| --- | --- | --- | --- | --- | --- |
| 768MB, 4 threads | distinct sub_id (2M values), first | 14.23 | 490 | 1 | 154 |
| 768MB, 4 threads | distinct obs_id (every row), first | 14.53 | 490 | 1 | 150 |
| 768MB, 4 threads | distinct sub_id, again | 14.82 | 490 | 1 | 155 |
| 768MB, 4 threads | distinct obs_id, again | 14.42 | 490 | 1 | 147 |
| 768MB, 16 threads | distinct sub_id (2M values), first | 4.24 | 490 | 1 | 122 |
| 768MB, 16 threads | distinct obs_id (every row), first | 5.46 | 490 | 1 | 262 |
| 768MB, 16 threads | distinct sub_id, again | 4.49 | 490 | 1 | 133 |
| 768MB, 16 threads | distinct obs_id, again | 6.28 | 490 | 1 | 283 |
| 2GB, 16 threads | distinct sub_id (2M values), first | 3.75 | 490 | 1 | 0 |
| 2GB, 16 threads | distinct obs_id (every row), first | 3.77 | 489 | 1 | 0 |
| 2GB, 16 threads | distinct sub_id, again | 0.38 | 0 | 1 | 0 |
| 2GB, 16 threads | distinct obs_id, again | 0.49 | 0 | 1 | 0 |
| 2GB, 16 threads, NO_VALIDATION | distinct sub_id (2M values), first | 3.62 | 490 | 1 | 0 |
| 2GB, 16 threads, NO_VALIDATION | distinct obs_id (every row), first | 3.72 | 489 | 16 | 0 |
| 2GB, 16 threads, NO_VALIDATION | distinct sub_id, again | 0.27 | 0 | 0 | 0 |
| 2GB, 16 threads, NO_VALIDATION | distinct obs_id, again | 0.32 | 0 | 0 | 0 |

- **At 768MB nothing stays cached.** Even the 2M-value distinct count spills, and every repeat read
  fetches all 490 ranges again, so a repeat costs what a first read does. A table read this way is slow
  on every statement, not only the first.
- **Threads put more requests in flight.** At 16 a first read takes 4.2 s instead of 14.2 s, the same
  490 requests. The time is the round trips, not CPU.
- **At 2GB nothing spills and the cache holds.** A repeat read makes no range request, the distinct
  count over all 45M values included.
- **Validation is one request per file per statement** even when everything is cached; `NO_VALIDATION`
  drops it. At 100 ms a request that is about a third of what a cached read has left.

Fewer, larger row groups cut the request count itself; this run does not vary them.

## DuckDB memory: the limit and the process

`duckdb.memoryLimit` (and an admin load's `admin.memoryLimit`) bounds what DuckDB holds, as
`duckdb_memory()` reports it. It does not bound the process. On Linux DuckDB allocates through its
bundled jemalloc, and memory DuckDB frees goes back to jemalloc, not to the operating system. DuckDB
returns it in three ways:

- each of its own worker threads flushes its allocator after it has been idle for half a second. In
  DuckDB 1.5 every idle worker did; from 2.0 only one that ran a task since its last flush does, which
  leaves much of what others freed (see "While queries run" below);
- a single release larger than `allocator_bulk_deallocation_flush_threshold` flushes every allocator
  arena in the process and trims the system heap;
- jemalloc's background threads, which DuckDB leaves off by default, and turns off for the whole
  process whenever any DuckDB instance closes.

A session that runs with one thread, as an admin table load does, has no worker threads, so the first
never happens, and DuckDB's default threshold of 512 MiB is rarely crossed by one release. Each
statement's hash tables are freed after it and stay resident, so the process grows statement by
statement while DuckDB's own accounting stays under the limit, until the kernel kills it.
`duckdb.bulkDeallocationFlushThreshold` sets the threshold (64MB by default) on every DuckDB instance
Publisher opens, as an instance option, so connections Malloy locks as they open (package sandboxes,
and an environment `duckdb` connection that has `setupSQL` and no attached database, whose
configuration no `SET` reaches once locked) take it too; and on every session Publisher sets up. macOS
and Windows use the system allocator, so the effect, and the run below, are Linux's.

**Many instances.** Each instance's `memory_limit` is fixed when it opens. Unset, `duckdb.memoryLimit`
is derived: half the memory ceiling (`memory.maxBytes`, else the cgroup limit, else the host's memory)
divided by `duckdb.memoryBudgetInstances` (8), never below 128 MiB; a storage destination may hold the
whole half. A cap is only as good as the instance count it was sized for: a server whose limit was set
to `768MB` grew to about 110 instances (a sandbox per loaded package version, and the environment,
destination and metadata instances), about 84 GB of caps in an 8 GiB pod, and reached the pod's cap
with an 18 MB JavaScript heap, since no instance frees its caches while idle. Once the boot load is
done, the server sums the caps of the instances it holds (open, still opening, held outside the
cache, or dead and not yet closed), and warns, and `/status` reports `duckdbMemoryOvercommit`, when the sum exceeds the ceiling,
whether the limit was set by the operator or derived.

**While queries run.** On Linux the server flushes the allocator itself: every 5 seconds while DuckDB
queries run (builds and drift checks included), and once more 5 to 10 seconds after they stop. An idle
server runs no flush. It is the governor's flush, below, on the same private instance, and one runs at a
time; `publisher_memory_releases_total{action="periodic_flush"}` counts it. Measured with DuckDB alone
on a 4-CPU Linux runner, 31 instances, 16 clients for 30 s, the median of three runs, private memory:

|                          | under load | idle 15 s after | queries a second | p95     |
| ------------------------ | ---------- | --------------- | ---------------- | ------- |
| 1.5.5                    | 602 MiB    | 220 MiB         | 21.5             | 1448 ms |
| 2.0.1                    | 686 MiB    | 529 MiB         | 23.4             | 1229 ms |
| 2.0.1, flushed every 5 s | 294 MiB    | 192 MiB         | 23.4             | 1239 ms |

On the whole server the gain is at idle: in the load test's D6 (docs/load-test.md), idle private memory was
732 to 739 MiB with the flush in three runs, 864 to 1166 MiB without it in five, and 682 to 797 MiB on
0.29.1 (DuckDB 1.5.5) in eight. Memory under load did not clearly change there.

A flush took 20 to 242 ms, on one of the [native workers](deployment.md#the-native-worker-pool) every
DuckDB call shares. DuckDB's `allocator_background_threads` did as well until any instance closed, which
turns it off for the whole process (433 MiB idle), and a package version replaced closes one.

**Under pressure.** The memory governor (`memory.maxBytes`) gives memory back while it refuses loads.
Each pass first stops the package-load workers that have no job: a worker keeps its own JS heap, 24 to 43
MiB each in the load test's S7 with four, and an idle one can go minutes without collecting it. The next load
starts one again. The rest is DuckDB's.
Measured with the 0.23.0 image on Linux, six in-memory instances idle after their work held 1570 MiB of
anonymous memory. Changing `memory_limit` on any instance flushes every allocator arena in the process,
so a private one-thread instance setting its own limit brought that to 1083 MiB, whether or not the six
were locked. Lowering each of the six instances' own `memory_limit` and restoring it, which evicts what
DuckDB holds, brought it to 166 MiB; closing them frees all of it. DuckDB refuses a `SET` on a locked
instance, though, and every package sandbox and environment connection is locked: so the governor
flushes on every pass, squeezes only the idle unlocked instances (a build's, an admin load's), holding
every session's statement gate on the instance from before the limit is lowered (the eviction and spill
can take seconds) until it is restored, so none of them runs a statement under the squeezed limit, and,
once pressure has lasted a minute, unloads the least recently used idle package version that is not
its package's `latest`, which closes its sandbox.

### Run it

From `packages/server`, in a Linux container capped as a pod is, so an over-limit run is killed rather
than swapped:

```bash
docker run --rm --memory=4g --memory-swap=4g \
  -e PUBLISHER_DUCKDB_BULK_DEALLOCATION_FLUSH_THRESHOLD -v "$PWD/../..":/src -w /src/packages/server \
  oven/bun:1.4.4 bun run perf:keyed-replace-memory --stored 18558380 --replace 4940000
```

It builds a keyed DuckLake table of `--stored` rows and a Parquet object holding `--replace` of them,
then, in a fresh process, runs the load Publisher runs for a keyed `replace` (`mergeIntoTable`) on a
session set up as an admin load's is: the session funnel, `applyLoadSessionSettings`, one thread,
`--memory-limit` (2GB). A second connection polls `duckdb_memory()` while it runs. It prints the load's
time, the most memory the process held (and of that, anonymous memory), and the most DuckDB accounted
for. Set `PUBLISHER_DUCKDB_BULK_DEALLOCATION_FLUSH_THRESHOLD` to compare thresholds.

### Result

DuckDB 1.5.5, linux/arm64 container capped at 4 GiB on an Apple M-series host, `memory_limit` 2GB, one
thread. A keyed `replace` of 8M rows into a 14M-row table, a fresh table each run:

| flush threshold | outcome | most memory the process held | load time |
| --- | --- | --- | --- |
| 512MB (DuckDB's default) | killed at the 4 GiB cap, twice | over 4.0 GiB | — |
| 256MB | killed at the 4 GiB cap | over 4.0 GiB | — |
| 128MB | finished | 2.7 GiB | 20.4 s |
| 64MB | finished | 2.5 GiB | 20.2 s |
| 32MB | finished | 2.7 GiB | 22.2 s |

- **DuckDB stayed within its limit throughout.** `duckdb_memory()` peaked at 1.9 GiB in every run; the
  process went from 1.5 GiB after staging the object to over 4 GiB, a step a statement. With no cap
  the same default run reached 7.6 GiB.
- **The allocator, not the operating system's malloc, keeps it.** Changing glibc's mmap threshold or
  arena count, or preloading a separate jemalloc, left the run killed: DuckDB's allocations never pass
  through them. `allocator_flush_threshold` did not help either; only worker threads read it.
- **Flushing cost nothing measurable** between 32MB and 128MB.

At the bench's default size, 18,558,380 stored rows and a 4,940,000-row replace (the command above), in
the same container: at 512MB the load was killed at the 4 GiB cap; at 64MB it deleted 13,618,380 rows in
19.4 s, the process peaking at 2.8 GiB while `duckdb_memory()` peaked at 1.9 GiB.
