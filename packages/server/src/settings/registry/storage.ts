// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import fs from "fs";
import os from "os";
import { setting } from "../setting";
import { boolean, integer, oneOf, string } from "../types";

/**
 * The whole CPUs a cgroup CPU quota allows, from a quota and period in
 * microseconds; undefined for no quota (v2 `max`, v1 `-1`) or text that is not
 * one. A fractional quota rounds up: half a CPU still runs one thread.
 */
export function cgroupCpuLimit(
   quota: string | undefined,
   period: string | undefined,
): number | undefined {
   const limit = Math.ceil(Number(quota) / Number(period));
   return Number.isFinite(limit) && limit >= 1 ? limit : undefined;
}

/** The CPUs the cgroup CPU quota allows (v2, else v1); undefined for none. */
function cgroupQuota(): number | undefined {
   const reads: (() => [string | undefined, string | undefined])[] = [
      // cgroup v2: "<quota> <period>", or "max <period>" for none.
      () => {
         const [quota, period] = fs
            .readFileSync("/sys/fs/cgroup/cpu.max", "utf8")
            .trim()
            .split(/\s+/);
         return [quota, period];
      },
      // cgroup v1: the quota is -1 for none.
      () => [
         fs.readFileSync("/sys/fs/cgroup/cpu/cpu.cfs_quota_us", "utf8").trim(),
         fs.readFileSync("/sys/fs/cgroup/cpu/cpu.cfs_period_us", "utf8").trim(),
      ],
   ];
   for (const read of reads) {
      try {
         return cgroupCpuLimit(...read());
      } catch {
         // Not this cgroup version, or not Linux.
      }
   }
   return undefined;
}

/**
 * The CPUs this process may run on: the host's (its CPU affinity), bounded by
 * a cgroup CPU quota when the container sets one, as DuckDB bounds its own
 * default. `os.availableParallelism()` reports the node's cores inside a
 * CPU-limited container.
 */
export function availableCpus(): number {
   const cpus = os.availableParallelism();
   const quota = cgroupQuota();
   return quota === undefined ? cpus : Math.min(cpus, quota);
}

/** The configuration design's `duckdb`, `ducklake`, `persist`, `materialization` table. */
export const storage = [
   setting({
      key: "duckdb.extensionFetchPolicy",
      type: oneOf(["on-demand", "local-only"]),
      default: "on-demand",
      description:
         "on-demand installs a missing DuckDB extension on first use; local-only never reaches the network.",
      notes: "Whether the server may fetch DuckDB extensions from the network at runtime. `on-demand`: a missing extension is installed on first use (unchanged prior behavior). `local-only`: never install, and disable DuckDB's implicit auto-install \u2014 a locally-present (e.g. image-baked) extension still loads, but a missing one fails with an actionable error naming the extension. Use `local-only` for air-gapped / pinned-image deployments. See [ducklake.md](ducklake.md#duckdb-extension-provisioning).",
      aliases: { env: ["EXTENSION_FETCH_POLICY"] },
   }),
   // The sizes below are strings because DuckDB parses them (`1GB`);
   // assertDuckDBResourceConfig checks them at boot.
   setting({
      key: "duckdb.memoryLimit",
      type: string(),
      description:
         "memory_limit of every DuckDB session, as a DuckDB size (1GB), or off; unset warns at boot.",
      notes: "DuckDB `memory_limit` applied to **every** DuckDB session and instance Publisher owns, as a flat value (`1GB`, `512MB`) passed to DuckDB verbatim. `off` or unset leaves DuckDB's own default, which is roughly 80% of the container's memory computed **per instance** \u2014 so N instances in one process commit N times that share, and the kernel kills the process while each of them still believes it is inside its budget. Measured in a 3 GiB container: three instances each reported a 2.3 GiB limit, 6.9 GiB of committed budget against 3 GiB of real memory. **Sizing:** the divisor is not a number of builds. Count 1 metadata store + 1 serve-shape gate session + 1 environment lookup funnel + one sandbox per loaded package \u00d7 `PUBLISHER_PACKAGE_LOAD_WORKERS` (package loads run in `worker_threads`, so same address space and same cgroup) + one per in-flight materialization build, and nothing bounds concurrent builds. Budget roughly (container memory \u2212 resident baseline) \u00f7 that count. DuckDB does not reserve the limit up front, so an idle instance costs far less than its budget \u2014 the limit caps what it may reach, and it is the sum of the caps that has to fit. Too low fails a query with a DuckDB out-of-memory error and leaves the process up, which is the intended trade against losing the pod and every package on it. An instance a fatal error abandons is never closed, so it keeps up to this limit until a restart: the abandon cap holds connections down, not memory, and the worst case is the abandoned count times this limit on top of the live instances. Unset, each may hold about 80% of the container, so set it, and alert on any non-zero `publisher_duckdb_abandoned_instances`. Validated at startup.",
      aliases: { env: ["PUBLISHER_DUCKDB_MEMORY_LIMIT"] },
   }),
   setting({
      key: "duckdb.threads",
      // A thread count or `off`.
      type: string(),
      // Never more than DuckDB's own default would start: on a host or
      // container with fewer than four CPUs, a flat 4 would raise each pool.
      default: () => String(Math.min(4, availableCpus())),
      defaultText: "`4`, or the CPUs available when fewer",
      description:
         "Threads each DuckDB instance starts with, unless its connection sets threads, or off.",
      notes: "The size of the thread pool each DuckDB instance Publisher opens starts with, unless the connection sets its own `threads`. DuckDB's own default is one thread per core **per instance**, and Publisher opens many instances in one process: one sandbox per loaded package (and per version), one per file-backed DuckDB, DuckLake or Azure connection, one per in-flight materialization build, plus the metadata store. Measured on an 18-core host: about 15 threads per loaded package. The pools are fixed when each instance opens, so they add up, and the process fails when they reach the thread limit (`kern.num_taskthreads`, 12,288 per process on macOS; on Linux the cgroup `pids.max`, which Kubernetes and `docker run --pids-limit` often set to a few thousand): DuckDB reports `thread constructor failed: Resource temporarily unavailable`, and under Bun the process aborts with `panic: A C++ exception occurred`, taking every package with it. **Sizing:** count the instances as for `PUBLISHER_DUCKDB_MEMORY_LIMIT` and keep (instances × this) well under the limit. A higher value buys parallelism within one large local query (a scan of package-local Parquet or CSV); a dashboard's small queries rarely use more than a few threads. The default is `4`, or the CPUs the process may use when fewer (the host's, bounded by a cgroup v1 or v2 CPU quota), so it never starts a larger pool than DuckDB itself would. `off` restores DuckDB's one-per-core default, the behaviour before this setting existed. Applies at instance open, so a change takes effect for instances opened after a restart. Validated at startup.",
      aliases: { env: ["PUBLISHER_DUCKDB_THREADS"] },
   }),
   setting({
      key: "duckdb.sessionsPerDestination",
      type: integer({ min: 1 }),
      // Unset, the server derives it from the native pool at startup
      // (destination_sessions.ts), which only the runtime can tell.
      defaultText:
         "half the native worker pool (`8` under the Docker image's `UV_THREADPOOL_SIZE=16`), at least `1`, and at most `query.maxConcurrent` when that is above `0`",
      description:
         "DuckDB sessions each storage destination serves reads on at once; 1 runs them one at a time.",
      notes: "How many sessions each DuckLake storage destination keeps on its one DuckDB instance, so that many statements over the destination (a dashboard's stored reads) run at once instead of one after another. The sessions share the instance's `memory_limit`, `threads`, attach and lockdown. Environment connections keep their one session. `1` restores the behaviour before this setting: every statement over a destination waits for the one before it. **The ceiling is the native worker pool** (`UV_THREADPOOL_SIZE`, `GOMAXPROCS` or the CPUs, see [deployment.md](deployment.md#the-native-worker-pool)): every blocking DuckDB call in the process runs on it, so sessions beyond it only queue there. The default is half of it, so one busy destination leaves workers for the others, package sandboxes and builds. Once the boot load is done, the server warns if the sessions summed over every destination of every environment could exceed the pool (a ceiling: a destination joins its sessions as reads arrive), and again, at most every 10 minutes, when a destination added later raises that sum; never at `1`. **Catalog connections:** each running statement holds one Postgres backend of the destination's catalog, so a destination opens about `min(this, native pool) + 1` backends per worker at peak, and DuckDB's postgres extension keeps them open, idle, for 60 s after a burst. Size it against the catalog's `max_connections`, times workers, times destinations. **Memory:** statements that used to queue now run together within one `memory_limit`. With `PUBLISHER_DUCKDB_MEMORY_LIMIT` unset, each instance sizes its own limit from the container, so heavy concurrent reads can exhaust it and the process be OOM-killed; set the memory limit before raising this. A destination edit drains the old generation's sessions while the new one serves, so up to twice this per destination for that time. **No per-session interrupt:** db-duckdb cannot cancel one session's statement, so a statement abandoned by its caller (a timeout) holds its session until it finishes, and reads picked onto that session wait behind it ([malloydata/malloy#3298](https://github.com/malloydata/malloy/issues/3298)). Read at startup; a positive integer.",
   }),
   setting({
      key: "duckdb.storageReadStats",
      type: boolean(),
      default: true,
      description:
         "Measure each query a storage destination answers (HTTP requests, bytes, row groups) into its access record.",
      notes: "Every query a storage destination answers gets a `storageRead` block in its access record (see [access-record.md](access-record.md#storageread)): the HTTP requests and bytes it fetched, the row groups and files it read, and the time it waited for a DuckDB session of the destination. Each destination's DuckDB instance logs its HTTP requests and its Parquet row-group reads to its own in-memory log, switched on before the instance is locked; as each statement of a query ends, its result goes back at once and, before the session is handed on, one statement on that session reads the query's rows back; when no other read in flight is on that instance, or could yet be, the log is emptied there too. The access record is written once that is done, a few milliseconds after the response. **Cost:** measured over a 45M-row stored table of 366 row groups, reading the query's rows back took 5 to 12 ms and emptying the log 2 to 8 ms, both after the response, on the session the query still held: the caller does not wait for them, and the next statement on that session does. Warm, query times with the setting on and off were the same within run-to-run noise. Cold, a query making 733 HTTP requests had a median of 357 ms on and 334 ms off over 26 runs each, inside a run-to-run spread of more than 100 ms, which is DuckDB writing a log row per request while the query runs; a query making 367 requests showed no difference. The log holds one row per HTTP request and per Parquet row group, and rows for other operators' events such as a hash join's, until it is emptied; a destination whose reads keep overlapping empties it once it holds 20,000 rows (about 20 MB) or a read of it fails, and a query that held a session while that happened records `storageReadUnavailable: \"log_emptied\"` rather than a short count. **The log holds each request's URL and headers, so a signed request's credentials** (an S3 `Authorization` signature, a session token), in the instance's memory only, readable by no caller or author SQL (see access-record.md). It runs on every query rather than a sample, so that a slow query is always measured. The same setting adds `storedTable` (the stored table's Parquet files, bytes and row groups) to a `storage=` build's `materialization.build.finished`, read in a read-only session of its own after the build: one attach of the destination and one footer read per file. Off, nothing is logged or read, the access record carries no `storageRead`, and the build event no `storedTable`. Read when a destination's DuckDB instance opens: a change takes effect on the next instance (a restart, or a destination edit).",
   }),
   setting({
      key: "duckdb.tempDirectory",
      type: string(),
      description: "Directory DuckDB spills to.",
      notes: "Where DuckDB spills. A materialization build overrides this with its own disposable working directory (unique per build, removed with the build); every other session and instance uses this. Unset leaves DuckDB's default of `.tmp` relative to the process working directory, whose default `max_temp_directory_size` is 90% of whatever filesystem that lands on \u2014 on a container with no ephemeral-storage limit, the node's shared disk. Created at startup if missing, since `SET temp_directory` accepts a path that does not exist and only fails at the first spill. Unlike the memory limit there is no `off` sentinel, because a directory named `off` is a legal path. A `storage=` build pushes its SQL to the source warehouse and streams the result into the destination with nothing to spill. Local compute, and so spill, is the chained-build and serve paths.",
      aliases: { env: ["PUBLISHER_DUCKDB_TEMP_DIRECTORY"] },
   }),
   setting({
      key: "ducklake.rowGroupSizeBytes",
      type: string(),
      description:
         "Bytes DuckLake buffers per column before flushing a Parquet row group (16MB).",
      notes: "Bytes DuckLake buffers per Parquet row group before flushing, applied as a **catalog** option on each writable lake at attach. Unset issues nothing and leaves DuckLake's default of 122,880 ROWS. A DuckLake write buffers a whole row group per COLUMN, so its memory is driven by the table's width rather than its row count, and `PUBLISHER_DUCKDB_MEMORY_LIMIT` does not bound it \u2014 those buffers sit outside the buffer manager, so a low limit and a large row group OOM together. Measured on a 72-column, 5M-row write, sampling cgroup `memory.stat` anon: 2772 MiB at the default, 1530 MiB at `64MB`, 1006 MiB at `16MB`. Bytes rather than a row count because one row count cannot suit a 9-column and a 110-column table at once; the byte form derives rows-per-group from the data actually buffered, so it tracks width with nobody estimating it. Smaller is not free: more row groups cost Parquet metadata and read-side pruning quality, and the read cost has not been measured here. Requires `preserve_insertion_order=false`, which Publisher sets on the attaching session \u2014 DuckLake plans its copy parallel unconditionally and does not honour insertion order regardless (measured: 15 adjacent inversions per 1.5M rows with it on, 10 with it off), so the guarantee being waived is not one that was being provided. Written to `ducklake_metadata`, so it outlives the connection and is seen by every writer of that lake; skipped on a read-only attach. A catalog that refuses the option is logged and attaches anyway. Validated at startup.",
      aliases: { env: ["PUBLISHER_DUCKLAKE_ROW_GROUP_SIZE_BYTES"] },
   }),
   setting({
      key: "ducklake.targetFileSizeBytes",
      type: string(),
      description:
         "Size a DuckLake Parquet file grows to before rotating (256MB).",
      notes: "Bytes DuckLake writes into one Parquet file before rotating to the next, applied as a **catalog** option on each writable lake at attach. Unset issues nothing and leaves DuckLake's own default of roughly 512MB. A separate term from `PUBLISHER_DUCKLAKE_ROW_GROUP_SIZE_BYTES`, not a replacement: that bounds the per-column buffer _within_ a file, this bounds how much of the file stays resident. Writing to object storage, DuckDB copies each multipart part into a buffer it allocates itself and holds it until the file completes, so a file's bytes are resident however they are grouped inside it \u2014 and `PUBLISHER_DUCKDB_MEMORY_LIMIT` bounds neither, since both sit outside the buffer manager. The same write to a local path streams and shows none of this, so the cost is invisible to testing that does not target a cloud destination. Measured on a 72-column, 20M-row DuckLake write to GCS, all cells in one batch: 650 MiB at DuckLake's default, 550 MiB at `512MB`, 373 MiB at `256MB`, 262 MiB at `128MB`, 255 MiB at `64MB`. **Pick the largest value that clears your memory ceiling, not the smallest** \u2014 memory is the only axis where smaller wins and it stops improving below ~`128MB`, while write throughput, full-scan time and catalog size all get worse (a full scan measured 13.0s at `512MB` against 21.6s at `64MB`; the catalog holds one row per file per column, in a database every writer of that lake shares). Where sources carry a required equality filter, scan time is the least binding of the three: a selective lookup ran in 17\u201363 ms at every size tested. Unlike the row-group bound it does **not** require `preserve_insertion_order=false`, and the order the two are applied in does not matter. Written to `ducklake_metadata`, so it outlives the connection and is seen by every writer of that lake; skipped on a read-only attach. **Unsetting this variable does not revert it** \u2014 the last value written stays in the catalog; to change it back, run `CALL <lake>.set_option('target_file_size', '<value>')` against the catalog. A catalog that refuses the option is logged and attaches anyway. Validated at startup.",
      aliases: { env: ["PUBLISHER_DUCKLAKE_TARGET_FILE_SIZE_BYTES"] },
   }),
   setting({
      key: "persist.addressIncludesDestination",
      type: boolean(),
      default: false,
      description:
         "Fold a storage= source's destination into its content address (re-addresses every storage= table once).",
      notes: "Materialization v2's P12: a `storage=` source's content address (its `sourceEntityId`) also covers the storage destination it builds into, so moving a source between database and `storage=`, or between destinations, gives it a new table instead of reusing or resolving the old one (#7087). The destination is folded in only when the source declares `storage=`, so database addresses never move. With it off, only twins have the destination folded in: a `storage=` source whose SQL another source of the package also builds in another place (its own warehouse, or another destination) is addressed with its destination, so the two are two tables and a database chain over the database twin finds its own table; the database twin keeps its address, whatever `name=` the two declare, and only the stored twin rebuilds once, when it first meets the rule. **Turning it on re-addresses every `storage=` table once**: reuse misses, an incremental source re-seeds, each table rebuilds under its new address on its next run, and a `storage=` source serves live until it has. A table Publisher names itself (a `name=`, or its readable default name) is rebuilt in place; a table a host instructed under a generational name is the host's to reclaim. Read once at startup: set it the same on every worker serving an environment and restart them together, or workers compute different addresses for the same source. Off by default; turn it on per deployment as a scheduled rollout, after checking the rebuild cost, and make the first run after it a full one so chained sources find their parents under the new address.",
      aliases: { env: ["PUBLISHER_PERSIST_ADDRESS_INCLUDES_DESTINATION"] },
   }),
   setting({
      key: "materialize.simulate",
      type: boolean(),
      default: false,
      fileForbidden: true,
      description:
         "Simulated materialization: an authoring mode that makes no materialization write. A variable or flag only, never the config file.",
      notes: "Simulated materialization, an authoring mode for a local watch-mode server: it plans, simulates the build of, and serves through the real router every materialized source of the packages watch mode mounts in place, over tables that are never created, with rows coming back live: the path report, the summary, the `/status` digest, the access record and the metrics say `mode: simulated`, and each item's facts say what is exact, predicted or knowable only on the host. A `storage=` source on a `publisher` proxy is planned, in an unversioned package, as the type of the host connection it stands for, with the host's stats. While it is on, the server makes no materialization write on any path. Every write route answers 409 `SIMULATION_ACTIVE`: creating a materialization (REST, the CLI and the scheduler), deleting one, dropping a materialized table, a storage destination's table drop and file cleanup, every admin catalog write, deleting or archiving a version, deleting a package that has versions, deleting an environment, changing watch mode at runtime, and binding a manifest (`PATCH …/packages/{pkg}` with a `manifestLocation`, `PUT …/versions/{v}/manifest`). The scheduler does not start and the reclaimer is skipped. No host manifest is bound and no table from this server's run store is rebound: a package or version with a `manifestLocation` serves live with a `simulation-manifest-bound` warning, and its manifest is never fetched. A storage destination entry of type `publisher` is accepted, but no lookup of a destination by name finds it and nothing queries through it. Startup fails (`PUBLISHER_INIT_FAILED`) with it on and `frozenConfig` on, or with no watched environment (`--watch-env`). A variable or flag only: a config file can travel between servers, so the file cannot turn it on. See [materialization.md](materialization.md#simulated-materialization).",
   }),
   setting({
      key: "materialization.schedulerEnabled",
      type: boolean(),
      default: false,
      description:
         "Fire packages' materialization schedules from this process; never on an orchestrated worker.",
      notes: "Opt-in: enable the standalone materialization scheduler, which fires each loaded package's `materialization.schedule` cron, and each published package version's (see [package-versions.md](package-versions.md#materializations)), so a self-hosted Publisher rebuilds on a cadence with no control plane. **Never set this on a control-plane-driven (orchestrated) worker** \u2014 it is the primary guard against double-driving refresh. See [materialization.md](materialization.md).",
      aliases: { env: ["PUBLISHER_LOCAL_MATERIALIZATION_SCHEDULER"] },
   }),
   setting({
      key: "materialization.schedulerIntervalMs",
      type: integer({ min: 1000 }),
      default: 60_000,
      description: "How often the scheduler looks for due schedules, in ms.",
      notes: "How often the scheduler sweeps for due schedules, in ms. Minimum `1000`. Only read when the scheduler is enabled.",
      defaultText: "`60000` (1 min)",
      aliases: { env: ["PUBLISHER_MATERIALIZATION_SCHEDULER_INTERVAL_MS"] },
   }),
];
