// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import fs from "fs";
import os from "os";
import { STORE_SECRETS_KEY_PATTERN } from "../../constants";
import { setting } from "../setting";
import { boolean, integer, oneOf, string } from "../types";

/**
 * How many of a store secrets key's 32 bytes must differ. Random bytes have
 * about 30 distinct values, and fewer than 16 less than once in 10^15 keys, so
 * this refuses a repeated byte or short pattern and never a generated key. It
 * cannot tell a passphrase from a key.
 */
const MIN_DISTINCT_KEY_BYTES = 16;

/** The type of `store.secretsKey` and `store.secretsKeyPrevious`. */
const storeSecretsKey = string({
   pattern: STORE_SECRETS_KEY_PATTERN,
   expected:
      "32 random bytes, as 64 hex digits or base64, not a repeated byte or pattern (make one with: openssl rand -base64 32)",
   accepts: (raw) =>
      new Set(Buffer.from(raw, raw.length === 64 ? "hex" : "base64")).size >=
      MIN_DISTINCT_KEY_BYTES,
});

/**
 * The CPUs a cgroup CPU quota allows, unrounded (`250000 100000` is 2.5), from
 * a quota and period in microseconds; undefined for no quota (v2 `max`, v1
 * `-1`) or text that is not one.
 */
function cgroupCpuCores(
   quota: string | undefined,
   period: string | undefined,
): number | undefined {
   const cores = Number(quota) / Number(period);
   return Number.isFinite(cores) && cores > 0 ? cores : undefined;
}

/** Reads a file's text; undefined when it cannot be read. */
type CgroupFileReader = (file: string) => string | undefined;

const readCgroupFile: CgroupFileReader = (file) => {
   try {
      return fs.readFileSync(file, "utf8");
   } catch {
      // Not this cgroup version, or not Linux.
      return undefined;
   }
};

/**
 * The unrounded CPUs the cgroup CPU quota allows (v2, else v1), read at the
 * namespace root; undefined for none.
 */
export function cgroupQuotaCores(
   read: CgroupFileReader = readCgroupFile,
): number | undefined {
   // cgroup v2: "<quota> <period>", or "max <period>" for none.
   const v2 = read("/sys/fs/cgroup/cpu.max");
   if (v2 !== undefined) {
      const [quota, period] = v2.trim().split(/\s+/);
      return cgroupCpuCores(quota, period);
   }
   // cgroup v1: the quota is -1 for none.
   const quota = read("/sys/fs/cgroup/cpu/cpu.cfs_quota_us");
   const period = read("/sys/fs/cgroup/cpu/cpu.cfs_period_us");
   if (quota === undefined || period === undefined) return undefined;
   return cgroupCpuCores(quota.trim(), period.trim());
}

/**
 * The CPUs this process may run on: the host's (its CPU affinity), bounded by
 * a cgroup CPU quota when the container sets one, as DuckDB bounds its own
 * default. `os.availableParallelism()` reports the node's cores inside a
 * CPU-limited container. A fractional quota rounds up: half a CPU still runs
 * one thread.
 */
export function availableCpus(): number {
   const cpus = os.availableParallelism();
   const quota = cgroupQuotaCores();
   return quota === undefined ? cpus : Math.min(cpus, Math.ceil(quota));
}

/**
 * The CPU this process may use, in cores, unrounded: the cgroup CPU quota when
 * it binds below the host's CPUs, else the host's (`os.availableParallelism()`).
 */
export function cpuLimit(
   read: CgroupFileReader = readCgroupFile,
   hostCpus: number = os.availableParallelism(),
): { cores: number; source: "cgroup" | "host" } {
   const quota = cgroupQuotaCores(read);
   return quota !== undefined && quota < hostCpus
      ? { cores: quota, source: "cgroup" }
      : { cores: hostCpus, source: "host" };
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
      defaultText:
         "derived: half the memory ceiling divided by `duckdb.memoryBudgetInstances`, at least `128MiB`",
      description:
         "memory_limit of every DuckDB instance, as a DuckDB size (1GB), or off; unset derives one from the memory ceiling.",
      notes: "DuckDB `memory_limit` applied to **every** DuckDB session and instance Publisher owns, package sandboxes included, as a flat value (`1GB`, `512MB`) passed to DuckDB verbatim, except a storage destination's instance, which takes `duckdb.destinationMemoryLimit` when that is set and, when it is not and this limit is derived, half the memory ceiling. **Unset derives one:** half the memory ceiling, divided by `duckdb.memoryBudgetInstances`, and never below `128MiB`. The ceiling is `memory.maxBytes` when it is set, else the tightest cgroup memory limit on the process (its own cgroup's or an ancestor's, v2 `memory.max` or v1 `memory.limit_in_bytes`, as `/proc/self/cgroup` names them: a container's limit, or a systemd unit's `MemoryMax` outside one), else the host's physical memory; the server logs the value it derived and where the ceiling came from. Half, because `memory_limit` bounds only what DuckDB holds: its allocator keeps freed memory beyond it, and the JavaScript heap, thread stacks and native buffers share the process. Without a limit, DuckDB sizes its own default at roughly 80% of the container's memory computed **per instance**, so N instances in one process commit N times that share, and the kernel kills the process while each of them still believes it is inside its budget. Measured in a 3 GiB container: three instances each reported a 2.3 GiB limit, 6.9 GiB of committed budget against 3 GiB of real memory. A cap sized for too few instances overcommits the same way: a server set to `768MB` grew to about 110 instances, about 84 GB of caps in an 8 GiB pod, and reached the pod's cap with an 18 MB JavaScript heap. `off` restores that per-instance default. **Sizing:** count 1 metadata store + 1 serve-shape gate session + 1 environment lookup funnel + one per environment `duckdb` connection (each named connection, file-backed or `:memory:`, opens its own instance) + one sandbox per loaded package version that holds a .parquet, .csv or .xlsx file or looks up `duckdb` or an unnamed connection (each opened in the main thread and kept until the version is released; package-load workers open none) + one per storage destination per environment + one per in-flight materialization build, and nothing bounds concurrent builds. `publisher_duckdb_instances` and `publisher_duckdb_memory_bytes` report the count and the memory by owner. DuckDB does not reserve the limit up front, so an idle instance costs far less than its limit: the limit caps what it may reach, and it is the sum of the caps that has to fit. Once the boot load is done the server sums the caps of the instances it holds and warns, and `/status` reports `duckdbMemoryOvercommit`, when that sum exceeds the ceiling. **Admin loads** are the exception: an admin table load's session takes `admin.memoryLimit` (default `1.5GB`), held only to an operator's explicit, lower `duckdb.memoryLimit`, never to the derived one, so size its memory from `admin.memoryLimit`, not from `duckdb.memoryBudgetInstances`; the overcommit sum counts an open load's session at that cap. Too low fails a query with a DuckDB out-of-memory error and leaves the process up, which is the intended trade against losing the pod and every package on it. An instance a fatal error abandons is never closed, so it keeps up to this limit until a restart: the abandon cap holds connections down, not memory, and the worst case is the abandoned count times this limit on top of the live instances; alert on any non-zero `publisher_duckdb_abandoned_instances`. Validated at startup.",
      aliases: { env: ["PUBLISHER_DUCKDB_MEMORY_LIMIT"] },
   }),
   setting({
      key: "duckdb.memoryBudgetInstances",
      type: integer({ min: 1, max: 100_000 }),
      default: 8,
      description:
         "How many DuckDB instances the derived memory_limit splits half the memory ceiling across.",
      notes: "The divisor of the `memory_limit` the server derives when `duckdb.memoryLimit` is unset: each DuckDB instance may hold half the memory ceiling divided by this, and never less than `128MiB`. In a 4 GiB container at the default `8`, that is 256 MiB an instance. Raise it when the server holds more instances than this at once and their queries are small (many packages, each with a few CSV or Parquet files), so their caps add up to less; lower it when few instances run large local queries. The instances that matter are the ones that hold memory at once: an idle sandbox holds little, but its caches grow toward its cap as it serves. Ignored when `duckdb.memoryLimit` is set (or `off`). Read at startup; an integer from 1 to 100000.",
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
      notes: "The size of the thread pool each DuckDB instance Publisher opens starts with, unless the connection sets its own `threads`; a storage destination's instance is resized to `duckdb.destinationThreads` when that is set. DuckDB's own default is one thread per core **per instance**, and Publisher opens many instances in one process: one sandbox per loaded package (and per version), one per file-backed DuckDB, DuckLake or Azure connection, one per in-flight materialization build, plus the metadata store. Measured on an 18-core host: about 15 threads per loaded package. The pools are fixed when each instance opens, so they add up, and the process fails when they reach the thread limit (`kern.num_taskthreads`, 12,288 per process on macOS; on Linux the cgroup `pids.max`, which Kubernetes and `docker run --pids-limit` often set to a few thousand): DuckDB reports `thread constructor failed: Resource temporarily unavailable`, and under Bun the process aborts with `panic: A C++ exception occurred`, taking every package with it. **Sizing:** count the instances as for `PUBLISHER_DUCKDB_MEMORY_LIMIT` and keep (instances × this) well under the limit. A higher value buys parallelism within one large local query (a scan of package-local Parquet or CSV); a dashboard's small queries rarely use more than a few threads. The default is `4`, or the CPUs the process may use when fewer (the host's, bounded by a cgroup v1 or v2 CPU quota), so it never starts a larger pool than DuckDB itself would. **Async I/O threads:** DuckDB 2.0 also starts a pool of async I/O threads per instance, four per CPU by default (72 on an 18-core host), beside this one. Each instance takes as many async threads as it has threads (`async_threads`), so this setting bounds both; measured on DuckDB 2.0.1 with two threads, an instance that reads a Parquet file grew the process by about 73 threads under DuckDB's default and about 3 with the cap. `off` restores DuckDB's one-per-core default, and its four-per-CPU async pool, the behaviour before this setting existed. Applies at instance open, so a change takes effect for instances opened after a restart. Validated at startup.",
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
      notes: "How many sessions each DuckLake storage destination keeps on its one DuckDB instance, so that many statements over the destination (a dashboard's stored reads) run at once instead of one after another. The sessions share the instance's `memory_limit`, `threads`, attach and lockdown. Environment connections keep their one session. `1` restores the behaviour before this setting: every statement over a destination waits for the one before it. **The ceiling is the native worker pool** (`UV_THREADPOOL_SIZE`, `GOMAXPROCS` or the CPUs, see [deployment.md](deployment.md#the-native-worker-pool)): every blocking DuckDB call in the process runs on it, so sessions beyond it only queue there. The default is half of it, so one busy destination leaves workers for the others, package sandboxes and builds. Once the boot load is done, the server warns if the sessions summed over every destination of every environment could exceed the pool (a ceiling: a destination joins its sessions as reads arrive), and again, at most every 10 minutes, when a destination added later raises that sum; never at `1`. **Catalog connections:** each running statement holds one Postgres backend of the destination's catalog, so a destination opens about `min(this, native pool) + 1` backends per worker at peak, and DuckDB's postgres extension keeps them open, idle, for 60 s after a burst. Size it against the catalog's `max_connections`, times workers, times destinations. **Memory:** statements that used to queue now run together within one `memory_limit`. The destination's limit is `duckdb.destinationMemoryLimit`, else an explicitly set `duckdb.memoryLimit`, else half the memory ceiling (when the general limit is derived), so heavy concurrent reads can exhaust it and fail with a DuckDB out-of-memory error; size the destination's limit before raising this. A destination edit drains the old generation's sessions while the new one serves, so up to twice this per destination for that time. **Interrupts:** a statement whose query times out or whose client goes away is interrupted on its own session (DuckDB's `interrupt()` on that session's native connection), which frees the session for the next read; a statement run with no abort signal still holds its session until it finishes, and reads picked onto that session wait behind it ([malloydata/malloy#3298](https://github.com/malloydata/malloy/issues/3298)). Read at startup; a positive integer.",
   }),
   setting({
      key: "duckdb.destinationMemoryLimit",
      type: string(),
      defaultText:
         "`duckdb.memoryLimit` when it is set; when it is derived, half the memory ceiling",
      description:
         "memory_limit of each storage destination's DuckDB instance, as a DuckDB size (2GB); unset takes an explicitly set duckdb.memoryLimit, else half the memory ceiling.",
      notes: "The `memory_limit` of each DuckLake storage destination's DuckDB instance, the one its pool of `duckdb.sessionsPerDestination` sessions serves stored reads on, as a flat DuckDB size (`2GB`). Unset, the destination takes `PUBLISHER_DUCKDB_MEMORY_LIMIT` like every other instance when the operator sets one; when that is derived from the memory ceiling (`duckdb.memoryLimit` unset), a destination may hold the whole DuckDB budget, half the ceiling, since the derived per-instance share is sized for a package sandbox and a destination serves and builds stored tables. Every other instance keeps the general value either way. **Why a separate value:** a served read over a large stored table needs far more than a package sandbox does, and DuckDB keeps the Parquet ranges it has read from object storage in an in-memory external file cache that lives inside this limit. When an aggregate does not fit, it spills to `duckdb.tempDirectory` and pushes those cached ranges out, so every later read fetches its columns again. Measured with DuckDB 1.5.5 reading a 45M-row Parquet file of 489 row groups over HTTP at 100 ms a request, 16 threads: at `768MB` a `COUNT(DISTINCT)` over 2M values spilled and every repeat read fetched all 490 ranges again (4.2–6.3 s each); at `2GB` nothing spilled and a repeat read fetched nothing (0.38–0.49 s), a distinct count over all 45M values included. Raising `PUBLISHER_DUCKDB_MEMORY_LIMIT` instead raises every instance, one sandbox per loaded package included. **Sizing:** it is per destination per environment, not per process: a worker serving K environments' stored reads holds K of these instances, and the external file cache keeps what it has read up to the limit, so budget K times this (`publisher_duckdb_instances{owner=\"destination\"}` counts them). The sessions of one destination share the one limit, and a destination edit holds two instances while the old one drains. Set on the destination's instance before its lock, so a change takes effect for instances opened after a restart. No `off`: an unbounded destination would size itself from the container. Validated at startup. If `@malloydata/db-duckdb`'s internals changed shape, a destination's instance cannot be told apart from the rest: the server warns at startup that this setting is not applied, and the destination takes the general value.",
   }),
   setting({
      key: "duckdb.destinationThreads",
      type: integer({ min: 1, max: 1024 }),
      defaultText: "`duckdb.threads`",
      description:
         "Threads of each storage destination's DuckDB instance; unset takes duckdb.threads.",
      notes: "The size of the thread pool of each DuckLake storage destination's DuckDB instance. Unset, the destination keeps the pool it opened with (`PUBLISHER_DUCKDB_THREADS`). **Why a separate value:** on a read from object storage the threads mostly wait on the network. DuckDB fetches a Parquet file with a byte-range request per row group and column, and the thread count bounds how many are in flight, so a first read of a column costs about (row groups ÷ threads) round trips. Measured with DuckDB 1.5.5 on a 489-row-group Parquet file over HTTP at 100 ms a request: a first read took 14.2 s at 4 threads and 4.2 s at 16, each 490 requests. Raising `PUBLISHER_DUCKDB_THREADS` instead raises every instance's pool, one per loaded package included, toward the process's thread limit. **Sizing:** count it into the thread budget as for `PUBLISHER_DUCKDB_THREADS`, once per destination per environment a worker serves. A `statement_usage` record of a statement on the destination reports this thread count. Set on the destination's instance before its lock, so a change takes effect for instances opened after a restart. An integer from 1 to 1024. If `@malloydata/db-duckdb`'s internals changed shape, a destination's instance cannot be told apart from the rest: the server warns at startup that this setting is not applied, and the destination takes the general value.",
   }),
   setting({
      key: "duckdb.destinationCacheValidation",
      type: oneOf(["VALIDATE_ALL", "VALIDATE_REMOTE", "NO_VALIDATION"]),
      defaultText: "DuckDB's default (`VALIDATE_ALL`)",
      description:
         "validate_external_file_cache of each storage destination's DuckDB instance; unset leaves DuckDB's default.",
      notes: "DuckDB's `validate_external_file_cache` on each DuckLake storage destination's DuckDB instance. DuckDB keeps the Parquet ranges it has read in an in-memory external file cache, and by default checks that a cached file is unchanged before serving from it. That check is a request to object storage per file per statement, even when every range it needs is cached: measured with DuckDB 1.5.5 over HTTP at 100 ms a request, a fully cached repeat read took 0.38–0.49 s with it and 0.27–0.32 s without. `NO_VALIDATION` serves the cached ranges without that check, which is safe for a DuckLake data path: DuckLake never rewrites a data file in place, it writes new files under new names and records deletes in delete files. Leave it unset, or use `VALIDATE_REMOTE`, for a destination whose files anything else rewrites. Unset sends no statement, so DuckDB's own default applies. Set on the destination's instance before its lock, so a change takes effect for instances opened after a restart. If `@malloydata/db-duckdb`'s internals changed shape, a destination's instance cannot be told apart from the rest: the server warns at startup that this setting is not applied, and the destination takes the general value.",
   }),
   setting({
      key: "duckdb.bulkDeallocationFlushThreshold",
      type: string(),
      default: "64MB",
      description:
         "DuckDB's allocator_bulk_deallocation_flush_threshold on every DuckDB session, as a DuckDB size (64MB).",
      notes: "DuckDB's `allocator_bulk_deallocation_flush_threshold`, as a flat DuckDB size (`64MB`), set on every DuckDB instance Publisher opens as an instance option (package sandboxes and the other instances locked as they open included, and the metadata store), and on every session Publisher sets up before its lock. A flush from any instance purges every arena in the process. If `@malloydata/db-duckdb`'s internals changed shape, an instance locked as it opens keeps DuckDB's default, and the server warns at startup that instance sharing is off. When one release of DuckDB memory is larger than this, DuckDB hands the freed memory back to the operating system at once (`FlushAll`: it purges every allocator arena in the process and trims the system heap). **Why it matters:** on Linux DuckDB allocates through its bundled jemalloc, and `memory_limit` bounds only what DuckDB is holding, not what jemalloc keeps after DuckDB frees it. DuckDB returns that memory in three ways: its own worker threads flush when idle, this threshold, and jemalloc's background threads, which are off by default and switched off for the whole process whenever any DuckDB instance closes. A session that runs with one thread has no worker threads, so the first never happens, and DuckDB's default threshold of 512 MiB is rarely crossed by one release. Then every statement's freed hash tables stay resident and the process grows statement by statement past `memory_limit` until the kernel kills it, while DuckDB's own accounting (`duckdb_memory()`) stays under the limit. Measured with DuckDB 1.5.5 on Linux, a keyed replace of 8M rows into a 14M-row DuckLake table at `memory_limit` 2GB and one thread, in a 4 GiB container: at DuckDB's default 512 MiB and at 256MB the process was killed at 4 GiB (7.6 GiB when the container allowed it), and at 32MB, 64MB and 128MB it finished at 2.5 to 2.8 GiB in the same time, about 20 s (see [performance.md](performance.md#duckdb-memory-the-limit-and-the-process)). **Cost:** each flush is a system call that returns pages, which the next allocation faults back in; lower values flush more often, though from 32MB to 128MB the load's time did not change. macOS and Windows use the system allocator, where the setting has no effect. Validated at startup.",
   }),
   setting({
      key: "duckdb.storageReadStats",
      type: boolean(),
      default: true,
      description:
         "Measure what each query an extract answers reads from storage (HTTP requests, bytes, row groups, files) into its access record.",
      notes: "Every query an extract answers gets a `storageRead` block in its access record (see [access-record.md](access-record.md#storageread)): the HTTP requests it made, the bytes they fetched, and the Parquet row groups and files it read. An extract's statements run on sessions of its storage destination, and each destination's DuckDB instance logs its HTTP requests and Parquet row-group reads to an in-memory log, turned on before the instance is locked. After each statement, its result goes back at once; then, before the session is handed on, one statement on that session reads the query's rows back, and empties the log when no other read is on the instance. **Cost**, measured over a 366-row-group Parquet file over HTTP: reading back and emptying took 2.6 to 4.1 ms after the response, which the next statement on that session waits for and the caller does not. A full scan making 367 requests showed no difference within noise. A selective query was about 2.5 ms slower with the log on, because DuckDB writes a log row for every row group a scan considers, skipped ones included: the cost grows with the table's row groups (about 7 µs each), not with what the query reads. The log is emptied once it holds 20,000 rows (about 20 MB) even under overlapping reads, and a query that held a session while that happened records `storageReadUnavailable: \"log_emptied\"` rather than a short count. The access record's log line waits at most 2 seconds for the read. **The log holds each request's URL and headers, so a signed request's credentials** (an S3 `Authorization` signature, a session token), in the instance's memory only, readable by no caller or author SQL (see access-record.md). Off, nothing is logged or read, and the access record carries no `storageRead`. An extract's build event carries `storedTable` (its files and bytes) whatever this setting says: it is one catalog query on the build's own session. Read when a destination's DuckDB instance opens: a change takes effect on the next instance (a restart, or a destination edit).",
   }),
   setting({
      key: "duckdb.tempDirectory",
      type: string(),
      description: "Directory DuckDB spills to.",
      notes: "Where DuckDB spills. A materialization build overrides this with its own disposable working directory (unique per build, removed with the build); every other session and instance uses this. Unset leaves DuckDB's default of `.tmp` relative to the process working directory, whose default `max_temp_directory_size` is 90% of whatever filesystem that lands on \u2014 on a container with no ephemeral-storage limit, the node's shared disk. Created at startup if missing, since `SET temp_directory` accepts a path that does not exist and only fails at the first spill. Unlike the memory limit there is no `off` sentinel, because a directory named `off` is a legal path. An extract's build pushes its SQL to the origin warehouse and streams the result into the destination with nothing to spill. Local compute, and so spill, is the serve path.",
      aliases: { env: ["PUBLISHER_DUCKDB_TEMP_DIRECTORY"] },
   }),
   setting({
      key: "duckdb.streamStallTimeoutMs",
      // setTimeout's ceiling: a longer delay fires at once.
      type: integer({ min: 0, max: 2_147_483_647 }),
      default: 600_000,
      defaultText: "`600000` (10 min)",
      description:
         "How long a DuckDB stream may wait for its next rows before its statement is interrupted and fails retryably; 0 turns it off.",
      notes: "A watchdog on every streamed DuckDB read: a raw SQL query, an extract build staging a DuckDB origin, a materialization build's read. When one fetch of the stream's next rows returns nothing for this long, the statement is interrupted through DuckDB's own interrupt, it fails with a 503 `DUCKDB_STREAM_STALLED` that a caller retries (a build reports it `retryable`), and its connection serves the next statement. **Why:** DuckDB can spin forever inside a streaming fetch, holding the connection so every later statement on it queues behind; measured on DuckDB 1.5.5 at about 2 in 12,000 streams of 300,000 rows under a 1-CPU quota, and none at 4 CPUs. DuckDB 2.0 made it rarer without fixing it (duckdb#27721, open). **What it cannot end:** DuckDB reads the interrupt only in its simple stream buffer. A stream it serves through its batched buffer (an order-preserving plan whose sources support a batch index, on an instance with more than one thread, such as an extract's staged read at the default `duckdb.threads` on a host with several CPUs) does not end on the interrupt, so a stall there still holds the connection until DuckDB fixes it upstream. At one thread, the default on a one-CPU host, every stream uses the simple buffer. **What it times:** each fetch on its own, so a slow stream that keeps returning rows is never cut. A blocking step (a sort, an aggregate, a join's build) finishes when the statement starts, before any fetch; but the plan's last step, a scan and its filter, runs during the fetches, so a selective scan of a large remote table can go minutes between rows. That is why the default is generous. Bounded by time because DuckDB exposes no progress for a streaming result. Read at each fetch; an integer from 0 to 2147483647 (about 24.8 days, the longest timer the runtime keeps).",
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
      key: "ducklake.newCatalogFormat",
      type: oneOf(["1.0", "1.1"]),
      default: "1.1",
      description:
         "The DuckLake format of a catalog Publisher creates: 1.0 or 1.1. An existing catalog keeps its own.",
      notes: "The format of a DuckLake catalog that Publisher **creates**: at a storage destination's or a read-write `ducklake` connection's first attach, and at the admin API's `POST /catalogs`. `1.1` by default from 0.32.0, `1.0` before. A server on 0.29.x or older, or another tool on DuckDB 1.5, cannot attach a `1.1` catalog: set `1.0` if one must. A `1.0` catalog takes fewer column types: see [ducklake.md](ducklake.md#what-a-10-catalog-does-not-hold). An existing catalog keeps its format whatever this says, and an `ATTACH` in SQL of your own is not affected. Any other value fails startup.",
   }),
   setting({
      key: "store.onUnusable",
      type: oneOf(["refuse", "recreate"]),
      default: "refuse",
      description:
         "What a boot does with a publisher.db it cannot use: refuse (refuse it, naming the reason and the ways to recover) or recreate (set it aside and start on an empty store).",
      notes: "`refuse` or `recreate`: what a boot does with a `publisher.db` it cannot use. That is one the migration runner refuses (`PUBLISHER_STORE_TOO_NEW`, `PUBLISHER_STORE_MIGRATION_CHANGED`, `PUBLISHER_STORE_SCHEMA_MISMATCH`, see [migrations.md](migrations.md)), or one DuckDB cannot read (`PUBLISHER_STORE_UNREADABLE`: not a database file, cut short, a block or a log entry that fails its check). `refuse` fails startup: it prints `PUBLISHER_INIT_FAILED` with the reason and the ways to recover (run the release that migrated the store, restore a backup, `store.onUnusable=recreate`, or `--initialize-storage`, as fits the reason), and stays up, not ready (readiness 503, liveness 200, `/status` `initError`), as before. The refusal itself writes nothing, but a `PUBLISHER_STORE_SCHEMA_MISMATCH` comes after this release has applied the migrations the store lacked, and those stay applied. `recreate` logs why the store is unusable, then sets the store aside, each file on its own disk: `publisher.db` and its `.wal` under `.unusable/<time>/` in the store's directory (the server root, unless `store.directory` is set), and the entries of `publisher_data/` under `publisher_data/.unusable/<time>/` (`publisher_data/` itself stays, since it can be a mount point, and so does `publisher_data/.store`). It starts on an empty store, booting from the config as a first boot does. It logs `store_recreated` at `warn` and counts `publisher_store_recreations_total{reason}`. It acts on a store too new for this release (a rollback) and on one DuckDB cannot read; a changed migration or a schema mismatch fail startup under either setting, because they mean this release's migrations disagree with the store and recreating would hide a broken release. Setting a store aside is journalled first, so a boot that stops partway is finished by the next one, before any store opens, whatever this setting says by then; a journal that cannot be read, or that names no existing folder, stops the boot with nothing moved (`store_set_aside_journal_unusable`), for an operator to put the files back. Older set-aside stores are removed once the new one is whole. One set-aside runs at a time per root, serialized by DuckDB's lock on `.unusable.lock` in the store's directory, a small file that stays; the lock is released when its holder exits, however it exits. **Everything created through the API is gone from the running server** (environments, connections, packages, versions, runs), so use it only where the store is a projection an orchestrator rebuilds, such as a worker pool whose control plane places packages again. A standalone server's store is the state of record: keep `refuse`. The set-aside store keeps what the live one held, connection credentials included, so delete `.unusable/<time>/` and `publisher_data/.unusable/<time>/` once they have been looked at. It never sets aside a store another process holds, has put at the root since the failed open, or is setting aside; the boot refuses as under `refuse`, logging `store_recreate_refused`. A store another process has locked, a permission error, a full disk or memory are not an unusable store: they fail the boot as before. Any other value fails startup.",
   }),
   setting({
      key: "store.directory",
      type: string(),
      description:
         "The directory that holds publisher.db, its log and the store set aside. Unset: the server root.",
      notes: "The directory that holds Publisher's store: `publisher.db`, its `.wal`, and `.unusable/`, where a store set aside is kept. Unset, it is the server root, and nothing changes. Everything under `publisher_data/` stays in the server root. A relative path is read from the server root. Publisher creates only the last folder of the path: a missing parent fails startup, since that is usually a disk that is not mounted. Inside `publisher_data/` only `publisher_data/.store` is allowed, and `--initialize-storage` and a set-aside leave that folder alone. Publisher moves no store by itself: to turn the setting on, stop the server, move `publisher.db`, its `.wal` and `.unusable/` into the directory, and start again. With the setting set and no `publisher.db` in the directory, startup fails while the server root holds a `publisher.db` or `publisher_data/` holds a package folder, because the store that describes this root is somewhere else; a first start, with neither, creates the store. Use a local disk, never a network share, and one server per store. `--check` ignores it. A release without this setting ignores `PUBLISHER_STORE_DIRECTORY` and opens a store in the server root, so set it by the variable, and see [local-state.md](local-state.md#the-stores-directory) before a rollback.",
   }),
   setting({
      key: "store.backend",
      type: oneOf(["duckdb", "postgres"]),
      default: "duckdb",
      description:
         "Where the store's records live: duckdb (publisher.db under the server root) or postgres (the database at store.postgresUrl).",
      notes: "`duckdb` (the default) or `postgres`: where the store's records (environments, connections, packages, versions, runs, the theme) live. `duckdb` keeps them in `publisher.db` under the server root, as before, and ignores `store.postgresUrl` if it is set, with a `store_postgres_url_ignored` warning at boot. `postgres` keeps them in the database `store.postgresUrl` names, and startup fails if that is not set. The switch is explicit so that setting a URL alone never moves where the records live. It moves no records: each backend keeps its own, and a server root is meant for one backend for its life (see [local-state.md](local-state.md)). Any other value fails startup.",
   }),
   setting({
      key: "store.secretsKey",
      type: storeSecretsKey,
      secret: true,
      description:
         "Key that encrypts the secrets of connections, storage destinations and syncs in the store (AES-256-GCM). Unset, they are stored as plaintext.",
      notes: "Secrets are encrypted on write: those a connection, storage destination or sync holds (passwords, tokens, keys, service-account JSON, every value the store keeps under a secret's name). Each start also encrypts what the store still holds as plaintext, and fails with `PUBLISHER_STORE_SECRETS_NOT_SEALED` if it cannot. Unset (the default), secrets are stored as plaintext, and each start warns `store_secrets_plaintext`. A rollback to 0.31.3 or later keeps the key when going back, since that release reads what this one encrypted with it. AES-256-GCM, in a versioned envelope that names the key by an id derived from it, bound to the table, row and field it was written for. A value no configured key opens, or one moved to another row or field, fails only its connection or storage destination, with an error naming the field and this setting, never the value; the rest of its environment serves. Must be 32 random bytes, as 64 hex digits or base64 (`openssl rand -base64 32` makes one), or startup fails; so does a key that is a repeated byte or short pattern. A secret, so it has no flag. See [local-state.md](local-state.md#secrets-at-rest).",
   }),
   setting({
      key: "store.secretsKeyPrevious",
      type: storeSecretsKey,
      secret: true,
      description:
         "A previous store secrets key, also read: a start encrypts what it opens again under store.secretsKey.",
      notes: "A second key that encrypted values are read with, for while `store.secretsKey` rotates. The next start encrypts them again under the new key; unset this one after it, and keep a copy for your backups. Set alone, with no `store.secretsKey`, it turns encryption off: the boot writes every value it opens back as plaintext. Same format as `store.secretsKey`. A secret, so it has no flag. See [local-state.md](local-state.md#secrets-at-rest).",
   }),
   setting({
      key: "store.postgresUrl",
      type: string(),
      secret: true,
      description:
         "Postgres URL for the store's records (environments, connections, packages, versions, runs), used when store.backend is postgres.",
      notes: "Used only with `store.backend=postgres`, which startup refuses without it; with `store.backend=duckdb` (the default) it is ignored, with a warning. A `postgres://` URL keeps the store's records in that Postgres database instead of `publisher.db`, in the connecting role's default schema: the same tables and migrations, recorded in its own `schema_migrations`. One backend at a time; nothing is written to both. What is rebuilt from the models (the search index, embeddings, dimension values) stays in `publisher.db` either way, and package files stay under `publisher_data/`. The role needs to create tables in its default schema, and briefly a scratch schema, which the startup shape check builds and drops. Give it a schema of its own: the tables have common names (`packages`, `connections`, `schema_migrations`), and a boot refuses a schema whose `schema_migrations` is another tool's. One Publisher process per store, enforced by a lock on the store: a second process waits, not ready, until the first stops. While the server cannot reach it, readiness fails with `POSTGRES_STORE_UNREACHABLE` and passes again once it answers; liveness stays 200. A secret, so it has no flag. See [local-state.md](local-state.md).",
   }),
   setting({
      key: "materialize.simulate",
      type: boolean(),
      default: false,
      fileForbidden: true,
      description:
         "Simulated materialization: an authoring mode that makes no materialization write. A variable or flag only, never the config file.",
      notes: "Simulated materialization, an authoring mode for a local watch-mode server: it plans, simulates the build of, and serves through the real router every materialized source of the packages watch mode mounts in place, over tables that are never created, with rows coming back live: the path report, the summary, the `/status` digest, the access record and the metrics say `mode: simulated`, and each item's facts say what is exact, predicted or knowable only on the host. A stored source on a `publisher` proxy is planned, in an unversioned package, as the type of the host connection it stands for, with the host's stats. While it is on, the server makes no materialization write on any path. Every write route answers 409 `SIMULATION_ACTIVE`: creating a materialization (REST, the CLI and the scheduler), deleting one, dropping a materialized table, a storage destination's table drop and file cleanup, every admin catalog write, deleting or archiving a version, deleting a package that has versions, deleting an environment, changing watch mode at runtime, and binding a manifest (`PATCH …/packages/{pkg}` with a `manifestLocation`, `PUT …/versions/{v}/manifest`). The scheduler does not start and the reclaimer is skipped. No host manifest is bound and no table from this server's run store is rebound: a package or version with a `manifestLocation` serves live with a `simulation-manifest-bound` warning, and its manifest is never fetched. A storage destination entry of type `publisher` is accepted, but no lookup of a destination by name finds it and nothing queries through it. Startup fails (`PUBLISHER_INIT_FAILED`) with it on and `frozenConfig` on, or with no watched environment (`--watch-env`). A variable or flag only: a config file can travel between servers, so the file cannot turn it on. See [materialization.md](materialization.md#simulated-materialization).",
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
   setting({
      key: "materialization.runTimeoutSeconds",
      // setTimeout's ceiling, in seconds: a longer delay fires at once.
      type: integer({ min: 0, max: 2_147_483 }),
      default: 0,
      description:
         "Stop a materialization run still running after this many seconds; 0 sets no deadline.",
      notes: "A deadline on the whole of every materialization run in this process, scheduled, on demand or host-instructed, from the moment it starts building. A run still running at it is aborted as `POST …/materializations/{id}?action=cancel` aborts one, but records `FAILED`, not `CANCELLED` (nobody stopped it), with `error` `Timed out: the run passed materialization.runTimeoutSeconds`, `metadata.errorCode: \"RUN_TIMED_OUT\"`, `metadata.timedOut: true` and `metadata.errorRetryable: false`, logging `materialization.run.timed_out` at `warn`. A scheduled run's retry is its schedule's next occurrence, and it counts toward the schedule's failure streak. As with a stop, a statement that does not honour the abort runs on until it ends, and the run keeps its slot until it unwinds. `0`, the default, sets none: a run is bounded only by each statement's own timeout (`sessions.buildStatementTimeoutMs` and the drivers'). Read as each run starts.",
   }),
   setting({
      key: "materialization.schedulerMaxRuns",
      type: integer({ min: 0 }),
      default: 4,
      description:
         "Most scheduled runs in flight at once, server-wide; 0 for no cap.",
      notes: "The most runs the standalone scheduler's own fires hold in flight at once, across every environment and package of this server, counted from each fire's create until its run settles. A schedule that comes due at the cap is not dropped: it stays due, with every instant that passes meanwhile coalesced into one fire, and the due schedules fire most overdue first as runs settle. Its first hold logs `materialization.schedule.skipped` with `reason: \"at_capacity\"` at `info`, and a wait past one sweep interval logs it once at `warn`, with `waitedMs`. It counts only runs the scheduler started: a run started through the API, the CLI or a host is never held back and is not counted. It changes when a scheduled run starts, never what it builds. Per-connection pacing is the session broker's (`sessions.buildPoolSize`). `0` turns the cap off. Only read when the scheduler is enabled.",
   }),
   setting({
      key: "materialization.resumeOnBoot",
      type: boolean(),
      default: true,
      description:
         "Resume a standalone run a crash or shutdown interrupted, once, when its package next loads.",
      notes: 'On (the default), a standalone run that a crash, a `SIGKILL` or a shutdown interrupted (`RUN_INTERRUPTED`), and that recorded the tables it builds, is resumed once its package next loads: a new run, linked to it both ways (`metadata.resumeOf` on the new run, `metadata.resumedBy` on the interrupted one), keeps each table the interrupted run had already swapped into place (`reused: "resumed"` on its entry), and builds the rest. A run is resumed at most once: a resumed run that is interrupted in turn is recorded `RUN_INTERRUPTED_REPEATEDLY`, not retryable, and is not resumed. A host-instructed run is never resumed: its host sends the instruction again. Off, an interrupted run stays `FAILED`, retryable, as before 0.28.0. See [local-state.md](local-state.md#a-run-resumed-on-boot).',
   }),
];
