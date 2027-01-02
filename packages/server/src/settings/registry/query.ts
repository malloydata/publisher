// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   DEFAULT_MAX_CONCURRENT_QUERIES,
   DEFAULT_MAX_QUERY_ROWS,
   DEFAULT_MAX_RESPONSE_BYTES,
   DEFAULT_PACKAGE_LOAD_SCHEMA_CACHE_BYTES,
   DEFAULT_QUERY_ROW_LIMIT,
   DEFAULT_QUERY_TIMEOUT_MS,
} from "../../constants";
import { setting } from "../setting";
import { boolean, integer, number, string } from "../types";

/**
 * A Snowflake client application name: what snowflake-sdk accepts, which the
 * ADBC driver shim checks too (adbc-shim/shim.c, `is_application_name`).
 */
const SNOWFLAKE_APPLICATION_NAME = /^[A-Za-z][A-Za-z0-9._-]{1,50}$/;

/** The configuration design's `query`, `postgres`, `snowflake`, `memory`, `packageLoad` table. */
export const query = [
   setting({
      key: "query.maxRows",
      type: integer({ min: 0 }),
      default: DEFAULT_MAX_QUERY_ROWS,
      description:
         "Row cap on ad-hoc connection SQL; 0 leaves only the byte cap.",
      notes: "Maximum rows returned per query on every query surface (`/connections/.../sqlQuery`, model query, MCP `executeQuery`). Forwarded to the connector / Malloy `runnable.run` as the effective row limit; queries that exceed the cap fail with HTTP 413. Set to `0` to disable. A caller-supplied `rowLimit` smaller than the cap is preserved.",
      aliases: { env: ["PUBLISHER_MAX_QUERY_ROWS"] },
   }),
   setting({
      key: "query.maxResponseBytes",
      type: integer({ min: 0 }),
      default: DEFAULT_MAX_RESPONSE_BYTES,
      description:
         "Byte cap on ad-hoc connection SQL responses; 0 leaves only the row cap.",
      notes: "Maximum JSON-serialized response size, for ad-hoc SQL and model queries. Streaming-capable connections (Postgres, DuckDB) enforce mid-stream and abort the driver immediately; non-streaming connections enforce post-buffer. Exceeding the cap fails with HTTP 413. Set to `0` to disable. See the note below the table.",
      defaultText: "`50000000` (50 MB)",
      aliases: { env: ["PUBLISHER_MAX_RESPONSE_BYTES"] },
   }),
   setting({
      key: "query.defaultRowLimit",
      type: integer({ min: 1 }),
      default: DEFAULT_QUERY_ROW_LIMIT,
      description: "Row limit of a model query that sets none of its own.",
      notes: "Default `LIMIT` applied to model queries that don't include their own. Always \u2264 `PUBLISHER_QUERY_MAX_ROWS`. `0` is rejected.",
      aliases: { env: ["PUBLISHER_DEFAULT_QUERY_ROW_LIMIT"] },
   }),
   setting({
      key: "query.timeoutMs",
      type: integer({ min: 0 }),
      default: DEFAULT_QUERY_TIMEOUT_MS,
      description: "Per-query wall-clock timeout in ms; 0 turns it off.",
      notes: "Wall-clock timeout per query (all surfaces). Wired to the underlying SDK via `AbortSignal`; queries that exceed the budget are aborted and return HTTP 504. Set to `0` to disable.",
      defaultText: "`300000` (5 min)",
      aliases: { env: ["PUBLISHER_QUERY_TIMEOUT_MS"] },
   }),
   setting({
      key: "query.maxTimeoutMs",
      // The longest timer the runtime keeps: a longer one fires at once.
      type: integer({ min: 0, max: 2_147_483_647 }),
      default: (resolving) => resolving.get("query.timeoutMs") as number,
      description:
         "Longest timeout a query request may ask for, in ms; 0 sets no cap.",
      notes: "The most a query request's own `timeoutMs` may ask for (the REST query route and MCP `execute_query`); a request over it is refused with HTTP 400 (MCP `InvalidParams`) naming the cap. Defaults to {query.timeoutMs}, so nothing changes until an operator raises it, for long scans a caller asks for by name. The REST and MCP listeners keep a request's socket open for this long plus 30 s, never less than 10 minutes, so a query that asked for more than 10 minutes is not cut off; headers and keep-alive keep their 10 minutes. `0` sets no cap, and the sockets then set no timeout.",
      defaultText: "{query.timeoutMs}",
   }),
   setting({
      key: "query.maxConcurrent",
      type: integer({ min: 0 }),
      default: DEFAULT_MAX_CONCURRENT_QUERIES,
      description: "Queries this process runs at once; 0 turns the cap off.",
      notes: "Per-pod cap on simultaneous in-flight work (HTTP + MCP share the same slot pool). Covers queries and the two authoring surfaces that also reach the database: `compile`, which resolves source schemas against the connection, and `sqlSource`, which runs a live introspection. When the cap is reached, new requests fail fast with HTTP 503 (or the MCP-error equivalent). A model query, REST or MCP, takes its slot once its model resolves, so a request whose model does not resolve answers its 404 even at the cap, and a package load holds no slot. A query whose driver call never settles (MySQL and Trino ignore the cancel; a dead connection answers nothing) gives its slot back after twice the query's own timeout (the request's `timeoutMs`, else `query.timeoutMs`: 10 minutes at the default), with a warning; with timeouts off (`0`) there is no such bound. Size it for authoring traffic as well as query traffic; set to `0` to disable.",
      aliases: { env: ["PUBLISHER_MAX_CONCURRENT_QUERIES"] },
   }),
   setting({
      key: "query.metadataEnabled",
      type: boolean(),
      default: false,
      description: "Attach per-query metadata to every statement.",
      notes: "`on` attaches per-query metadata to every statement, as a leading SQL comment where the connection has no native tag; `off` attaches none. Any boolean spelling is read; the deprecated `PUBLISHER_QUERY_METADATA` reads only `on` and `off`. See [query-metadata.md](query-metadata.md).",
      aliases: {
         env: ["PUBLISHER_QUERY_METADATA"],
         today: { reads: "on-off" },
      },
   }),
   setting({
      key: "snowflake.applicationName",
      // snowflake-sdk's rule (`connection_config.js`, APPLICATION_PATTERN):
      // it refuses to create a connection with any other name. Untrimmed, so
      // the server sees what the shim's getenv sees: a padded value (a
      // trailing newline from a secret file) fails startup rather than being
      // trimmed here and refused by the shim.
      type: string({
         trim: false,
         pattern: SNOWFLAKE_APPLICATION_NAME,
         expected:
            'a letter, then 1 to 50 letters, digits, ".", "-" or "_" (Snowflake\'s rule), like "Acme_Publisher"',
      }),
      // A variable and nothing else. The ADBC driver behind DuckDB's
      // `snowflake` extension reads it from the process environment
      // (adbc-shim/shim.c), where neither a flag nor the file ever lands, so
      // either would tag live queries and not builds. fileForbidden drops the
      // file key (a value there fails startup), noFlag the flag.
      fileForbidden: true,
      noFlag: true,
      description:
         "Client application name every Snowflake session reports (a Snowflake partner's connection identifier).",
      notes: "The name every Snowflake session Publisher opens reports to Snowflake as its client application (`CLIENT_ENVIRONMENT:APPLICATION` in `SNOWFLAKE.ACCOUNT_USAGE.SESSIONS`). A Snowflake technology partner sets it to the connection string identifier it registered with the Snowflake Partner Network, so Snowflake can attribute the sessions to it. Unset, Publisher sets none and each driver reports its own default. Applied on both Snowflake paths: the snowflake-sdk connection behind live queries and connection tests (`application`), and, in the Docker image, the ADBC driver behind DuckDB-attached Snowflake and an extract's build passthrough (`adbc.snowflake.sql.client_option.app_name`, set by the driver shim in `packages/server/adbc-shim/`). The ADBC driver puts its own `[ADBC][Go-<version>]` prefix in front of the name, so those sessions report `[ADBC][Go-<driver version>]<name>`. Must start with a letter, followed by 1 to 50 letters, digits, `.`, `-` or `_`, which is snowflake-sdk's rule; anything else fails startup, and the value is not trimmed, so a trailing newline from a secret file fails it too (the shim reads the variable as it is). An environment variable only, with no flag or config-file key: the ADBC driver sees only the process environment, so any other source would tag one path and not the other.",
   }),
   setting({
      key: "memory.maxBytes",
      type: integer({ min: 0 }),
      default: 0,
      description:
         "Process RSS ceiling for the memory governor, in bytes; 0 turns the governor off.",
      notes: "Enables the RSS-based memory governor. When set, the governor samples process RSS every `PUBLISHER_MEMORY_CHECK_INTERVAL_MS` ms and rejects new package loads and queries with HTTP 503 once RSS crosses `PUBLISHER_MEMORY_HIGH_WATER_FRACTION \u00d7 PUBLISHER_MEMORY_MAX_BYTES`, until it drops below `PUBLISHER_MEMORY_LOW_WATER_FRACTION \u00d7`. While it refuses, it also gives memory back: when it activates and at most every 30 s after, it drops from memory the compiled models that nothing uses (the next query reads its model from disk), stops the package-load workers that have no job (the next load starts one again), flushes DuckDB's allocator (on Linux, memory every instance freed goes back to the system; on macOS and Windows DuckDB uses the system allocator and the flush does nothing) and lowers then restores the `memory_limit` of up to eight DuckDB instances a pass with no statement in flight, whose configuration is not locked and that carry no DuckLake or MotherDuck catalog, resuming after the last one on the next pass. Each release is logged, and each but the stopped workers is counted in `publisher_memory_releases_total{action}`. When set, it is also the memory ceiling `duckdb.memoryLimit` is derived from. Unset or `0` disables.",
      defaultText: "`0` (the governor is off)",
      aliases: { env: ["PUBLISHER_MAX_MEMORY_BYTES"] },
   }),
   setting({
      key: "memory.highWaterFraction",
      type: number({ above: 0, below: 1 }),
      default: 0.8,
      description:
         "Share of {memory.maxBytes} at which new package loads are refused.",
      notes: "High-water mark (fraction of `PUBLISHER_MEMORY_MAX_BYTES`). Must be in `(0, 1)` and strictly above the low-water mark.",
      aliases: { env: ["PUBLISHER_MEMORY_HIGH_WATER_FRACTION"] },
   }),
   setting({
      key: "memory.lowWaterFraction",
      type: number({ above: 0, below: 1 }),
      default: 0.7,
      description:
         "Share of {memory.maxBytes} at which loads are admitted again; below the high-water mark.",
      notes: "Low-water mark (fraction of `PUBLISHER_MEMORY_MAX_BYTES`). Hysteresis: back-pressure clears when RSS dips below this value.",
      aliases: { env: ["PUBLISHER_MEMORY_LOW_WATER_FRACTION"] },
   }),
   setting({
      key: "memory.checkIntervalMs",
      type: integer({ min: 100 }),
      default: 5000,
      description: "How often the memory governor samples RSS, in ms.",
      notes: "RSS sampling interval (ms). Minimum 100.",
      aliases: { env: ["PUBLISHER_MEMORY_CHECK_INTERVAL_MS"] },
   }),
   setting({
      key: "memory.backpressureEnabled",
      type: boolean(),
      default: true,
      description:
         "The memory governor's 503 refusals above the high-water mark; off keeps its sampling and reporting.",
      notes: "Set to `false` to turn off the memory governor's 503 refusals while it keeps sampling RSS and reporting it. For an operator who needs the refusals off, for example while a workload's memory profile is investigated, without a code change.",
      aliases: { env: ["PUBLISHER_MEMORY_BACKPRESSURE"] },
   }),
   setting({
      key: "memory.stuckReadinessAfterMs",
      type: integer({ min: 0 }),
      default: 600_000,
      description:
         "How long the memory governor may stay back-pressured on native memory, idle and not shrinking, before /health/readiness fails, in ms; 0 turns this off.",
      notes: "The memory governor's escape from a pressure it cannot relieve. Refusing work frees nothing when the memory above the high-water mark is native (DuckDB's buffers and allocator, not the JS heap), so back-pressure can hold for good on a pod that answers every query 503. The governor counts it stuck once back-pressure has held this long with native memory (RSS less the main thread's heap in use) outweighing that heap, no work in flight at any sample (a query, until its handler ends the response or settles, even after its client went away; a query that begins under back-pressure counts once it has run a second, since admission refuses queries and loads within milliseconds, and no stuck decision is made on a sample while one has just begun; a package load, dry run, build-plan re-derivation, container check or read, manifest bind or version table reclaim; an environment being added; an admin table load; a materialization run from its create until it settles; a retrieval index build), and RSS never falling by 5% or more below where the window began. Any sample that breaks a condition starts the window again. Stuck, `/health/readiness` answers 503 (the orchestrator routes elsewhere if it probes readiness: give a Kubernetes container a `readinessProbe` on it), a warning logs RSS, heap, native and the open DuckDB instances by owner, and `publisher_memory_stuck` reads 1. It clears when back-pressure clears, RSS falls by 5% or more below where the window began (a smaller fall does not clear it), or work starts. Heap pressure never counts: refusing work lets the collector catch up. `0` turns the rule off, and with it `memory.stuckExitAfterMs`. Read only while `memory.maxBytes` is set.",
      defaultText: "`600000` (10 minutes)",
   }),
   setting({
      key: "memory.stuckExitAfterMs",
      type: integer({ min: 0 }),
      default: 1_200_000,
      description:
         "How long readiness fails on a stuck memory governor before the process exits so it is restarted, in ms; 0 keeps it running, unready.",
      notes: "The last resort after `memory.stuckReadinessAfterMs`: still stuck this long after readiness began failing, the governor logs an error with RSS, heap, native and the open DuckDB instances by owner and shuts the process down as SIGTERM does, without the drain (access records and telemetry flushed, the store closed), exiting with code `1`; should that shutdown hang, it exits 60 seconds past `shutdown.gracefulCloseTimeoutSeconds` anyway. A shutdown already under way is left to finish, and the exit is armed only once the server has bound its listeners. **Something must restart the process:** Kubernetes does, as does Docker with a restart policy (`--restart unless-stopped`); a server run by hand, or by a supervisor that does not restart it, stays down, so set this to `0` there, wherever the server reads it: a flag wins over the variable, which wins over the file. A restart releases the native memory nothing else could, and drops every loaded package, which the new process loads again. With the defaults the process exits at least 30 minutes after the conditions first held together: the waits run from when every condition last began to hold, not from when back-pressure set in. Both waits are timed on a monotonic clock, so a wall-clock step neither cuts them short nor stretches them. `0` keeps the process running and unready until the condition clears. Read only while `memory.maxBytes` is set.",
      defaultText: "`1200000` (20 minutes)",
   }),
   setting({
      key: "packageLoad.workers",
      type: integer({ min: 1 }),
      default: 1,
      description: "Package-load worker threads.",
      notes: "How many packages compile at once before the server is ready, each on a worker thread of its own. Afterwards {packageLoad.jobsAfterReady} says how many, and never more than this. Must be \u2265 1.",
      aliases: { env: ["PACKAGE_LOAD_WORKERS"] },
   }),
   setting({
      key: "packageLoad.jobsAfterReady",
      type: integer({ min: 1 }),
      default: 2,
      description: "Package-load jobs at once after the server is ready.",
      notes: "How many package-load jobs (a publish, a reload, a watch-mode recompile, the first load of a published version) run at once after the server is ready. The smaller of this and {packageLoad.workers} applies, so raise both to run more; before ready, {packageLoad.workers} alone does. Each further job takes a core from the queries it runs beside, and keeps one more worker alive, with its memory, once that many have run together. `1` leaves queries the most room. Must be \u2265 1.",
   }),
   setting({
      key: "packageLoad.jobTimeoutMs",
      type: integer({ min: 1 }),
      default: 120_000,
      description: "Compile budget of one package load, in ms.",
      notes: "The compile budget of one package load, in its package-load worker. The worker starts none of the work it does for the main thread (render-tag results, pre-aggregation companions and the build plan) after three quarters of it, and leaves what remains to the main thread. A job still running at twice it has its worker stopped, and the load fails with HTTP 504 `PACKAGE_LOAD_TIMEOUT`. The whole load, its fetch, its waits and the main thread's work after the compile included, is bounded by {packageLoad.timeoutMs}, which stops the job sooner when the load runs out of time first.",
      defaultText: "`120000` (2 min)",
      aliases: { env: ["PACKAGE_LOAD_JOB_TIMEOUT_MS"] },
   }),
   setting({
      key: "packageLoad.timeoutMs",
      type: integer({ min: 1 }),
      default: (resolving) =>
         2 * (resolving.get("packageLoad.jobTimeoutMs") as number),
      description: "Deadline of one whole package load, in ms.",
      notes: "Bounds a package load until the package is committed. A request load (a publish, a dry run, a reload with `?reload=true` or `reload_package`) counts from the request's arrival, so the fetch of the package's location and the waits for the package's lock and for a package-load worker count. A load nobody waits on (a boot load, a watch-mode recompile, a background retry, a manifest bind's recompile) counts from when a worker takes its job, so a boot with many packages queued behind one worker does not time out the last of them. A rebind that compiles nothing (a manifest naming the tables the models already compile over) takes no worker, and counts from its own start. The first load of a published version, which every request and query needing that version shares, counts from its own start, so restoring its files and its waits for the files lock and for a worker count; a request that runs out of time waiting on it answers 504 and stops waiting, while the shared load keeps its own deadline and, if it finishes, serves later requests. Either way it covers the compile, the schema reads it makes and the main thread's work after it. At the deadline the load is cancelled: a git clone is killed and an S3 request aborted (a GCS download is only no longer waited on), the queued or running worker job is stopped, and a cancel is sent to the database for every Postgres statement the load sent (a cancel that does not reach the database leaves its statement running on its session); a statement on another database (DuckDB, BigQuery, Snowflake and the rest) is not cancelled and runs to its end, and the load answers promptly only because its worker is terminated and a main-thread phase stops at the next phase check. Nothing is committed (save a same-version publish's new `manifestLocation`, recorded before its load, and the input contract a published version's first load captured and stored before the deadline passed, each of which the 504's message names), the package keeps serving what it served before, and the load fails with HTTP 504 `PACKAGE_LOAD_TIMEOUT`, its message naming the phase it was in; a boot or watch load reports it in `/status` `loadErrors` with the code `package-load-timeout`. A publish, a reload or a `reload_package` whose client disconnects is cancelled the same way until it commits: a same-version publish that has recorded its new `manifestLocation` runs its bind to the end despite a disconnect. A same-version publish of a version already loaded whose bind runs out of time is not a 504: as any bind failure, it answers 200 with `manifestBindingStatus: bind_failed`. Defaults to twice {packageLoad.jobTimeoutMs}, the longest a load's compile could already run.",
      defaultText: "twice {packageLoad.jobTimeoutMs}",
   }),
   setting({
      key: "packageLoad.rebuildCompiledModels",
      type: boolean(),
      default: false,
      description:
         "Delete every compiled model kept on disk at the start, and compile them all again.",
      notes: "For a fault that may lie in a compiled model kept on disk: with `true`, a start deletes them all before it reads one, and compiles every model again, so the start takes as long as the first one did. Set it for one start and then remove it; while it is set, every start does the same. Nothing else is lost: a kept model holds only what its package's files and input contract give.",
   }),
   setting({
      key: "packageLoad.schemaCacheBytes",
      type: integer({ min: 0 }),
      default: DEFAULT_PACKAGE_LOAD_SCHEMA_CACHE_BYTES,
      description:
         "Serialized schema each package-load worker caches across loads, in bytes; 0 turns it off.",
      notes: "Serialized size of the table and SQL schemas each package-load worker keeps across loads, so a model's repeated and later requests for the same table skip the round trip to the main thread. Least recently used entries go first. Scoped per environment and per connection instance, so editing a connection drops its entries. An explicit refresh (a reload with `?reload=true` or `reload_package`, or a publish) fetches every table and SQL schema the package reads again, in the connection's own cache too, and every worker drops its old entry; a watch-mode recompile and a boot read the cached schemas. Heap use is a few times the serialized size. `0` disables it; empty takes the default, and a value that is not a byte count stops the server from starting.",
      defaultText: "`16777216` (16 MiB)",
      aliases: { env: ["PACKAGE_LOAD_SCHEMA_CACHE_BYTES"] },
   }),
   setting({
      key: "packageLoad.modelCacheMaxBytes",
      type: integer({ min: 0 }),
      description:
         "Memory for compiled models, in bytes; unset, a quarter of the server's memory, at most 1 GiB.",
      notes: 'How much memory the server keeps compiled models in, estimated from the size of their files on disk. **Unset derives it:** a quarter of the memory ceiling that `duckdb.memoryLimit` is derived from, and at most 1 GiB, so 512 MiB with 2 GiB of memory and 1 GiB from 4 GiB on. Over it, the model used longest ago leaves memory, and the next query that needs it reads it from disk again, with no compile. A model that a query is using never leaves, so memory passes this while the models in use do not fit. Package versions with the same files share one model. What the server works out about a model and keeps beside it, such as the texts of its files, is not counted. `0` keeps nothing between queries. Compare `publisher_model_cache_bytes` with `publisher_model_cache_max_bytes`, and look at `publisher_model_cache_reads_total{from="disk"}`, to see whether it fits.',
      defaultText: "derived: a quarter of the memory ceiling, at most 1 GiB",
   }),
];
