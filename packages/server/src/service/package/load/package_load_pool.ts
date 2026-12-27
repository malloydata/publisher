// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Main-thread half of the package-load worker pool.
 *
 * Malloy compile is synchronous JavaScript; a large package can hold the event
 * loop long enough to fail the Kubernetes liveness probe and restart the pod.
 * This pool runs the CPU-bound bulk of `Package.create` in `worker_threads`
 * workers instead. The pool is REQUIRED: there is no in-process fallback, and
 * `PACKAGE_LOAD_WORKERS=0` throws at boot. Pool failures reject `loadPackage()`,
 * which `Package.loadViaWorker` rewraps as a 503.
 *
 * - Workers spawn lazily, up to `PACKAGE_LOAD_WORKERS`, and take jobs only
 *   after their `ready` handshake.
 * - One job per worker: compile does not overlap inside one event loop, so a
 *   second job only doubles both latencies. Excess jobs queue here. A worker's
 *   proxy RPCs back to this thread are part of its job, routed by `jobId` to
 *   that job's live `MalloyConfig`.
 * - A worker that fails to spawn, or exits mid-job, fails its jobs and is
 *   pruned; the next dispatch respawns.
 * - A job past its limit terminates its worker rather than leave a zombie
 *   compile burning CPU, and the worker is retired so no queued load goes to it
 *   while it exits. * - A served copy's pass (`compileServedCopy`) takes only a worker that is
 *   ready and idle now, with nothing queued, and never queues or waits for one: a
 *   query may be waiting on it, and its caller compiles inline instead.
 */
import { trackBackgroundWork } from "../../core/background_work";
import {
   nextRefreshTimestamp,
   readSqlSchema,
   readTableSchemas,
} from "../../inputs/schema_reader";
import { errorCodeOf } from "../../../error_code";
import {
   upstreamTableKey,
   type UpstreamSchemaReader,
   type UpstreamSchemaReading,
   type UpstreamTable,
} from "../../materialization/domain/upstream_schemas";
import type { TargetContainerReader } from "../../materialization/domain/target_containers";
import type {
   Connection,
   FetchSchemaOptions,
   InfoConnection,
   LookupConnection,
   MalloyConfig,
   ModelDef,
   SQLSchemaRequest,
   SQLSourceDef,
   TableSourceDef,
} from "@malloydata/malloy";
import * as Malloy from "@malloydata/malloy-interfaces";
import { Worker } from "node:worker_threads";
import { dirname, join } from "path";
import { fileURLToPath, pathToFileURL } from "url";

import {
   DatabaseBusyError,
   databaseBusyMarker,
   databaseRefusedRead,
   duckDBRefusalOfMessage,
   isLoadRefusal,
   type LoadRefusal,
   PackageLoadTimeoutError,
   type PackageLoadTimeoutSetting,
} from "../../../errors";
import { logger } from "../../../logger";
import { UnknownConnectionKeys } from "../../address/stored_identity";
import { connectionStoredIdentity } from "../stored_address_port";
import { packageLoadTimes } from "../../../package_load_metrics";
import { recordUnhandledRejection } from "../../../process_safety";
import {
   databaseFailureClass,
   isTransientDatabaseMessage,
} from "../../../transient_database_errors";
import { withMetrics } from "../../../telemetry";
import {
   currentCompileReason,
   recordModelCompile,
   UNNAMED_COMPILE,
   type CountedCompileReason,
} from "../../../model_compiles";
import type { PlanDiagnostic } from "../../materialization/domain/plan_diagnostic";
import { reportUnreturnedPlanFindings } from "../../materialization/domain/unreturned_plan_findings";
import { ImportOutsidePackageError, errMessage } from "../../../utils";
import { Settings, settings } from "../../../settings";
import { plansProxiesAsHost } from "../../core/simulation";
import type {
   PackageMaterializationConfig,
   PackageScope,
} from "../../core/package_manifest";
import type { PackageRetrievalSettings } from "../package_retrieval_settings";
import type { ApiPackageWarning } from "../../governance/classification";
import type { DeprecatedManifestKey } from "../../deprecated/manifest_keys";
import type {
   MakeSavesRequest,
   MakeSavesResult,
   CompileServedCopyRequest,
   CompileServedCopyResult,
   ConnectionMetadataRequest,
   ConnectionMetadataResponse,
   LoadPackageError,
   LoadPackageRequest,
   LoadPackageResult,
   ForgetSchemasMessage,
   MainToWorkerMessage,
   ReadInputsRequest,
   ReadInputsResponse,
   ReadUrlRequest,
   ReadUrlResponse,
   RpcErrorResponse,
   SchemaForSqlRequest,
   SchemaForSqlResponse,
   UpstreamSchemasRequest,
   UpstreamSchemasResponse,
   TargetContainersRequest,
   TargetContainersResponse,
   SchemaForTablesRequest,
   SchemaForTablesResponse,
   SerializedModel,
   WorkerLogMessage,
   WorkflowsRead,
   WorkerToMainMessage,
} from "./protocol";
import type { WalkedWorkflows, WorkflowsJob } from "./package_metadata";
import {
   checkCompileServedCopyResult,
   checkMakeSavesResult,
   checkLoadPackageResult,
} from "./protocol_decode";
import {
   destinationMoveOf,
   extractAddressesOf,
   extractBinderOf,
} from "../../extracts/extract_binding";
import { unlessAborted } from "../../core/unless_aborted";
import {
   boundExtractFiles,
   withGeneratedNamesMapped,
} from "../../extracts/extract_scan";
import {
   catalogConnection,
   connectionAsConfigured,
   extractBoundView,
   connectionTypeOf,
   managedSchemasOf,
   remoteConnectionTypeOf,
} from "../../connections/connection_type";
import { SchemaRefetches } from "./schema_refetch";
import {
   backoffDelayMs,
   DEFAULT_RETRY,
   type RetryPolicy,
} from "../../../http_retry";
import { sqlKey } from "@malloydata/malloy";
import {
   inMetadataLane,
   WAIT_DEADLINE_GRACE_MS,
   withSessionScope,
} from "../../sessions/scope";
import {
   loadDispatchHandle,
   loadPhaseSetter,
   scheduleAt,
   outsideAnyLoad,
   packageLoadSignal,
} from "../../sessions/package_load_deadline";
import {
   outsidePackageSandboxUse,
   withPackageSandboxUse,
} from "../../duckdb/package_sandbox_use";

// ──────────────────────────────────────────────────────────────────────
// Configuration
// ──────────────────────────────────────────────────────────────────────

/**
 * The configured pool size (`packageLoad.workers`, `PACKAGE_LOAD_WORKERS`,
 * default 1). There is deliberately no way to turn the pool off: compiling on
 * the main event loop is what fails the liveness probe.
 */
export function getPackageLoadWorkerCount(): number {
   return settings.get("packageLoad.workers");
}

export { DEFAULT_PACKAGE_LOAD_SCHEMA_CACHE_BYTES } from "../../../constants";

/**
 * Serialized bytes of schema each worker caches across loads
 * (`packageLoad.schemaCacheBytes`; see `schema_cache.ts`); 0 disables it.
 */
export function getPackageLoadSchemaCacheBytes(): number {
   return settings.get("packageLoad.schemaCacheBytes");
}

/**
 * The share of a job's timeout the worker spends on work for the main thread,
 * render-tag results, pre-aggregation companions and the build plan, before
 * leaving the rest to it (see LoadPackageRequest.mainThreadWorkBudgetMs).
 */
const MAIN_THREAD_WORK_BUDGET_SHARE = 0.75;

/**
 * How many times `packageLoad.jobTimeoutMs` the pool lets a job run when its
 * load's deadline (`packageLoad.timeoutMs`) leaves it longer. The timeout
 * bounds the compile; the main-thread work interleaved with it starts no new
 * piece past MAIN_THREAD_WORK_BUDGET_SHARE, so a job whose compile fits the
 * timeout finishes within twice it.
 */
const JOB_LIMIT_FACTOR = 2;

/**
 * How long a freshly-spawned worker has to send its `ready` handshake (e.g.
 * if its bundle or a native module fails to load). Separate from the job
 * timeout so a slow start does not eat the job's budget.
 */
const WORKER_SPAWN_TIMEOUT_MS = 30_000;

// ──────────────────────────────────────────────────────────────────────
// Internal types
// ──────────────────────────────────────────────────────────────────────

interface JobContext {
   /**
    * The upstream tables' catalog readings this job made, by
    * `upstreamTableKey`: a later ask for the same table answers from them.
    */
   upstreamReadings?: Map<string, UpstreamSchemaReading>;
   /**
    * Keys of {@link upstreamReadings} whose read failed and stand on the
    * table's last reading (`UpstreamSchemasRequest.current` omits them).
    */
   upstreamStale?: Set<string>;
   /**
    * Keys of {@link upstreamReadings} a capture read without recording
    * (`UpstreamSchemasRequest.current`): a plan that consumes one records it
    * then, as its own read would have, and none is recorded otherwise.
    */
   unrecordedReadings?: Set<string>;
   /**
    * The digest of the connection each of {@link unrecordedReadings} was
    * read on, by key: a plan records it only on that same connection.
    */
   unrecordedDigests?: Map<string, string>;
   jobId: string;
   pw: PoolWorker;
   /** When the job is cut off, on `performance.now()`: its reads wait for a session until then. */
   cutoffAt?: number;
   connections: LookupConnection<InfoConnection>;
   /**
    * A job with an input contract: a connection's facts from its settings
    * ({@link connectionAsConfigured}), undefined where it must be looked up.
    */
   asConfigured?: (name: string) => Promise<InfoConnection | undefined>;
   urlReader: PackageLoadUrlReader;
   /** Settles the job with its result message, checked by kind. */
   resolve: (result: JobResult) => void;
   reject: (err: Error) => void;
   /** A package load, a served copy's pass (which a busy database never stops early), or saves to make. */
   kind: "load" | "served-copy" | "saves";
   /** What the job's model compiles are counted under. */
   compileReason: CountedCompileReason;
   /**
    * Set once a lookup or schema read for a load was refused (its database
    * busy, or its DuckDB instance being replaced or lost): every later request
    * the worker makes for the job is answered with this at once, so its
    * compile ends in moments instead of waiting on each table, and the job
    * then settles with this 503 rather than its result. The caller hears only
    * then, so its cleanup (closing the package's connections, removing its
    * directory) never runs while the worker is still reading through them.
    * The worker boundary keeps no error class, so only this keeps the type.
    */
   refusal?: LoadRefusal;
   /**
    * Set once a read of the load failed with a fatal error that killed the
    * DuckDB instance (not its invalidation answer): the load's own read is
    * the cause, so it ends as its compile error. The refusals its siblings
    * meet on the dead instance never settle it, so a package that kills
    * DuckDB is not rerun elsewhere as a transient outage.
    */
   killedInstance?: boolean;
   /**
    * A served copy's pass only: each connection a schema read found busy,
    * with the database's words. A later read on it is answered with those
    * words as its error, as the database would answer it, without opening a
    * session; the pass fails as a compile error and is never rejected, since
    * a rejected pass is compiled again on this thread against the same
    * database.
    */
   busyConnections?: Map<string, string>;
   /** Stops the job's limit timer. */
   clearTimer: () => void;
   /**
    * When its load's deadline passes, on `performance.now()`: the main
    * thread's reads for the job (its upstream catalog reads) run outside the
    * load's async context, so they are told it here.
    */
   deadlineAt?: number;
   /**
    * When a refreshing load was requested, on `performance.now()`: a refetch
    * begun since answers it (see SchemaRefetches).
    */
   refreshRequestedAt?: number;
   /** See {@link LoadPackageJob.upstreamSchemas}. */
   upstreamSchemas?: UpstreamSchemaReader;
   /** See {@link LoadPackageJob.targetContainers}. */
   targetContainers?: TargetContainerReader;
   /** See {@link MakeSavesJob.read}. */
   readInputs?: MakeSavesJob["read"];
   /**
    * The job's signal, its load's joined with {@link cancel}: its worker
    * requests are answered under it, so a schema read the job sent is
    * cancelled with the load, or when the job is stopped.
    */
   signal: AbortSignal;
   /** Aborted when the job is stopped (its limit, a cancel), whatever its load. */
   cancel: AbortController;
   /** A load's package, which its unreturned plan findings name. */
   packageName?: string;
   /**
    * A load's plan findings the worker sent as it collected them: handed on
    * when the job fails or times out, since its plan never comes back.
    */
   planFindings?: PlanDiagnostic[];
}

/**
 * How long a background job may wait behind foreground jobs before a free
 * worker takes it anyway, so sustained user load never starves a connection
 * edit's re-derivation (whose readers would otherwise answer 503 forever).
 */
export const BACKGROUND_JOB_MAX_WAIT_MS = 30_000;

/**
 * Which queued job a free worker takes: the oldest background job once it has
 * waited {@link BACKGROUND_JOB_MAX_WAIT_MS}, otherwise the oldest foreground
 * job, or the oldest background job when no foreground job waits (see
 * LoadPackageJob.background). A job without `enqueuedAt` never ages.
 */
export function nextQueuedJobIndex(
   queue: readonly {
      request: { background?: boolean };
      enqueuedAt?: number;
   }[],
   now: number = Date.now(),
   maxBackgroundWaitMs: number = BACKGROUND_JOB_MAX_WAIT_MS,
): number {
   const background = queue.findIndex((q) => q.request.background);
   const waitedSince =
      background >= 0 ? queue[background].enqueuedAt : undefined;
   if (waitedSince !== undefined && now - waitedSince >= maxBackgroundWaitMs) {
      return background;
   }
   const foreground = queue.findIndex((q) => !q.request.background);
   return foreground >= 0 ? foreground : 0;
}

/** `compileReason`: why it was asked for, which its worker cannot tell. */
type QueuedJob = { compileReason: CountedCompileReason } & (
   | {
        kind: "load";
        request: LoadPackageJob;
        /** The job's connections: the package's, its extracts bound for this compile. */
        connections: LookupConnection<InfoConnection>;
        /** The connections the compiled files declare extracts into. */
        extractConnections: ReadonlySet<string>;
        /** See JobContext.refreshRequestedAt. */
        refreshRequestedAt?: number;
        /** When it was queued, for {@link nextQueuedJobIndex}'s aging. */
        enqueuedAt?: number;
        resolve: (result: LoadPackageOutcome) => void;
        reject: (err: Error) => void;
        /** See {@link LoadPackageJob.signal}. */
        signal?: AbortSignal;
        /**
         * Told when a worker takes the job: the load's phase moves on, a
         * load nobody waits on starts its deadline, and it answers when the
         * deadline passes (on `performance.now()`).
         */
        onDispatched?: () => number | undefined;
        /** Its job id once dispatched, so an abort finds the running job. */
        jobId?: string;
     }
   | {
        kind: "served-copy";
        request: CompileServedCopyJob;
        enqueuedAt?: number;
        resolve: (result: CompileServedCopyResult) => void;
        reject: (err: Error) => void;
     }
   | {
        kind: "saves";
        request: MakeSavesJob;
        enqueuedAt?: number;
        resolve: (answer: unknown) => void;
        reject: (err: Error) => void;
        /** See {@link MakeSavesJob.signal}. */
        signal?: AbortSignal;
        /** These two as for a load. */
        onDispatched?: () => number | undefined;
        jobId?: string;
     }
);

type CancellableJob = QueuedJob & { kind: "load" | "saves" };

type JobResult = LoadPackageResult | CompileServedCopyResult | MakeSavesResult;

/**
 * A worker's exit comes before its heap is unmapped: on Linux with Bun 1.4.4
 * RSS had barely moved at the exit and fell within half a second of it.
 */
const STOPPED_WORKER_SETTLE_MS = 500;

/** For a job that is given every schema it reads. */
const NO_CONNECTIONS: LookupConnection<InfoConnection> = {
   lookupConnection: () =>
      Promise.reject(new Error("a job that makes saves reads no database")),
};

interface PoolWorker {
   id: number;
   worker: Worker;
   ready: Promise<void>;
   inFlight: Set<string>; // job ids; at most one
   exited: boolean;
   /** Its `ready` handshake arrived: a job dispatched to it starts now. */
   isReady: boolean;
   /**
    * Stopping and not yet exited: terminated after a job timeout or while idle
    * (stopIdleWorkers), or failed to start or errored. It takes no new job, but holds its slot until it exits,
    * so the pool never runs more than `maxWorkers` threads.
    */
   retiring: boolean;
   /** Retired by {@link PackageLoadPool.stopIdleWorkers}: its exit is no fault. */
   stopped?: true;
   /** Its JS heap in use at the last reading (see workerHeapUsedBytes). */
   heapUsedBytes?: number;
   /** A heap reading it has not answered yet. */
   heapReading?: Promise<void>;
}

/** The URL-reader shape the pool dispatches a worker's `read-url` requests to. */
export interface PackageLoadUrlReader {
   readURL(
      url: URL,
   ): Promise<string | { contents: string; invalidationKey?: unknown }>;
}

export interface LoadPackageJob {
   packagePath: string;
   packageName: string;
   /** See {@link LoadPackageRequest.environmentName}. */
   environmentName: string;
   /**
    * The live MalloyConfig. It stays on this thread, which answers the
    * worker's proxy RPCs against `config.connections`.
    */
   malloyConfig: MalloyConfig;
   /** Default connection name (passed verbatim to the worker). */
   defaultConnectionName: string | null;
   /** Custom URLReader for non-file:// imports; falls back to fs in the worker. */
   urlReader?: PackageLoadUrlReader;
   /**
    * Reads the catalog types of the tables a build reads, for the address
    * fingerprint (materialization's `readUpstreamSchemas`). Absent, every
    * table reads as `unread: "unparseable"`: a caller that compiles no
    * materialization (a dry run, a test) need not pass it.
    */
   upstreamSchemas?: UpstreamSchemaReader;
   /**
    * Reads whether the containers the plan's database tables are placed in
    * exist (materialization's `readTargetContainers`). Absent, none is read
    * and none is refused for it.
    */
   targetContainers?: TargetContainerReader;
   /** Optional buildManifest passed through to Malloy Runtime. */
   buildManifest?: unknown;
   /**
    * The package installs what this compile produces (a load, a reload), so
    * the extract binding it compiled under serves the package's queries once
    * it settles (extracts/extract_binding.ts).
    */
   adoptExtracts?: boolean;
   /** Optional in-memory model replacement for a package compile dry-run. */
   replacement?: { modelPath: string; source: string };
   /** More in-memory files for a package compile dry-run (a request's `files` overlay). */
   overlay?: { modelPath: string; source: string }[];
   /** See {@link LoadPackageRequest.rewrites}. */
   rewrites?: { modelPath: string; source: string }[];
   /** See {@link LoadPackageRequest.extractReaderStored}. */
   extractReaderStored?: LoadPackageRequest["extractReaderStored"];
   /** See {@link LoadPackageRequest.extractBound}. */
   extractBound?: LoadPackageRequest["extractBound"];
   /** Return non-fatal compiler diagnostics for dry-run reporting. */
   collectProblems?: boolean;
   /** See {@link LoadPackageRequest.computeBuildPlan}. */
   computeBuildPlan?: boolean;
   /** See {@link LoadPackageRequest.refuseInvalidAnnotations}. */
   refuseInvalidAnnotations?: boolean;
   /** See {@link LoadPackageRequest.withIndexFreshness}. */
   withIndexFreshness?: boolean;
   /** See {@link LoadPackageRequest.publishedVersion}. */
   publishedVersion?: boolean;
   /** See {@link LoadPackageRequest.version}. */
   version?: LoadPackageRequest["version"];
   /** See {@link LoadPackageRequest.withEntities}. */
   withEntities?: boolean;
   /** See {@link LoadPackageRequest.readWorkflows}. */
   readWorkflows?: { bundledSkillNames: readonly string[] };
   /** See {@link LoadPackageRequest.inputs}. */
   inputs?: LoadPackageRequest["inputs"];
   /**
    * Background work (a connection edit's build-plan re-derivation): stays on
    * this thread's queue behind every foreground job, so a publish or reload
    * waits for at most the background job already running, never a backlog.
    */
   background?: boolean;
   /**
    * An explicit refresh (a reload, a publish): refetch every schema the load
    * reads, here and in every worker's cache (see
    * {@link LoadPackageRequest.refreshTimestamp}).
    */
   refreshSchemas?: boolean;
   /**
    * Cancels the job: a queued one leaves the queue, a running one has its
    * worker terminated, and the load rejects with the signal's reason. The
    * current package load's (package_load_deadline.ts) when absent.
    */
   signal?: AbortSignal;
}

/** Saves to make on a worker: a job of the maker (compile/saves/make_saves.ts). */
export interface MakeSavesJob {
   /** The package's folder. */
   packagePath: string;
   packageName: string;
   job: unknown;
   /** Reads the inputs the job lacks, here, where the connections are. */
   read(missing: unknown): Promise<unknown>;
   /** Nobody waits for it: a load that somebody waits for goes first. */
   background?: boolean;
   /** Cancels the job, as {@link LoadPackageJob.signal} does a load. */
   signal?: AbortSignal;
}

/** One pass of a model's served copy to compile (see CompileServedCopyRequest). */
export interface CompileServedCopyJob {
   packagePath: string;
   /** See {@link CompileServedCopyRequest.environmentName}. */
   environmentName: string;
   modelPath: string;
   /**
    * The served copy's connections. They stay on this thread, which answers
    * the worker's proxy RPCs against them.
    */
   malloyConfig: MalloyConfig;
   defaultConnectionName: string | null;
   /** The re-rooted files, by overlay key. */
   files: ReadonlyMap<string, string>;
   /** See {@link CompileServedCopyRequest.virtualMap}. */
   virtualMap?: ReadonlyMap<string, ReadonlyMap<string, string>>;
   /** See {@link CompileServedCopyRequest.contract}. */
   contract?: CompileServedCopyRequest["contract"];
   /** See {@link LoadPackageRequest.extractBound}. */
   extractBound?: LoadPackageRequest["extractBound"];
   /** Never background work: a query may be waiting on it. */
   background?: undefined;
}

/**
 * `LoadPackageResult` with `modelDef` / `sourceInfos` restored to their Malloy
 * types. `filterMap` stays the wire array; `Model.fromSerialized` builds a
 * `Map` only for models it uses.
 */
export interface LoadPackageOutcome {
   packageMetadata: {
      name?: string;
      description?: string;
      location?: string;
      explores?: string[];
      queryableSources?: "declared" | "all";
      manifestLocation?: string | null;
      materialization?: PackageMaterializationConfig | null;
      scope?: PackageScope;
      /** See {@link LoadPackageResult.packageMetadata.manifestWarnings}. */
      manifestWarnings?: string[];
      /** Deprecated publisher.json keys the manifest declares, at any value. */
      deprecatedManifestKeys?: DeprecatedManifestKey[];
      /** See {@link LoadPackageResult.packageMetadata.retrieval}. */
      retrieval?: PackageRetrievalSettings;
      /** See {@link LoadPackageResult.packageMetadata.manifestFindings}. */
      manifestFindings?: ApiPackageWarning[];
      /** See {@link LoadPackageResult.packageMetadata.workflowsRead}. */
      workflowsRead?: WorkflowsRead;
   };
   replacementMatchedExisting?: boolean;
   models: Array<
      Omit<SerializedModel, "modelDef" | "sourceInfos"> & {
         modelDef?: ModelDef;
         sourceInfos?: Malloy.SourceInfo[];
      }
   >;
   loadDurationMs: number;
   /** Per-load phase timing breakdown (see {@link LoadPackageResult.timings}). */
   timings: LoadPackageResult["timings"];
   /** See {@link LoadPackageResult.buildPlan}. */
   buildPlan?: LoadPackageResult["buildPlan"];
   /** See {@link LoadPackageResult.indexReach}. */
   indexReach?: LoadPackageResult["indexReach"];
   /** See {@link LoadPackageResult.indexFreshness}. */
   indexFreshness?: LoadPackageResult["indexFreshness"];
   /** See {@link LoadPackageResult.fileDigests}. */
   fileDigests?: Readonly<Record<string, string>>;
   /** See {@link LoadPackageResult.notebookDigests}. */
   notebookDigests?: Readonly<Record<string, string>>;
   /** See {@link LoadPackageResult.sourceContentSha}. */
   sourceContentSha?: string;
   /** See {@link LoadPackageResult.refused}. */
   refused?: LoadPackageResult["refused"];
   /** See {@link LoadPackageResult.inputs}. */
   inputs?: LoadPackageResult["inputs"];
   /** See {@link LoadPackageResult.compiledFromContract}. */
   compiledFromContract?: true;
}

// ──────────────────────────────────────────────────────────────────────
// Path to the bundled worker script
// ──────────────────────────────────────────────────────────────────────

/**
 * Locate the worker entrypoint: the bundled `package_load_worker.mjs` in a
 * build, or its source in boot/ under Bun (dev and `bun test`). `pathToFileURL`,
 * not a `file://` template, so a Windows `D:\` path is not parsed as a host.
 */
function resolveWorkerScript(): URL {
   const thisFile = fileURLToPath(import.meta.url);
   const thisDir = dirname(thisFile);
   const distCandidate = join(thisDir, "package_load_worker.mjs");
   if (thisFile.endsWith(".mjs") || thisFile.endsWith(".js")) {
      return pathToFileURL(distCandidate);
   }
   const tsCandidate = join(thisDir, "../../../boot/package_load_worker.ts");
   return pathToFileURL(tsCandidate);
}

/**
 * When a job started at `now` is stopped, and which setting that is: twice
 * the compile budget (`jobLimitMs`), or its load's deadline (`deadlineAt`)
 * when that comes first. Absolute times on `performance.now()`, so a budget
 * longer than a timer takes is still compared as it is.
 */
export function jobCutoffOf(
   now: number,
   jobLimitMs: number,
   deadlineAt: number | undefined,
): { at: number; setting: PackageLoadTimeoutSetting } {
   const jobCutoff = now + jobLimitMs;
   return deadlineAt !== undefined && deadlineAt < jobCutoff
      ? { at: deadlineAt, setting: "packageLoad.timeoutMs" }
      : { at: jobCutoff, setting: "packageLoad.jobTimeoutMs" };
}

// ──────────────────────────────────────────────────────────────────────
// The pool
// ──────────────────────────────────────────────────────────────────────

/**
 * Note a job's new upstream readings (`UpstreamSchemasRequest`): a failed read answered from the table's last reading as
 * stale; and a capture's (`current`) reading as unrecorded, with the digest
 * of the connection it was read on, for a plan to record. A stale reading
 * is never unrecorded: a plan reads it, but it never becomes a table's last
 * reading.
 */
export function noteJobReadings(
   state: {
      upstreamStale?: Set<string>;
      unrecordedReadings?: Set<string>;
      unrecordedDigests?: Map<string, string>;
   },
   readings: Readonly<Record<string, UpstreamSchemaReading>>,
   read: {
      failures: ReadonlyMap<string, unknown>;
      digestsRead: ReadonlyMap<string, string>;
      tables: readonly UpstreamTable[];
      current: boolean;
   },
): void {
   const connectionOf = new Map(
      read.tables.map((t) => [upstreamTableKey(t), t.connectionName]),
   );
   for (const [key, reading] of Object.entries(readings)) {
      // A failed read answered from the table's last reading.
      const stale = read.failures.has(key) && "columns" in reading;
      if (stale) (state.upstreamStale ??= new Set()).add(key);
      if (read.current && !stale) {
         (state.unrecordedReadings ??= new Set()).add(key);
         const digest = read.digestsRead.get(connectionOf.get(key) ?? "");
         if (digest !== undefined) {
            (state.unrecordedDigests ??= new Map()).set(key, digest);
         }
      }
   }
}

/** The worker exited while it ran the job: out of memory, or a crash. */
export class PackageLoadWorkerExitedError extends Error {}

export class PackageLoadPool {
   private readonly workers: PoolWorker[] = [];
   private readonly queue: QueuedJob[] = [];
   private readonly jobs = new Map<string, JobContext>();
   /** How many jobs run at once, each on a worker of its own. */
   private maxWorkers: number;
   private nextWorkerId = 0;
   private nextJobId = 0;
   private shuttingDown = false;
   /** {@link stopIdleWorkers} has stopped a worker: a pool left with none may owe it to that. */
   private stoppedForMemory = false;
   private readonly workerScript: URL;
   private readonly schemaCacheBytes: number;
   private readonly mainThreadWorkBudgetMs: number;
   private readonly jobTimeoutMs: number;
   private readonly refusedReadRetry: RefusedReadRetry;
   /** How long a job may run before it is terminated (see JOB_LIMIT_FACTOR). */
   private readonly jobLimitMs: number;
   /** Refreshing loads' refetches, shared while they overlap. */
   private readonly tableRefetches: SchemaRefetches<{
      schema?: TableSourceDef;
      error?: string;
   }>;
   private readonly sqlRefetches: SchemaRefetches<{
      structDef?: SQLSourceDef;
      error?: string;
   }>;

   constructor(
      maxWorkers: number,
      workerScript?: URL,
      options: {
         /** See LoadPackageRequest.mainThreadWorkBudgetMs. */
         mainThreadWorkBudgetMs?: number;
         /** Overrides `packageLoad.jobTimeoutMs`. */
         jobTimeoutMs?: number;
         /** Overrides {@link REFUSED_READ_RETRY}, so a test need not wait. */
         refusedReadRetry?: RefusedReadRetry;
      } = {},
   ) {
      if (!Number.isFinite(maxWorkers) || maxWorkers < 1) {
         throw new Error(
            `PackageLoadPool requires maxWorkers >= 1 (got ${maxWorkers}); ` +
               `see getPackageLoadWorkerCount().`,
         );
      }
      this.maxWorkers = maxWorkers;
      this.workerScript = workerScript ?? resolveWorkerScript();
      this.schemaCacheBytes = getPackageLoadSchemaCacheBytes();
      // The compile budget of one job, so a hung worker cannot leak a Promise
      // forever. Generous enough for cold starts.
      this.jobTimeoutMs =
         options.jobTimeoutMs ?? settings.get("packageLoad.jobTimeoutMs");
      this.jobLimitMs = JOB_LIMIT_FACTOR * this.jobTimeoutMs;
      // A refreshing load can wait in the queue before its job runs.
      const refetchWindowMs = this.jobLimitMs + this.jobTimeoutMs;
      this.tableRefetches = new SchemaRefetches(refetchWindowMs);
      this.sqlRefetches = new SchemaRefetches(refetchWindowMs);
      this.mainThreadWorkBudgetMs =
         options.mainThreadWorkBudgetMs ??
         MAIN_THREAD_WORK_BUDGET_SHARE * this.jobTimeoutMs;
      this.refusedReadRetry = options.refusedReadRetry ?? REFUSED_READ_RETRY;
   }

   get size(): number {
      return this.workers.filter((w) => !w.exited).length;
   }

   /** What the live workers' JS heaps held at their last readings, summed. */
   get lastWorkerHeapUsedBytes(): number {
      return this.workers.reduce(
         (sum, w) => sum + (w.exited ? 0 : (w.heapUsedBytes ?? 0)),
         0,
      );
   }

   /**
    * The JS heap in use in the live workers, summed. Each worker answers for
    * its own heap, which it cannot do while it compiles, so a reading waits at
    * most `waitMs` and a busy worker counts at its last one. It is asked once
    * until it answers, however often this is called.
    */
   async workerHeapUsedBytes(waitMs = 250): Promise<number> {
      const readings = this.workers
         .filter((w) => w.isReady && !w.exited && !w.retiring)
         .map(
            (w) =>
               (w.heapReading ??= w.worker
                  .getHeapStatistics()
                  .then(
                     (heap) => {
                        w.heapUsedBytes = heap.used_heap_size;
                     },
                     // It is exiting: its heap goes with it.
                     () => {},
                  )
                  .finally(() => {
                     w.heapReading = undefined;
                  })),
         );
      if (readings.length > 0) {
         let timer: ReturnType<typeof setTimeout> | undefined;
         await Promise.race([
            Promise.all(readings),
            new Promise<void>((resolve) => {
               timer = setTimeout(resolve, waitMs);
            }),
         ]);
         clearTimeout(timer);
      }
      return this.lastWorkerHeapUsedBytes;
   }

   /** Test-only: whether shutdown() has been called. */
   get isShutDownForTests(): boolean {
      return this.shuttingDown;
   }

   /**
    * Submit a package for off-thread load. Per-model compile failures come
    * back inside the outcome (`model.compilationError`); the Promise rejects
    * only for whole-package or pool failures.
    */
   async loadPackage(request: LoadPackageJob): Promise<LoadPackageOutcome> {
      if (this.shuttingDown) {
         throw new Error("PackageLoadPool is shutting down");
      }
      const signal = request.signal ?? packageLoadSignal();
      const dispatched = loadDispatchHandle();
      const setPhase = loadPhaseSetter();
      signal?.throwIfAborted();
      // Preparing the extracts can read a build manifest: the load stops
      // waiting for it when cancelled, and a late result is never adopted.
      const compiled = await unlessAborted(compileConnections(request), signal);
      const { connections, extractConnections, adopt, mapNames } = compiled;
      request = compiled.request;
      signal?.throwIfAborted();
      setPhase?.("waiting for a package-load worker");
      let onAbort: (() => void) | undefined;
      const outcome = await new Promise<LoadPackageOutcome>(
         (resolve, reject) => {
            const queued: QueuedJob & { kind: "load" } = {
               kind: "load",
               compileReason: currentCompileReason(),
               request,
               connections,
               extractConnections,
               resolve,
               reject,
               enqueuedAt: Date.now(),
               // When it is asked for, not when a worker takes it, so loads
               // queued behind one worker share each other's refetches.
               ...(request.refreshSchemas
                  ? { refreshRequestedAt: performance.now() }
                  : {}),
               ...(signal ? { signal } : {}),
               ...(dispatched ? { onDispatched: dispatched } : {}),
            };
            if (signal) {
               onAbort = () => this.cancelJob(queued, signal.reason);
               signal.addEventListener("abort", onAbort, { once: true });
            }
            this.queue.push(queued);
            this.tryDispatch();
         },
      )
         .catch((error: unknown) => {
            throw mapNames ? withNamesMapped(error, mapNames) : error;
         })
         .finally(() => {
            if (onAbort) signal?.removeEventListener("abort", onAbort);
         });
      const result = mapNames
         ? withDiagnosticNamesMapped(outcome, mapNames)
         : outcome;
      // Adopted by the caller once it accepts the models
      // (adoptOutcomeExtracts), never here: a reload cancelled before it
      // installs leaves the binding the served models were compiled under.
      if (adopt) pendingExtractAdoptions.set(result, adopt);
      return result;
   }

   /**
    * Compile one pass of a served copy on a worker that is ready and idle
    * now, or undefined when none is (every worker busy or starting, or a job
    * already queued): the caller then compiles it on this thread, so a query
    * waiting on it never waits behind a package load or a worker's start.
    * The compile's own failure comes back in-band; the Promise rejects only
    * for a failure of the job (a timeout, a worker exit, a malformed result).
    */
   compileServedCopy(
      request: CompileServedCopyJob,
   ): Promise<CompileServedCopyResult> | undefined {
      if (this.shuttingDown || this.queue.length > 0 || this.saturated) {
         return undefined;
      }
      const idle = this.workers.find(
         (w) => w.isReady && !w.exited && !w.retiring && w.inFlight.size === 0,
      );
      if (!idle) {
         // None is left after a stop, whichever way the last one went: start
         // one for the passes after this one, or each would hold this thread
         // until the next package load.
         if (this.stoppedForMemory && this.workers.length === 0) {
            // Only a later pass needs it: a start that throws (no thread or
            // memory left) must not fail this one, which compiles inline.
            try {
               this.workers.push(this.spawnWorker());
            } catch (error) {
               logger.warn(
                  "PackageLoadPool: could not start a worker for served copies; they compile on the main thread",
                  { code: errorCodeOf(error) },
               );
            }
         }
         return undefined;
      }
      return new Promise<CompileServedCopyResult>((resolve, reject) => {
         void this.dispatchToWorker(idle, {
            kind: "served-copy",
            compileReason: currentCompileReason(),
            request,
            resolve,
            reject,
         });
      });
   }

   /**
    * Makes saves on the next free worker: compiled, encoded and written there,
    * from the files on disk, the schemas in the job and those `read` answers. The
    * worker does nothing else meanwhile. Rejects when the whole
    * job failed; one file that gives no save says so in the answer, which
    * `savesAnswerOf` (compile/saves/whole_saves.ts) reads. Inside a package load
    * the job has that load's signal and deadline.
    */
   makeSaves(request: MakeSavesJob): Promise<unknown> {
      const make = () => this.queueSaves(request);
      return packageLoadTimes()?.time("worker", make) ?? make();
   }

   /**
    * Reads the skill sets and workflows that a package declares, on a worker: the
    * walk is synchronous, and takes seconds for a package at the limits.
    */
   walkWorkflows(
      { packageName, signal }: Pick<MakeSavesJob, "packageName" | "signal">,
      workflows: WorkflowsJob,
   ): Promise<WalkedWorkflows> {
      return this.queueSaves({
         packagePath: workflows.packagePath,
         packageName,
         job: { workflows },
         read: async () => {
            throw new Error("A walk of workflows reads no inputs.");
         },
         signal,
      }) as Promise<WalkedWorkflows>;
   }

   private queueSaves(request: MakeSavesJob): Promise<unknown> {
      if (this.shuttingDown) {
         return Promise.reject(new Error("PackageLoadPool is shutting down"));
      }
      const signal = request.signal ?? packageLoadSignal();
      if (signal?.aborted) return Promise.reject(signal.reason);
      loadPhaseSetter()?.("waiting for a package-load worker");
      let onAbort = () => {};
      return new Promise((resolve, reject) => {
         const queued: CancellableJob = {
            kind: "saves",
            request,
            compileReason: currentCompileReason(),
            enqueuedAt: Date.now(),
            resolve,
            reject,
            signal,
            onDispatched: loadDispatchHandle(),
         };
         onAbort = () => this.cancelJob(queued, signal!.reason);
         signal?.addEventListener("abort", onAbort, { once: true });
         this.queue.push(queued);
         this.tryDispatch();
      }).finally(() => signal?.removeEventListener("abort", onAbort));
   }

   /**
    * Stop every worker that is ready and has no job, to give back the heap it
    * keeps, and answer how many: what the memory governor does while it
    * refuses loads. A worker starting, running a job or promised one stays: a
    * job takes its worker in one step (`inFlight`), as this does
    * (`retiring`), so a job that comes at the same moment has one already or
    * waits for the slot and gets a new worker. The next load starts a worker
    * again. Resolves once they have exited, or after `waitMs`, and
    * {@link STOPPED_WORKER_SETTLE_MS} more, so that who reads RSS next sees it.
    */
   async stopIdleWorkers(waitMs = 2_000): Promise<number> {
      if (this.shuttingDown || this.queue.length > 0) return 0;
      const idle = this.workers.filter(
         (w) => w.isReady && !w.exited && !w.retiring && w.inFlight.size === 0,
      );
      if (idle.length === 0) return 0;
      const exits = idle.map((pw) => this.stopIdle(pw));
      this.stoppedForMemory = true;
      logger.info(
         `PackageLoadPool: stopped ${idle.length} idle package-load worker(s) to give back memory; the next load starts one again`,
         { stoppedWorkers: idle.length },
      );
      let timer: ReturnType<typeof setTimeout> | undefined;
      await Promise.race([
         Promise.all(exits),
         new Promise<void>((resolve) => {
            timer = setTimeout(resolve, waitMs);
         }),
      ]);
      clearTimeout(timer);
      await new Promise((resolve) =>
         setTimeout(resolve, STOPPED_WORKER_SETTLE_MS),
      );
      return idle.length;
   }

   /**
    * From now on one job runs at a time, for the server is ready and the other
    * cores are for queries. Jobs that run go on to their end, and the next one
    * waits for all of them. Every worker but one stops once it has no job.
    */
   oneJobAtATime(): void {
      this.maxWorkers = 1;
      this.stopSurplusWorkers();
   }

   /** Whether as many jobs run as may. */
   private get saturated(): boolean {
      const busy = this.workers.filter((w) => !w.exited && w.inFlight.size > 0);
      return busy.length >= this.maxWorkers;
   }

   private stopSurplusWorkers(): void {
      if (this.shuttingDown) return;
      const staying = this.workers.filter((w) => !w.exited && !w.retiring);
      const surplus = staying.length - this.maxWorkers;
      if (surplus <= 0) return;
      staying
         .filter((w) => w.isReady && w.inFlight.size === 0)
         .slice(0, surplus)
         .forEach((w) => void this.stopIdle(w));
   }

   /** Stops a worker that has no job. Resolves once it has exited. */
   private stopIdle(pw: PoolWorker): Promise<void> {
      pw.retiring = true;
      pw.stopped = true;
      const exited = new Promise<void>((resolve) =>
         pw.worker.once("exit", () => resolve()),
      );
      void pw.worker.terminate();
      return exited;
   }

   /**
    * Drain every in-flight job and terminate the workers. Safe to
    * call multiple times. Awaits each worker's `exit` event.
    */
   async shutdown(): Promise<void> {
      if (this.shuttingDown) return;
      this.shuttingDown = true;
      // Fail any queued jobs that never got dispatched.
      const queued = this.queue.splice(0, this.queue.length);
      for (const qj of queued) {
         qj.reject(new Error("PackageLoadPool: shutdown before dispatch"));
      }
      const exits = this.workers.map(
         (pw) =>
            new Promise<void>((resolve) => {
               if (pw.exited) {
                  resolve();
                  return;
               }
               pw.worker.once("exit", () => resolve());
               // One being stopped is on its way out and reads nothing more.
               if (!pw.stopped) {
                  const msg: { type: "shutdown" } = { type: "shutdown" };
                  pw.worker.postMessage(msg);
               }
               // Hard ceiling — if a worker won't exit, terminate it.
               setTimeout(() => {
                  if (!pw.exited) {
                     void pw.worker.terminate().finally(() => resolve());
                  }
               }, 10_000);
            }),
      );
      await Promise.all(exits);
   }

   /**
    * A job's signal aborted: a job still queued leaves the queue, and one
    * running has its worker terminated as a timed-out job's is, so no
    * compile keeps burning CPU for work nobody waits on. Either way the
    * job rejects with `reason`.
    */
   private cancelJob(queued: CancellableJob, reason: unknown): void {
      const error =
         reason instanceof Error ? reason : new Error(String(reason));
      const index = this.queue.indexOf(queued);
      if (index >= 0) {
         this.queue.splice(index, 1);
         queued.reject(error);
         return;
      }
      const jobId = queued.jobId;
      const ctx = jobId === undefined ? undefined : this.jobs.get(jobId);
      if (!ctx || jobId === undefined) {
         // Between leaving the queue and its job's start (a worker still
         // starting up): it rejects here, and its dispatch finds it settled.
         queued.reject(error);
         return;
      }
      this.terminateJob(ctx.pw, jobId, queued.request.packagePath, error);
   }

   // ────────────────────────────────────────────────────────────────
   // Internals: dispatch / queue
   // ────────────────────────────────────────────────────────────────

   /** Drain the queue while there is both a queued job and an available worker. */
   private tryDispatch(): void {
      if (this.shuttingDown) return;
      this.stopSurplusWorkers();
      while (this.queue.length > 0) {
         const worker = this.findIdleOrSpawnable();
         if (!worker) return; // saturated; wait for a job to finish
         const [qj] = this.queue.splice(nextQueuedJobIndex(this.queue), 1);
         if (!qj) return;
         void this.dispatchToWorker(worker, qj);
      }
   }

   /** An idle worker, a newly spawned one below `maxWorkers`, or null when saturated. */
   private findIdleOrSpawnable(): PoolWorker | null {
      const alive = this.workers.filter((w) => !w.exited);
      if (this.saturated) return null;
      const idle = alive.find((w) => !w.retiring && w.inFlight.size === 0);
      if (idle) return idle;
      if (alive.length < this.maxWorkers) {
         const pw = this.spawnWorker();
         this.workers.push(pw);
         return pw;
      }
      return null;
   }

   private async dispatchToWorker(
      pw: PoolWorker,
      qj: QueuedJob,
   ): Promise<void> {
      // Reserve the worker before waiting for it to become ready. A spawned
      // worker takes a moment to start, and until the job is in `inFlight`
      // the dispatcher sees it as idle, so every job of a burst would land on
      // the first worker spawned and run there concurrently.
      this.nextJobId += 1;
      const jobId = `job-${this.nextJobId}`;
      pw.inFlight.add(jobId);
      if (qj.kind !== "served-copy") qj.jobId = jobId;
      try {
         await pw.ready;
      } catch (err) {
         // Spawn failed: reject this job and let the next one find or spawn
         // another worker.
         pw.inFlight.delete(jobId);
         qj.reject(err as Error);
         this.tryDispatch();
         return;
      }
      if (qj.kind !== "served-copy" && qj.signal?.aborted) {
         // Cancelled while its worker started: it was rejected then.
         pw.inFlight.delete(jobId);
         this.tryDispatch();
         return;
      }
      const deadlineAt =
         qj.kind !== "served-copy" ? qj.onDispatched?.() : undefined;
      if (qj.kind !== "served-copy" && qj.signal?.aborted) {
         // Its load's deadline passed while it waited for this worker: it
         // was rejected as it expired, and the worker takes the next job.
         pw.inFlight.delete(jobId);
         this.tryDispatch();
         return;
      }

      // A load's job runs for twice the compile budget, or until its load's
      // deadline when that comes first: the earlier cutoff, and the setting
      // it belongs to, are chosen here, then waited for in steps a timer
      // takes (scheduleAt), however long either budget is.
      const cutoff = jobCutoffOf(
         performance.now(),
         this.jobLimitMs,
         deadlineAt,
      );
      let timeout!: ReturnType<typeof setTimeout>;
      scheduleAt(
         cutoff.at,
         () => this.handleJobTimeout(pw, jobId, qj, cutoff.setting),
         (handle) => (timeout = handle),
      );
      const clearJobTimer = () => clearTimeout(timeout);
      // Stopped with its worker: the statements its reads sent are
      // cancelled on the database, whichever bound stopped it.
      const cancel = new AbortController();
      const signal =
         qj.kind !== "served-copy" && qj.signal
            ? AbortSignal.any([qj.signal, cancel.signal])
            : cancel.signal;

      if (qj.kind === "served-copy") {
         this.jobs.set(jobId, {
            jobId,
            pw,
            cutoffAt: cutoff.at,
            signal,
            cancel,
            connections: qj.request.malloyConfig.connections,
            ...(qj.request.contract
               ? { asConfigured: asConfiguredOf(qj.request.malloyConfig) }
               : {}),
            urlReader: defaultUrlReader,
            resolve: (result) => {
               clearJobTimer();
               qj.resolve(checkCompileServedCopyResult(result));
            },
            reject: (err) => {
               clearJobTimer();
               qj.reject(err);
            },
            kind: "served-copy",
            compileReason: qj.compileReason,
            clearTimer: clearJobTimer,
         });
         const message: CompileServedCopyRequest = {
            type: "compile-served-copy",
            requestId: jobId,
            packagePath: qj.request.packagePath,
            environmentName: qj.request.environmentName,
            modelPath: qj.request.modelPath,
            defaultConnectionName: qj.request.defaultConnectionName,
            files: [...qj.request.files],
            ...(qj.request.contract ? { contract: qj.request.contract } : {}),
            ...(qj.request.extractBound
               ? { extractBound: qj.request.extractBound }
               : {}),
            ...(qj.request.virtualMap
               ? {
                    virtualMap: [...qj.request.virtualMap].map(
                       ([connection, handles]) =>
                          [connection, [...handles]] as [
                             string,
                             [string, string][],
                          ],
                    ),
                 }
               : {}),
         };
         pw.worker.postMessage(message);
         return;
      }
      if (qj.kind === "saves") {
         this.jobs.set(jobId, {
            jobId,
            pw,
            cutoffAt: cutoff.at,
            signal,
            cancel,
            connections: NO_CONNECTIONS,
            urlReader: defaultUrlReader,
            resolve: (result) => {
               clearJobTimer();
               qj.resolve(checkMakeSavesResult(result).answer);
            },
            reject: (err) => {
               clearJobTimer();
               qj.reject(err);
            },
            kind: "saves",
            compileReason: qj.compileReason,
            readInputs: (missing) => qj.request.read(missing),
            clearTimer: clearJobTimer,
         });
         const message: MakeSavesRequest = {
            type: "make-saves",
            requestId: jobId,
            packagePath: qj.request.packagePath,
            job: qj.request.job,
         };
         pw.worker.postMessage(message);
         return;
      }
      this.jobs.set(jobId, {
         jobId,
         pw,
         cutoffAt: cutoff.at,
         signal,
         cancel,
         connections: qj.connections,
         ...(qj.request.inputs?.contract
            ? {
                 asConfigured: asConfiguredOf(
                    qj.request.malloyConfig,
                    qj.extractConnections,
                 ),
              }
            : {}),
         urlReader: qj.request.urlReader ?? defaultUrlReader,
         ...(qj.request.upstreamSchemas
            ? { upstreamSchemas: qj.request.upstreamSchemas }
            : {}),
         ...(qj.request.targetContainers
            ? { targetContainers: qj.request.targetContainers }
            : {}),
         resolve: (result) => {
            clearJobTimer();
            const checked = checkLoadPackageResult(result);
            this.forgetElsewhere(pw, checked.refreshedSchemaKeys);
            qj.resolve(adaptResult(checked));
         },
         reject: (err) => {
            clearJobTimer();
            qj.reject(err);
         },
         kind: "load",
         compileReason: qj.compileReason,
         packageName: qj.request.packageName,
         clearTimer: clearJobTimer,
         ...(deadlineAt !== undefined ? { deadlineAt } : {}),
         ...(qj.refreshRequestedAt !== undefined
            ? { refreshRequestedAt: qj.refreshRequestedAt }
            : {}),
      });

      const message: LoadPackageRequest = {
         type: "load-package",
         requestId: jobId,
         packagePath: qj.request.packagePath,
         packageName: qj.request.packageName,
         environmentName: qj.request.environmentName,
         defaultConnectionName: qj.request.defaultConnectionName,
         buildManifest: qj.request.buildManifest,
         replacement: qj.request.replacement,
         overlay: qj.request.overlay,
         ...(qj.request.rewrites ? { rewrites: qj.request.rewrites } : {}),
         ...(qj.request.extractReaderStored
            ? { extractReaderStored: qj.request.extractReaderStored }
            : {}),
         ...(qj.request.extractBound
            ? { extractBound: qj.request.extractBound }
            : {}),
         collectProblems: qj.request.collectProblems,
         computeBuildPlan: qj.request.computeBuildPlan,
         ...(qj.request.refuseInvalidAnnotations
            ? { refuseInvalidAnnotations: true }
            : {}),
         ...(qj.request.withIndexFreshness ? { withIndexFreshness: true } : {}),
         ...(qj.request.publishedVersion ? { publishedVersion: true } : {}),
         ...(qj.request.version ? { version: qj.request.version } : {}),
         // Decided here, for every load that plans, so no caller can miss it.
         ...(qj.request.computeBuildPlan &&
         plansProxiesAsHost({
            publishedVersion: qj.request.publishedVersion === true,
         })
            ? { planProxiesAsHost: true }
            : {}),
         withEntities: qj.request.withEntities,
         ...(qj.request.readWorkflows
            ? { readWorkflows: qj.request.readWorkflows }
            : {}),
         mainThreadWorkBudgetMs: this.mainThreadWorkBudgetMs,
         ...(qj.request.inputs ? { inputs: qj.request.inputs } : {}),
         ...(qj.request.refreshSchemas
            ? // Not what forces the refetch: SchemaRefetches drops the entry
              // first. It decides only where there is no cache to drop from.
              { refreshTimestamp: nextRefreshTimestamp() }
            : {}),
      };
      pw.worker.postMessage(message);
   }

   /**
    * Tell every worker but `refreshed`, the one that ran a refreshing load,
    * to drop its entries for the schemas that load refetched, so none of them
    * compiles the package (or another reading the same table) against the
    * columns from before. A load under way in another worker may still use
    * what it already read.
    */
   private forgetElsewhere(
      refreshed: PoolWorker,
      keys: string[] | undefined,
   ): void {
      if (!keys || keys.length === 0) return;
      const message: ForgetSchemasMessage = { type: "forget-schemas", keys };
      for (const pw of this.workers) {
         if (pw !== refreshed) this.postToWorker(pw, message);
      }
   }

   /** A job past its limit: terminate its worker and reject the caller. */
   private handleJobTimeout(
      pw: PoolWorker,
      jobId: string,
      qj: QueuedJob,
      setting: PackageLoadTimeoutSetting,
   ): void {
      const packagePath = qj.request.packagePath;
      logger.error(
         `PackageLoadPool: job ${jobId} (${packagePath}) reached its limit (${setting}); terminating worker #${pw.id}`,
      );
      this.terminateJob(pw, jobId, packagePath, this.timeoutError(qj, setting));
   }

   /**
    * Why a job past its limit failed. A load's is a 504 naming the setting
    * that ran out: its load's deadline when that came first (the load's
    * signal says so too), else twice the compile budget. So is a job's that
    * makes saves, of which those already written stay. A served copy's
    * pass is compiled again inline, so its failure stays a plain error.
    */
   private timeoutError(
      qj: QueuedJob,
      setting: PackageLoadTimeoutSetting,
   ): Error {
      if (qj.kind === "served-copy") {
         return new Error(
            `Package-load worker timed out after ${this.jobLimitMs}ms (package=${qj.request.packagePath})`,
         );
      }
      if (qj.signal?.aborted && qj.signal.reason instanceof Error) {
         return qj.signal.reason;
      }
      return new PackageLoadTimeoutError(
         qj.request.packageName,
         "compiling",
         setting,
         setting === "packageLoad.timeoutMs"
            ? settings.get("packageLoad.timeoutMs")
            : this.jobLimitMs,
         qj.kind === "saves"
            ? "the compiled models saved before that stay"
            : undefined,
      );
   }

   /**
    * Fail a running job with `error` and terminate its worker. Never fall
    * back to compiling on this thread: the worker would keep burning CPU on
    * the same compile.
    */
   private terminateJob(
      pw: PoolWorker,
      jobId: string,
      packagePath: string,
      error: Error,
   ): void {
      logger.warn(
         `PackageLoadPool: terminating worker #${pw.id}, its job ${jobId} (${packagePath}) was stopped`,
         // The error's class, never its text (never_log_rule.spec.ts).
         { reason: error.name, code: errorCodeOf(error) },
      );
      // Before the caller hears of it: a load it retries must not be sent to
      // this worker, which is about to exit and would fail it.
      pw.retiring = true;
      this.failJob(jobId, error, true);
      void pw.worker.terminate();
      // The exit handler fails any residual jobs and redispatches.
   }

   /**
    * A new worker, always made outside any `withoutMetrics` scope
    * ({@link withMetrics}): a spawn reached from a simulated build's reload
    * would otherwise leave the worker, on Node, delivering every later
    * message, and so serving every later job and RPC, unmetered, and its
    * exit's respawn would spread that to the next. Likewise made outside any
    * package sandbox use ({@link outsidePackageSandboxUse}), or every later
    * RPC would inherit the trigger of the lookup that spawned it.
    */
   private spawnWorker(): PoolWorker {
      // Outside any load and its signal too: the worker's messages arrive in
      // the context it was made in, and it outlives the load that made it.
      return outsideAnyLoad(() =>
         outsidePackageSandboxUse(() =>
            withMetrics(() => this.spawnWorkerMetered()),
         ),
      );
   }

   /** {@link spawnWorker}'s work. */
   private spawnWorkerMetered(): PoolWorker {
      this.nextWorkerId += 1;
      const id = this.nextWorkerId;
      logger.info(
         `PackageLoadPool: spawning worker #${id} (script=${this.workerScript.toString()})`,
      );
      const worker = new Worker(this.workerScript, {
         name: `malloy-package-load-worker-${id}`,
         // The worker reads its settings (the logger's, today) from these
         // rather than from its copy of the environment, which no flag reaches.
         workerData: {
            schemaCacheBytes: this.schemaCacheBytes,
            settings: Settings.current().toWorkerData(),
         },
      });

      let readyResolve!: () => void;
      let readyReject!: (err: Error) => void;
      let readySettled = false;
      const ready = new Promise<void>((resolve, reject) => {
         readyResolve = () => {
            if (readySettled) return;
            readySettled = true;
            resolve();
         };
         readyReject = (err: Error) => {
            if (readySettled) return;
            readySettled = true;
            reject(err);
         };
      });
      // Callers handle rejection, but Node still tracks the original promise.
      ready.catch(() => {});

      const spawnTimer = setTimeout(() => {
         // Retired before the rejection reaches a waiting load, so the loads
         // queued behind it go to a new worker rather than to this one.
         pw.retiring = true;
         readyReject(
            new Error(
               `Package-load worker #${id} failed to become ready within ${WORKER_SPAWN_TIMEOUT_MS}ms`,
            ),
         );
         void worker.terminate();
      }, WORKER_SPAWN_TIMEOUT_MS);

      const pw: PoolWorker = {
         id,
         worker,
         ready,
         inFlight: new Set(),
         exited: false,
         isReady: false,
         retiring: false,
      };
      void ready.then(
         () => {
            pw.isReady = true;
            this.stopSurplusWorkers();
         },
         () => {},
      );

      worker.on("message", (msg: WorkerToMainMessage) => {
         this.handleWorkerMessage(pw, msg, readyResolve, spawnTimer);
      });

      worker.on("error", (err) => {
         logger.error(`PackageLoadPool: worker #${id} errored`, {
            code: errorCodeOf(err),
         });
         clearTimeout(spawnTimer);
         // An uncaught error ends the worker; until its exit event it would
         // look idle and take every queued load. See spawnTimer above.
         pw.retiring = true;
         readyReject(err);
      });

      worker.on("exit", (code) => {
         pw.exited = true;
         clearTimeout(spawnTimer);
         readyReject(
            new Error(
               `Package-load worker #${id} exited before becoming ready (code=${code})`,
            ),
         );
         if (!pw.stopped) {
            logger.warn(
               `PackageLoadPool: worker #${id} exited (code=${code}, inFlight=${pw.inFlight.size})`,
            );
         }
         for (const jobId of Array.from(pw.inFlight)) {
            this.failJob(
               jobId,
               new PackageLoadWorkerExitedError(
                  `Package-load worker #${id} exited unexpectedly (code=${code})`,
               ),
            );
         }
         pw.inFlight.clear();
         const idx = this.workers.indexOf(pw);
         if (idx >= 0) this.workers.splice(idx, 1);
         this.tryDispatch();
      });

      return pw;
   }

   // ────────────────────────────────────────────────────────────────
   // Internals: message dispatch
   // ────────────────────────────────────────────────────────────────

   private handleWorkerMessage(
      pw: PoolWorker,
      msg: WorkerToMainMessage,
      markReady: () => void,
      spawnTimer: ReturnType<typeof setTimeout>,
   ): void {
      switch (msg.type) {
         case "ready":
            clearTimeout(spawnTimer);
            markReady();
            return;
         case "load-package-result":
         case "compile-served-copy-result":
         case "make-saves-result":
            this.completeJob(pw, msg);
            return;
         case "load-package-error":
            this.errorJob(pw, msg);
            return;
         // A compile's lookups and schema reads are a package's upkeep, not
         // its queries; an unnamed lookup says so (package_sandbox_use.ts).
         // The trigger is set either way, so none is inherited.
         case "connection-metadata":
            this.answerWorker(
               pw,
               msg,
               this.inJobScope(msg.jobId, () =>
                  withPackageSandboxUse(
                     {
                        upkeep: true,
                        trigger: msg.defaulted ? "unnamed_default" : undefined,
                     },
                     () =>
                        inMetadataLane("load", () =>
                           this.handleConnectionMetadata(pw, msg),
                        ),
                  ),
               ),
            );
            return;
         case "schema-for-tables":
            this.answerWorker(
               pw,
               msg,
               this.inJobScope(msg.jobId, () =>
                  withPackageSandboxUse({ upkeep: true }, () =>
                     inMetadataLane("load", () =>
                        this.handleSchemaForTables(pw, msg),
                     ),
                  ),
               ),
            );
            return;
         case "schema-for-sql":
            this.answerWorker(
               pw,
               msg,
               this.inJobScope(msg.jobId, () =>
                  withPackageSandboxUse({ upkeep: true }, () =>
                     inMetadataLane("load", () =>
                        this.handleSchemaForSql(pw, msg),
                     ),
                  ),
               ),
            );
            return;
         case "upstream-schemas":
            this.answerWorker(
               pw,
               msg,
               this.inJobScope(msg.jobId, () =>
                  withPackageSandboxUse({ upkeep: true }, () =>
                     inMetadataLane("upstream", () =>
                        this.handleUpstreamSchemas(pw, msg),
                     ),
                  ),
               ),
            );
            return;
         case "target-containers":
            this.answerWorker(
               pw,
               msg,
               this.inJobScope(msg.jobId, () =>
                  withPackageSandboxUse({ upkeep: true }, () =>
                     inMetadataLane("container", () =>
                        this.handleTargetContainers(pw, msg),
                     ),
                  ),
               ),
            );
            return;
         case "read-url":
            this.answerWorker(pw, msg, this.handleReadUrl(pw, msg));
            return;
         case "read-inputs":
            this.answerWorker(
               pw,
               msg,
               this.inJobScope(msg.jobId, () =>
                  withPackageSandboxUse({ upkeep: true }, () =>
                     inMetadataLane("load", () =>
                        this.handleReadInputs(pw, msg),
                     ),
                  ),
               ),
            );
            return;
         case "log":
            handleWorkerLog(msg);
            return;
         case "plan-findings": {
            const ctx = this.jobs.get(msg.jobId);
            if (ctx?.kind === "load") {
               (ctx.planFindings ??= []).push(...msg.diagnostics);
            }
            return;
         }
         case "model-compiled": {
            // A job given up (timed out, cancelled) is gone; its CPU is spent all the same.
            recordModelCompile(
               this.jobs.get(msg.jobId)?.compileReason ?? UNNAMED_COMPILE,
            );
            return;
         }
         case "unhandled-rejection":
            recordUnhandledRejection(
               { message: msg.message, stack: msg.stack },
               { workerId: pw.id },
            );
            return;
         default: {
            const exhaustive: never = msg;
            void exhaustive;
            return;
         }
      }
   }

   /**
    * `fn` under the job's signal, which is the load's: a statement it sends
    * is cancelled with the load. Set even when the job has none, so a
    * signal of the context the worker was made in never applies.
    */
   /**
    * `fn` in its job's scope: its cancel signal, and its cutoff (the
    * compile budget or the load's deadline, the earlier) as the time its
    * catalog reads wait for a session, never sessions.waitMs.
    */
   private inJobScope<T>(jobId: string, fn: () => Promise<T>): Promise<T> {
      const job = this.jobs.get(jobId);
      return withSessionScope(
         {
            signal: job?.signal,
            // Past the cutoff by a grace, so the job's own timeout answers
            // first rather than a race with the broker's wait.
            ...(job?.cutoffAt !== undefined
               ? { waitUntil: job.cutoffAt + WAIT_DEADLINE_GRACE_MS }
               : {}),
         },
         fn,
      );
   }

   private completeJob(pw: PoolWorker, msg: JobResult): void {
      const ctx = this.jobs.get(msg.requestId);
      if (!ctx) return;
      this.jobs.delete(msg.requestId);
      pw.inFlight.delete(msg.requestId);
      if (ctx.refusal) {
         // The compile drained; its result is incomplete, so the load is the 503.
         handOnPlanFindings(ctx);
         ctx.reject(ctx.refusal);
         this.tryDispatch();
         return;
      }
      // The message is structured-clone data typed only by the union; the
      // job's resolve checks its protocol version and envelope before
      // anything casts into it.
      try {
         ctx.resolve(msg);
      } catch (error) {
         logger.error(
            `PackageLoadPool: worker #${pw.id} sent a result this server cannot read`,
            {
               requestId: msg.requestId,
               code: errorCodeOf(error),
            },
         );
         ctx.reject(error as Error);
         this.tryDispatch();
         return;
      }
      this.tryDispatch();
   }

   private errorJob(pw: PoolWorker, msg: LoadPackageError): void {
      const ctx = this.jobs.get(msg.requestId);
      if (!ctx) return;
      this.jobs.delete(msg.requestId);
      pw.inFlight.delete(msg.requestId);
      handOnPlanFindings(ctx);
      // A compile the busy answers broke is still the 503.
      ctx.reject(ctx.refusal ?? deserializeError(msg.error));
      this.tryDispatch();
   }

   /**
    * Send a worker the answer to one of its requests. The worker may have been
    * terminated meanwhile, and posting to it throws (`InvalidStateError` under
    * Bun 1.3); unawaited, that would be an unhandled rejection that ends the
    * process. So an exited worker is skipped and a throw is logged.
    */
   private postToWorker(pw: PoolWorker, message: MainToWorkerMessage): void {
      if (pw.exited) return;
      try {
         pw.worker.postMessage(message);
      } catch (error) {
         logger.warn(
            `PackageLoadPool: dropped an answer to worker #${pw.id}, which has stopped`,
            { code: errorCodeOf(error) },
         );
      }
   }

   /**
    * Run a request handler that nothing awaits, logging a failure instead of
    * leaving it to end the process as an unhandled rejection.
    */
   private answerWorker(
      pw: PoolWorker,
      msg: { type: string; requestId: string },
      handling: Promise<void>,
   ): void {
      handling.catch((error: unknown) => {
         logger.error(
            `PackageLoadPool: answering worker #${pw.id}'s ${msg.type} request failed`,
            {
               requestId: msg.requestId,
               code: errorCodeOf(error),
            },
         );
      });
   }

   /**
    * Fail a job out-of-band (timeout, cancel, worker exit). A job stopped
    * (`stopped`: its limit, its load's deadline, a cancel) answers why it was
    * stopped, not a refusal one of its reads recorded earlier: the load did
    * not end because the database was busy. A worker that exited keeps the
    * refusal, as a job that completes does.
    */
   private failJob(jobId: string, error: Error, stopped = false): void {
      const ctx = this.jobs.get(jobId);
      if (!ctx) return;
      this.jobs.delete(jobId);
      ctx.pw.inFlight.delete(jobId);
      // Its reads still running are cancelled with it (a timeout, a worker
      // that exited): nothing waits on them now.
      ctx.cancel.abort(error);
      handOnPlanFindings(ctx);
      ctx.reject(stopped ? error : (ctx.refusal ?? error));
   }

   /**
    * When one of `failures`, a lookup's or schema read's errors for a load,
    * is a refusal (the typed error this thread caught, or the text a read
    * reports: a busy database's words, or a DuckDB refusal's own): mark the
    * job so every later request for it is answered at once, and so it settles
    * with that 503 once the worker is done with it, unless one of the reads
    * killed the instance ({@link JobContext.killedInstance}), which takes
    * back every refusal and takes none, or one reports the instance lost
    * until a restart, which replaces any other refusal
    * ({@link databaseFailureClass} is the order). Without this the compile
    * waits on each of the package's tables in turn (each up to a session
    * wait, then a compile error), holding the worker for many minutes, and the
    * load ends as a compile error that reads as a broken package. A served
    * copy's pass is never marked, since a rejected pass is compiled again on
    * this thread against the same database: it records a busy connection
    * instead ({@link JobContext.busyConnections}). Returns whether the job is
    * (now) marked.
    */
   private noteRefusal(
      ctx: JobContext,
      connectionName: string,
      failures: readonly unknown[],
   ): boolean {
      // A read that lands after its job settled marks nothing.
      if (this.jobs.get(ctx.jobId) !== ctx) return false;
      const messages = failures.map((failure) =>
         failure === undefined || typeof failure === "string"
            ? failure
            : errMessage(failure),
      );
      const classes = failures.map(databaseFailureClass);
      if (ctx.kind === "load" && classes.includes("fatal")) {
         ctx.killedInstance = true;
         ctx.refusal = undefined;
      }
      if (ctx.killedInstance) return false;
      const lost =
         classes.includes("unrecoverable") &&
         databaseFailureClass(ctx.refusal) !== "unrecoverable";
      if (ctx.refusal && !lost) return true;
      if (ctx.kind === "load") {
         const refusals = [
            ...failures.filter(isLoadRefusal),
            ...messages.map(duckDBRefusalOfMessage),
         ].filter((found): found is LoadRefusal => found !== undefined);
         const refusal =
            refusals.find((r) => databaseFailureClass(r) === "unrecoverable") ??
            refusals[0];
         if (refusal) {
            ctx.refusal = refusal;
            logger.warn(
               "PackageLoadPool: stopping a load early, its connection refused a read",
               {
                  jobId: ctx.jobId,
                  workerId: ctx.pw.id,
                  connection: connectionName,
                  refusal: refusal.kind,
               },
            );
            return true;
         }
         if (ctx.refusal) return true;
      }
      // Busy, or any other transient failure (a session lost, a connect
      // refused or timed out): the load stops with a 503 its caller retries,
      // rather than compiling every model against a missing schema.
      const detail =
         messages.find((m) => databaseBusyMarker(m) !== undefined) ??
         messages.find((m) => isTransientDatabaseMessage(m));
      if (detail === undefined) return false;
      if (ctx.kind !== "load") {
         if (!ctx.busyConnections?.has(connectionName)) {
            (ctx.busyConnections ??= new Map()).set(connectionName, detail);
         }
         return false;
      }
      ctx.refusal = new DatabaseBusyError(connectionName, detail);
      logger.warn(
         "PackageLoadPool: stopping a load early, its database is busy",
         {
            jobId: ctx.jobId,
            workerId: ctx.pw.id,
            connection: connectionName,
            marker: databaseBusyMarker(detail) ?? "transient",
         },
      );
      return true;
   }

   /** The answer to any request for a job already marked by {@link noteRefusal}. */
   private refusalReply(ctx: JobContext, requestId: string): RpcErrorResponse {
      return {
         type: "rpc-error",
         requestId,
         ok: false,
         error: serializeError(ctx.refusal),
      };
   }

   /**
    * `read` of `tables` on `connectionName`, with each table the database
    * refused at once ({@link databaseRefusedRead}) read again under
    * {@link REFUSED_READ_RETRY} (three retries, after a growing random wait),
    * each retry logged. Only a load retries: a served copy's pass reads
    * once. Stops early when the job ends or another read already found its
    * database busy. At most 4 reads per table, and none once one table has
    * had its 4: a refusal left after them calls the load busy, so reading
    * the others is wasted. A table `read` answered without reading it
    * (`unread`, a pass stopped at a refusal before it) has spent none. No
    * caller retries a busy load on top of these (a rebind does not; see
    * rebindVersionFromStore).
    *
    * `read` takes the time a retry asks from (`performance.now()`, the clock
    * a refreshing load's `refreshRequestedAt` is read on), so a refreshing
    * load's retry reads the database again instead of answering from the
    * refetch it already made (see SchemaRefetches); undefined on the first
    * read.
    */
   private async retryingRefusedReads(
      ctx: JobContext,
      connectionName: string,
      tables: Record<string, string>,
      read: (
         tables: Record<string, string>,
         retryRequestedAt?: number,
      ) => Promise<{
         schemas: Record<string, unknown>;
         errors: Record<string, string>;
         unread?: ReadonlySet<string>;
      }>,
   ): Promise<{
      schemas: Record<string, unknown>;
      errors: Record<string, string>;
   }> {
      const reads = new Map<string, number>();
      const counted = (
         asked: Record<string, string>,
         answer: Awaited<ReturnType<typeof read>>,
      ) => {
         for (const key of Object.keys(asked)) {
            if (!answer.unread?.has(key)) {
               reads.set(key, (reads.get(key) ?? 0) + 1);
            }
         }
         return answer;
      };
      const first = counted(tables, await read(tables));
      const result = { schemas: first.schemas, errors: first.errors };
      // A served copy's pass reads once, as the inline pass it stands in for
      // does, so its answer never depends on whether a worker was idle.
      if (ctx.kind !== "load") return result;
      const running = () =>
         this.jobs.get(ctx.jobId) === ctx && ctx.refusal === undefined;
      const policy = this.refusedReadRetry;
      for (;;) {
         const refused = Object.keys(result.errors).filter((key) =>
            databaseRefusedRead(result.errors[key]),
         );
         if (refused.length === 0 || !running()) break;
         // Which retry this is: of the table read most, the one each pass
         // stopped at.
         const n = Math.max(...refused.map((key) => reads.get(key) ?? 0));
         if (n >= policy.maxAttempts) break;
         const delay = backoffDelayMs(policy, n);
         logger.warn(
            "PackageLoadPool: database refused a schema read; retrying",
            {
               jobId: ctx.jobId,
               connection: connectionName,
               attempt: n,
               maxAttempts: policy.maxAttempts,
               retryInMs: Math.round(delay),
               tables: refused.length,
               error: result.errors[refused[0]],
            },
         );
         await policy.sleep(delay);
         if (!running()) break;
         const asked = Object.fromEntries(
            refused.map((key) => [key, tables[key]]),
         );
         const again = counted(asked, await read(asked, performance.now()));
         for (const key of refused) {
            if (again.schemas[key] !== undefined) {
               result.schemas[key] = again.schemas[key];
               delete result.errors[key];
            } else if (again.errors[key] !== undefined) {
               result.errors[key] = again.errors[key];
            }
         }
      }
      return result;
   }

   /**
    * `read` of `tables` one table at a time, checking between them whether
    * to go on: a connection reads a request's tables in turn anyway
    * (`BaseConnection.fetchSchemaForTables`), so the request's first busy
    * table, not its last, stops it (#2162). Each table's failures go to
    * {@link noteRefusal} as it answers, save a refusal
    * at once, which {@link retryingRefusedReads} reads again first. Once the
    * job has ended, is marked, or (a served copy's pass) has found the
    * connection busy, the tables not yet read are answered with that reason
    * and never read; those already read keep their answers. A refusal at
    * once stops the pass too: the database has no session for the next
    * table either. The tables after it carry that refusal, `unread`, so the
    * retry reads them, from the refused one on.
    */
   private async readTablesInTurn(
      ctx: JobContext,
      connectionName: string,
      tables: Record<string, string>,
      read: (table: Record<string, string>) => Promise<{
         schemas: Record<string, unknown>;
         errors: Record<string, string>;
      }>,
   ): Promise<{
      schemas: Record<string, unknown>;
      errors: Record<string, string>;
      unread: ReadonlySet<string>;
   }> {
      const schemas: Record<string, unknown> = {};
      const errors: Record<string, string> = {};
      const unread = new Set<string>();
      const keys = Object.keys(tables);
      const stopAt = (i: number, reason: string) => {
         for (const rest of keys.slice(i)) {
            errors[rest] = reason;
            unread.add(rest);
         }
      };
      for (const [i, key] of keys.entries()) {
         const stop = this.stoppedReading(ctx, connectionName);
         if (stop !== undefined) {
            stopAt(i, stop);
            break;
         }
         const one = await read({ [key]: tables[key] });
         Object.assign(schemas, one.schemas);
         Object.assign(errors, one.errors);
         const failures = Object.values(one.errors).filter(
            (error) => !databaseRefusedRead(error),
         );
         if (failures.length > 0) {
            this.noteRefusal(ctx, connectionName, failures);
         }
         const refusedAtOnce = Object.values(one.errors).find((error) =>
            databaseRefusedRead(error),
         );
         if (refusedAtOnce !== undefined) {
            stopAt(i + 1, refusedAtOnce);
            break;
         }
      }
      return { schemas, errors, unread };
   }

   /**
    * Why a job's schema read on `connectionName` stops before its next
    * table, or undefined to go on: the job ended, was marked
    * ({@link noteRefusal}), or found the connection busy.
    */
   private stoppedReading(
      ctx: JobContext,
      connectionName: string,
   ): string | undefined {
      if (this.jobs.get(ctx.jobId) !== ctx) {
         return "The load ended before this table was read";
      }
      if (ctx.refusal) return errMessage(ctx.refusal);
      return ctx.busyConnections?.get(connectionName);
   }

   /**
    * The keys a connection carries that the Connection schema does not
    * define, each logged once while the pool lives.
    */
   private readonly unknownConnectionKeys = new UnknownConnectionKeys(
      (message, fields) => logger.warn(message, fields),
   );

   /**
    * `conn`'s `storedIdentity/1`, as a run's plan reads it from the same
    * connection; undefined when it cannot be read, so its stored tables have
    * no text address.
    */
   private storedIdentityOf(
      name: string,
      conn: Connection,
   ): string | undefined {
      try {
         return connectionStoredIdentity(
            name,
            conn,
            this.unknownConnectionKeys,
         );
      } catch {
         return undefined;
      }
   }

   private async handleConnectionMetadata(
      pw: PoolWorker,
      msg: ConnectionMetadataRequest,
   ): Promise<void> {
      const ctx = this.jobs.get(msg.jobId);
      const reply = (
         response: ConnectionMetadataResponse | RpcErrorResponse,
      ): void => {
         this.postToWorker(pw, response as MainToWorkerMessage);
      };
      if (!ctx) {
         reply({
            type: "rpc-error",
            requestId: msg.requestId,
            ok: false,
            error: { name: "Error", message: `Unknown jobId ${msg.jobId}` },
         });
         return;
      }
      if (ctx.refusal) {
         reply(this.refusalReply(ctx, msg.requestId));
         return;
      }
      try {
         // A compile from an input contract opens no connection: its
         // settings hold every fact below, but for the few that are looked
         // up still.
         const conn =
            (await ctx.asConfigured?.(msg.connectionName)) ??
            (await ctx.connections.lookupConnection(msg.connectionName));
         const schemas = managedSchemasOf(conn);
         const remoteType = remoteConnectionTypeOf(conn);
         const extractAddresses = extractAddressesOf(conn);
         const moves = destinationMoveOf(conn);
         const storedIdentity = this.storedIdentityOf(
            msg.connectionName,
            conn as unknown as Connection,
         );
         reply({
            type: "connection-metadata-response",
            requestId: msg.requestId,
            ok: true,
            metadata: {
               name: msg.connectionName,
               dialectName: conn.dialectName,
               connectionType: connectionTypeOf(conn),
               ...(remoteType ? { remoteConnectionType: remoteType } : {}),
               ...(schemas ? { managedSchemas: [...schemas] } : {}),
               ...(extractAddresses
                  ? { extractAddresses: [...extractAddresses] }
                  : {}),
               ...(moves
                  ? {
                       movesTo: {
                          destination: moves.destination,
                          schemas: [...moves.schemas],
                       },
                    }
                  : {}),
               digest:
                  typeof conn.getDigest === "function"
                     ? conn.getDigest()
                     : msg.connectionName,
               ...(storedIdentity !== undefined ? { storedIdentity } : {}),
               generation: connectionGeneration(conn),
            },
         });
      } catch (error) {
         // Only a typed refusal: any other lookup failure stays the compile's own.
         if (isLoadRefusal(error))
            this.noteRefusal(ctx, msg.connectionName, [error]);
         reply({
            type: "rpc-error",
            requestId: msg.requestId,
            ok: false,
            error: serializeError(error),
         });
      }
   }

   /**
    * Read whether a worker's plan's target containers exist through the
    * job's connections; a job handed no reader reads none.
    */
   private async handleTargetContainers(
      pw: PoolWorker,
      msg: TargetContainersRequest,
   ): Promise<void> {
      const ctx = this.jobs.get(msg.jobId);
      const reply = (
         response: TargetContainersResponse | RpcErrorResponse,
      ): void => {
         this.postToWorker(pw, response as MainToWorkerMessage);
      };
      if (!ctx) {
         reply({
            type: "rpc-error",
            requestId: msg.requestId,
            ok: false,
            error: { name: "Error", message: `Unknown jobId ${msg.jobId}` },
         });
         return;
      }
      if (ctx.refusal) {
         reply(this.refusalReply(ctx, msg.requestId));
         return;
      }
      try {
         const readings = ctx.targetContainers
            ? await ctx.targetContainers({
                 containers: msg.containers,
                 connection: async (name) =>
                    (await ctx.connections.lookupConnection(
                       name,
                    )) as unknown as Connection,
              })
            : {};
         reply({
            type: "target-containers-response",
            requestId: msg.requestId,
            ok: true,
            readings,
         });
      } catch (error) {
         reply({
            type: "rpc-error",
            requestId: msg.requestId,
            ok: false,
            error: serializeError(error),
         });
      }
   }

   /**
    * Read the native column types of a worker's plan's upstream tables
    * through the job's connections; a refreshing load reads them again.
    */
   private async handleUpstreamSchemas(
      pw: PoolWorker,
      msg: UpstreamSchemasRequest,
   ): Promise<void> {
      const ctx = this.jobs.get(msg.jobId);
      const reply = (
         response: UpstreamSchemasResponse | RpcErrorResponse,
      ): void => {
         this.postToWorker(pw, response as MainToWorkerMessage);
      };
      if (!ctx) {
         reply({
            type: "rpc-error",
            requestId: msg.requestId,
            ok: false,
            error: { name: "Error", message: `Unknown jobId ${msg.jobId}` },
         });
         return;
      }
      if (ctx.refusal) {
         reply(this.refusalReply(ctx, msg.requestId));
         return;
      }
      try {
         const read: UpstreamSchemaReader =
            ctx.upstreamSchemas ??
            (async ({ tables }) =>
               Object.fromEntries(
                  tables.map((t) => [
                     upstreamTableKey(t),
                     { unread: "unparseable" } as UpstreamSchemaReading,
                  ]),
               ));
         // A table this job already read answers from that reading: the
         // contract's capture and the plan share one read per table, fresh
         // under a refreshing load (docs/inputs.md, §2).
         const known = (ctx.upstreamReadings ??= new Map());
         const unread = msg.tables.filter(
            (t) => !known.has(upstreamTableKey(t)),
         );
         const failures = new Map<
            string,
            { transient: boolean; detail?: string }
         >();
         // Publisher's own catalog reads, on the connection the tables are
         // built and read on (see catalogConnection).
         const connection = async (name: string) =>
            catalogConnection(
               ctx.connections.lookupConnection(
                  name,
               ) as unknown as Promise<Connection>,
            );
         // An extract's address is skipped, and a table named at the storage
         // destination's name moved back, only on a package's extract-bound
         // view, whose readers compile to them.
         const extractBound = async (name: string) =>
            extractBoundView(
               (await ctx.connections.lookupConnection(name)) as object,
            );
         // A plan's ask for a table a capture read unrecorded: the reading
         // becomes the table's last one now, read for nothing.
         if (!msg.current && ctx.unrecordedReadings?.size) {
            const consumed = msg.tables.filter((t) =>
               ctx.unrecordedReadings!.has(upstreamTableKey(t)),
            );
            if (consumed.length > 0) {
               const kept = await read({
                  tables: consumed,
                  connection,
                  extractBound,
                  refresh: ctx.refreshRequestedAt !== undefined,
                  remember: Object.fromEntries(
                     consumed.map((t) => [
                        upstreamTableKey(t),
                        known.get(upstreamTableKey(t))!,
                     ]),
                  ),
                  rememberDigests: Object.fromEntries(
                     consumed.flatMap((t) => {
                        const digest = ctx.unrecordedDigests?.get(
                           upstreamTableKey(t),
                        );
                        return digest === undefined
                           ? []
                           : [[upstreamTableKey(t), digest]];
                     }),
                  ),
               });
               for (const t of consumed) {
                  const key = upstreamTableKey(t);
                  ctx.unrecordedReadings!.delete(key);
                  ctx.unrecordedDigests?.delete(key);
                  // Another job may have recorded a reading meanwhile, which
                  // then stands (outside a refresh, no address moves): this
                  // job's plan reads the reading the connection now keeps.
                  if (kept[key]) known.set(key, kept[key]);
               }
            }
         }
         const digestsRead = new Map<string, string>();
         // The load's deadline, which this main-thread handler is outside
         // of: a catalog read the session broker turns away retries to it.
         const deadline =
            ctx.deadlineAt === undefined
               ? undefined
               : Date.now() + (ctx.deadlineAt - performance.now());
         const fresh =
            unread.length === 0
               ? {}
               : await read({
                    failures,
                    digestsRead,
                    tables: unread,
                    // The job's own connections, on this thread: real ones,
                    // which run SQL (the lookup's type is the compile's
                    // narrower view).
                    connection,
                    extractBound,
                    ...(deadline !== undefined ? { deadline } : {}),
                    refresh: ctx.refreshRequestedAt !== undefined,
                    // A capture's reads are kept for this job only, until a
                    // plan consumes them.
                    ...(msg.current ? { recordReading: false } : {}),
                 });
         for (const [key, reading] of Object.entries(fresh)) {
            known.set(key, reading);
         }
         noteJobReadings(ctx, fresh, {
            failures,
            digestsRead,
            tables: unread,
            current: msg.current === true,
         });
         const readings = Object.fromEntries(
            msg.tables
               .map((t) => upstreamTableKey(t))
               .filter((key) => known.has(key))
               .filter((key) => !(msg.current && ctx.upstreamStale?.has(key)))
               .map((key) => [key, known.get(key)!]),
         );
         reply({
            type: "upstream-schemas-response",
            requestId: msg.requestId,
            ok: true,
            readings,
         });
      } catch (error) {
         reply({
            type: "rpc-error",
            requestId: msg.requestId,
            ok: false,
            error: serializeError(error),
         });
      }
   }

   private async handleSchemaForTables(
      pw: PoolWorker,
      msg: SchemaForTablesRequest,
   ): Promise<void> {
      const ctx = this.jobs.get(msg.jobId);
      const reply = (
         response: SchemaForTablesResponse | RpcErrorResponse,
      ): void => {
         this.postToWorker(pw, response as MainToWorkerMessage);
      };
      if (!ctx) {
         reply({
            type: "rpc-error",
            requestId: msg.requestId,
            ok: false,
            error: { name: "Error", message: `Unknown jobId ${msg.jobId}` },
         });
         return;
      }
      const busyTables = (detail: string): SchemaForTablesResponse => ({
         type: "schema-for-tables-response",
         requestId: msg.requestId,
         ok: true,
         schemas: {},
         errors: Object.fromEntries(
            Object.keys(msg.tables).map((key) => [key, detail]),
         ),
      });
      if (ctx.refusal) {
         reply(this.refusalReply(ctx, msg.requestId));
         return;
      }
      const knownBusy = ctx.busyConnections?.get(msg.connectionName);
      if (knownBusy !== undefined) {
         reply(busyTables(knownBusy));
         return;
      }
      try {
         const conn = await ctx.connections.lookupConnection(
            msg.connectionName,
         );
         // Marked busy while the lookup was pending: do not open a session.
         if (ctx.refusal) {
            reply(this.refusalReply(ctx, msg.requestId));
            return;
         }
         const busyNow = ctx.busyConnections?.get(msg.connectionName);
         if (busyNow !== undefined) {
            reply(busyTables(busyNow));
            return;
         }
         const options = buildFetchOptions(msg.options);
         // Counted for the memory governor until the read settles: a load's
         // deadline ends the worker, not this main-thread read.
         const result = await trackBackgroundWork(() =>
            this.retryingRefusedReads(
               ctx,
               msg.connectionName,
               msg.tables,
               (tables, retryRequestedAt) =>
                  this.readTablesInTurn(
                     ctx,
                     msg.connectionName,
                     tables,
                     (table) =>
                        options.refreshTimestamp !== undefined &&
                        ctx.refreshRequestedAt !== undefined
                           ? this.refetchTables(
                                conn,
                                table,
                                options,
                                retryRequestedAt ?? ctx.refreshRequestedAt,
                             )
                           : readTableSchemas(conn, table, options),
                  ),
            ),
         );
         this.noteRefusal(
            ctx,
            msg.connectionName,
            Object.values(result.errors),
         );
         reply({
            type: "schema-for-tables-response",
            requestId: msg.requestId,
            ok: true,
            schemas: result.schemas as Record<string, TableSourceDef>,
            errors: result.errors,
         });
      } catch (error) {
         this.noteRefusal(ctx, msg.connectionName, [error]);
         reply({
            type: "rpc-error",
            requestId: msg.requestId,
            ok: false,
            error: serializeError(error),
         });
      }
   }

   /**
    * A refreshing load's table fetch: each table refetched once across the
    * refreshing loads that overlap (see SchemaRefetches). Keyed by table
    * path, as the connection caches it.
    */
   private async refetchTables(
      conn: InfoConnection,
      tables: Record<string, string>,
      options: FetchSchemaOptions,
      requestedAt: number,
   ): Promise<{
      schemas: Record<string, unknown>;
      errors: Record<string, string>;
   }> {
      const answers = await this.tableRefetches.fetch(
         conn,
         Object.values(tables),
         requestedAt,
         async (paths) => {
            const wanted = new Set(paths);
            const asked = Object.entries(tables).filter(([, p]) =>
               wanted.has(p),
            );
            const read = await readTableSchemas(
               conn,
               Object.fromEntries(asked),
               options,
            );
            const byPath = new Map<
               string,
               { schema?: TableSourceDef; error?: string }
            >();
            for (const [key, p] of asked) {
               if (byPath.has(p)) continue;
               byPath.set(p, {
                  schema: read.schemas[key] as TableSourceDef | undefined,
                  error: read.errors[key],
               });
            }
            return byPath;
         },
      );
      const schemas: Record<string, unknown> = {};
      const errors: Record<string, string> = {};
      for (const [key, p] of Object.entries(tables)) {
         const answer = answers.get(p);
         if (answer?.schema) schemas[key] = answer.schema;
         else errors[key] = answer?.error ?? "No schema returned for the table";
      }
      return { schemas, errors };
   }

   private async handleSchemaForSql(
      pw: PoolWorker,
      msg: SchemaForSqlRequest,
   ): Promise<void> {
      const ctx = this.jobs.get(msg.jobId);
      const reply = (
         response: SchemaForSqlResponse | RpcErrorResponse,
      ): void => {
         this.postToWorker(pw, response as MainToWorkerMessage);
      };
      if (!ctx) {
         reply({
            type: "rpc-error",
            requestId: msg.requestId,
            ok: false,
            error: { name: "Error", message: `Unknown jobId ${msg.jobId}` },
         });
         return;
      }
      const busySql = (detail: string): SchemaForSqlResponse => ({
         type: "schema-for-sql-response",
         requestId: msg.requestId,
         ok: true,
         error: detail,
      });
      if (ctx.refusal) {
         reply(this.refusalReply(ctx, msg.requestId));
         return;
      }
      const knownBusy = ctx.busyConnections?.get(msg.connectionName);
      if (knownBusy !== undefined) {
         reply(busySql(knownBusy));
         return;
      }
      try {
         const conn = await ctx.connections.lookupConnection(
            msg.connectionName,
         );
         // Marked busy while the lookup was pending: do not open a session.
         if (ctx.refusal) {
            reply(this.refusalReply(ctx, msg.requestId));
            return;
         }
         const busyNow = ctx.busyConnections?.get(msg.connectionName);
         if (busyNow !== undefined) {
            reply(busySql(busyNow));
            return;
         }
         const sentence = msg.sentence as SQLSchemaRequest;
         const options = buildFetchOptions(msg.options);
         const requestedAt = ctx.refreshRequestedAt;
         const readSql = async (
            retryRequestedAt?: number,
         ): Promise<{
            structDef?: unknown;
            error?: string;
         }> => {
            let result: { structDef?: unknown; error?: string };
            if (
               options.refreshTimestamp !== undefined &&
               requestedAt !== undefined
            ) {
               const key = sqlKey(sentence.connection, sentence.selectStr);
               const answers = await this.sqlRefetches.fetch(
                  conn,
                  [key],
                  retryRequestedAt ?? requestedAt,
                  async () =>
                     new Map([
                        [
                           key,
                           (await readSqlSchema(conn, sentence, options)) as {
                              structDef?: SQLSourceDef;
                              error?: string;
                           },
                        ],
                     ]),
               );
               result = answers.get(key) ?? {
                  error: "No schema returned for the SQL",
               };
            } else {
               result = await readSqlSchema(conn, sentence, options);
            }
            return result;
         };
         // As one table of one read, so it retries the same way.
         const read = await this.retryingRefusedReads(
            ctx,
            msg.connectionName,
            { sql: "" },
            async (_tables, retryRequestedAt) => {
               const r = await readSql(retryRequestedAt);
               const errors: Record<string, string> = {};
               const schemas: Record<string, unknown> = {};
               if (r.error !== undefined) errors.sql = r.error;
               else schemas.sql = r.structDef;
               return { schemas, errors };
            },
         );
         const result: { structDef?: unknown; error?: string } =
            read.errors.sql !== undefined
               ? { error: read.errors.sql }
               : { structDef: read.schemas.sql };
         this.noteRefusal(ctx, msg.connectionName, [result.error]);
         if (result.error !== undefined) {
            reply({
               type: "schema-for-sql-response",
               requestId: msg.requestId,
               ok: true,
               error: result.error,
            });
         } else {
            reply({
               type: "schema-for-sql-response",
               requestId: msg.requestId,
               ok: true,
               structDef: result.structDef as SQLSourceDef,
            });
         }
      } catch (error) {
         this.noteRefusal(ctx, msg.connectionName, [error]);
         reply({
            type: "rpc-error",
            requestId: msg.requestId,
            ok: false,
            error: serializeError(error),
         });
      }
   }

   private async handleReadInputs(
      pw: PoolWorker,
      { jobId, requestId, missing }: ReadInputsRequest,
   ): Promise<void> {
      const reply = (response: ReadInputsResponse | RpcErrorResponse) =>
         this.postToWorker(pw, response);
      try {
         const read = this.jobs.get(jobId)?.readInputs;
         if (!read) throw new Error(`Unknown jobId ${jobId}`);
         const found = await read(missing);
         reply({ type: "read-inputs-response", requestId, ok: true, found });
      } catch (error) {
         reply({
            type: "rpc-error",
            requestId,
            ok: false,
            error: serializeError(error),
         });
      }
   }

   private async handleReadUrl(
      pw: PoolWorker,
      msg: ReadUrlRequest,
   ): Promise<void> {
      const ctx = this.jobs.get(msg.jobId);
      const reply = (response: ReadUrlResponse | RpcErrorResponse): void => {
         this.postToWorker(pw, response as MainToWorkerMessage);
      };
      if (!ctx) {
         reply({
            type: "rpc-error",
            requestId: msg.requestId,
            ok: false,
            error: { name: "Error", message: `Unknown jobId ${msg.jobId}` },
         });
         return;
      }
      if (ctx.refusal) {
         reply(this.refusalReply(ctx, msg.requestId));
         return;
      }
      try {
         const raw = await ctx.urlReader.readURL(new URL(msg.url));
         const contents = typeof raw === "string" ? raw : raw.contents;
         reply({
            type: "read-url-response",
            requestId: msg.requestId,
            ok: true,
            contents,
         });
      } catch (error) {
         reply({
            type: "rpc-error",
            requestId: msg.requestId,
            ok: false,
            error: serializeError(error),
         });
      }
   }
}

/** How a load reads again a schema read the database refused at once. */
export type RefusedReadRetry = Pick<
   RetryPolicy,
   "maxAttempts" | "baseDelayMs" | "maxDelayMs" | "sleep" | "random"
>;

/**
 * The first read and three retries. The waits are between half and all of
 * 0.5, 1, then 2 s ({@link backoffDelayMs}), so loads refused together do
 * not come back together.
 */
export const REFUSED_READ_RETRY: RefusedReadRetry = {
   maxAttempts: 4,
   baseDelayMs: 500,
   maxDelayMs: 2_000,
   sleep: DEFAULT_RETRY.sleep,
   random: Math.random,
};

function buildFetchOptions(options: {
   refreshTimestamp?: number;
}): FetchSchemaOptions {
   const out: FetchSchemaOptions = {};
   if (options.refreshTimestamp !== undefined) {
      out.refreshTimestamp = options.refreshTimestamp;
   }
   return out;
}

/**
 * Each outcome's adoption of the extract binding it compiled under (a load
 * that asked `adoptExtracts`), until its caller accepts the models.
 */
const pendingExtractAdoptions = new WeakMap<LoadPackageOutcome, () => void>();

/**
 * Serve the extract binding `outcome` compiled under, once: its caller calls
 * it when it accepts the outcome's models (installs them), so a load
 * cancelled, refused or failed before that leaves the binding the served
 * models were compiled under. A no-op for an outcome of any other load.
 */
export function adoptOutcomeExtracts(outcome: LoadPackageOutcome): void {
   const adopt = pendingExtractAdoptions.get(outcome);
   pendingExtractAdoptions.delete(outcome);
   adopt?.();
}

/**
 * The connections a load compiles against: the package's own, with the
 * extracts it declares bound as its files say now. Every compile reads the
 * targets again (extracts/extract_binding.ts), so a reload or a what-if after
 * an edit binds the edit's targets, never the first load's. A compile of the
 * files on disk that installs what it compiled (`adoptExtracts`) is what
 * the package then serves, so its binding is adopted for the package's
 * queries once its caller installs the models ({@link adoptOutcomeExtracts});
 * any other compile's (a what-if, a build-plan
 * refresh) is its own. A declaration that cannot be bound fails the load.
 */
async function compileConnections(request: LoadPackageJob): Promise<{
   connections: LookupConnection<InfoConnection>;
   /** The connections the compiled files declare extracts into. */
   extractConnections: ReadonlySet<string>;
   adopt?: () => void;
   /** A diagnostic's text with the re-roots' generated query names mapped to the views they stand for. */
   mapNames?: (text: string) => string;
   /** The request, with each extract target it declares re-rooted on its table. */
   request: LoadPackageJob;
}> {
   const binder = extractBinderOf(request.malloyConfig);
   if (!binder) {
      return {
         connections: request.malloyConfig.connections,
         extractConnections: new Set(),
         request,
      };
   }
   const overlay = new Map<string, string>();
   for (const file of request.overlay ?? []) {
      overlay.set(file.modelPath, file.source);
   }
   if (request.replacement) {
      overlay.set(request.replacement.modelPath, request.replacement.source);
   }
   const scan = await binder.scan(overlay);
   // Running an extract's target answers from its stored copy, never live:
   // the compile reads each declaring file with its targets re-rooted on
   // their tables (extracts/extract_binding.ts, rerootedFiles).
   // Applied below the text a compile records (`rewrites`), so a model's
   // source text and file digests stay the file's own.
   const rewrites = await binder.rerootedFiles(scan);
   const readerStored = scan.readerStored ?? [];
   return {
      request: {
         ...request,
         ...(rewrites.length > 0 ? { rewrites } : {}),
         extractBound: boundExtractFiles(scan),
         ...(readerStored.length > 0
            ? { extractReaderStored: readerStored }
            : {}),
      },
      connections: binder.connectionsFor(scan),
      extractConnections: new Set(scan.declarations.map((d) => d.connection)),
      mapNames: (text) => withGeneratedNamesMapped(scan, text),
      ...(request.adoptExtracts && overlay.size === 0
         ? { adopt: () => binder.adopt(scan) }
         : {}),
   };
}

/**
 * `value` with every string in it, at any depth, read through `mapNames`;
 * its structure, and every other value, as they were.
 */
function stringsMapped<T>(value: T, mapNames: (text: string) => string): T {
   if (typeof value === "string") return mapNames(value) as T;
   if (Array.isArray(value)) {
      return value.map((v) => stringsMapped(v, mapNames)) as T;
   }
   if (value !== null && typeof value === "object") {
      return Object.fromEntries(
         Object.entries(value).map(([k, v]) => [k, stringsMapped(v, mapNames)]),
      ) as T;
   }
   return value;
}

/**
 * `outcome` with every model's diagnostics (its problems and compile
 * error) read through `mapNames`, string by string: a load error never
 * names the query a view target's call is re-rooted on. The compiled
 * models are unchanged.
 */
export function withDiagnosticNamesMapped(
   outcome: LoadPackageOutcome,
   mapNames: (text: string) => string,
): LoadPackageOutcome {
   const mapped = <T>(value: T): T => stringsMapped(value, mapNames);
   return {
      ...outcome,
      models: outcome.models.map((m) => ({
         ...m,
         ...(m.problems !== undefined ? { problems: mapped(m.problems) } : {}),
         ...(m.compilationError !== undefined
            ? { compilationError: mapped(m.compilationError) }
            : {}),
      })),
   };
}

/** `error`, a whole-package failure, with its message and problems read through `mapNames`. */
function withNamesMapped(
   error: unknown,
   mapNames: (text: string) => string,
): unknown {
   if (!(error instanceof Error)) return error;
   error.message = mapNames(error.message);
   const problems = (error as { problems?: { message?: string }[] }).problems;
   for (const p of problems ?? []) {
      if (typeof p?.message === "string") p.message = mapNames(p.message);
   }
   return error;
}

const connectionGenerations = new WeakMap<object, number>();
let lastConnectionGeneration = 0;

/**
 * How a job reads a connection's facts from its settings. Not one the files
 * it compiles declare extracts into, whose targets the binder answers.
 */
function asConfiguredOf(
   malloyConfig: MalloyConfig,
   extractConnections?: ReadonlySet<string>,
): NonNullable<JobContext["asConfigured"]> {
   return async (name) =>
      extractConnections?.has(name)
         ? undefined
         : connectionAsConfigured(malloyConfig, name);
}

/** A number unique to `conn`'s instance (see ConnectionMetadata.generation). */
function connectionGeneration(conn: object): number {
   let generation = connectionGenerations.get(conn);
   if (generation === undefined) {
      lastConnectionGeneration += 1;
      generation = lastConnectionGeneration;
      connectionGenerations.set(conn, generation);
   }
   return generation;
}

/**
 * Log an entry a job wrote in the worker on this thread, whose logger reaches
 * the OpenTelemetry log pipeline (see WorkerLogMessage), naming the package
 * the job loads.
 */
/**
 * A failed load's plan findings, which no plan will bring back, to whoever
 * logs them (`unreturned_plan_findings.ts`).
 */
function handOnPlanFindings(ctx: JobContext): void {
   if (ctx.planFindings && ctx.packageName !== undefined) {
      reportUnreturnedPlanFindings(ctx.planFindings, ctx.packageName);
   }
}

export function handleWorkerLog(msg: WorkerLogMessage): void {
   // As one entry rather than `log(level, message, meta)`, which reads a `%`
   // in the message as a format directive and then drops the meta.
   logger.log({
      packagePath: msg.packagePath,
      ...msg.meta,
      level: msg.level,
      message: msg.message,
   });
}

/** Restore the wire-typed model fields to their Malloy types (no copy). */
function adaptResult(result: LoadPackageResult): LoadPackageOutcome {
   return {
      packageMetadata: result.packageMetadata,
      replacementMatchedExisting: result.replacementMatchedExisting,
      models: result.models.map((m) => ({
         ...m,
         modelDef: m.modelDef as ModelDef | undefined,
         sourceInfos: m.sourceInfos as Malloy.SourceInfo[] | undefined,
      })),
      loadDurationMs: result.loadDurationMs,
      timings: result.timings,
      buildPlan: result.buildPlan,
      ...(result.indexReach ? { indexReach: result.indexReach } : {}),
      ...(result.indexFreshness
         ? { indexFreshness: result.indexFreshness }
         : {}),
      ...(result.fileDigests ? { fileDigests: result.fileDigests } : {}),
      ...(result.notebookDigests
         ? { notebookDigests: result.notebookDigests }
         : {}),
      ...(result.sourceContentSha !== undefined
         ? { sourceContentSha: result.sourceContentSha }
         : {}),
      ...(result.refused ? { refused: result.refused } : {}),
      ...(result.inputs ? { inputs: result.inputs } : {}),
      ...(result.compiledFromContract ? { compiledFromContract: true } : {}),
   };
}

export { deserializeError, serializeError } from "./error_wire";
import { deserializeError, serializeError } from "./error_wire";

// The worker reads `file:` URLs itself, confined to the package, and asks
// here only for any other scheme. A package's model reads nothing but its own
// files, so every such read is refused (reading the URL as a path would
// resolve it against the server's working directory).
const defaultUrlReader = {
   readURL: async (_url: URL): Promise<string> => {
      throw new ImportOutsidePackageError();
   },
};

// ──────────────────────────────────────────────────────────────────────
// Singleton accessor
// ──────────────────────────────────────────────────────────────────────

let singleton: PackageLoadPool | null = null;

/** Test-only: what makes the pool when there is none; see the setter below. */
let poolFactoryForTests: (() => PackageLoadPool) | undefined;

/**
 * The pool, when one is running; never makes one. For work that uses a
 * worker only when one is already free (a served copy's compile).
 */
export function currentPackageLoadPool(): PackageLoadPool | null {
   return singleton;
}

export function getPackageLoadPool(): PackageLoadPool {
   if (singleton === null && poolFactoryForTests) {
      singleton = poolFactoryForTests();
   }
   if (singleton === null) {
      const n = getPackageLoadWorkerCount();
      singleton = new PackageLoadPool(n);
      logger.info(
         `Malloy package-load worker pool enabled (size=${n}). ` +
            `Override with PUBLISHER_PACKAGE_LOAD_WORKERS=N (N >= 1).`,
      );
   }
   return singleton;
}

/**
 * Test-only: replace the singleton, and shut down the previous one unless
 * `keep` holds it (a test helper that reuses pools; see freshLoadPool).
 */
export async function __setPackageLoadPoolForTests(
   pool: PackageLoadPool | null,
   keep?: ReadonlySet<PackageLoadPool>,
): Promise<void> {
   if (singleton && singleton !== pool && !keep?.has(singleton)) {
      await singleton.shutdown();
   }
   singleton = pool;
}

/**
 * Test-only: make the pool, when there is none, with `factory` rather than a
 * new one. It runs at the first load after the pool was cleared, so it sees
 * the settings that load runs under.
 */
export function __setPackageLoadPoolFactoryForTests(
   factory: (() => PackageLoadPool) | undefined,
): void {
   poolFactoryForTests = factory;
}
