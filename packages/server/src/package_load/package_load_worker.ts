// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Package-load worker entry point (see protocol.ts for the boundary).
 *
 * Owns no native connection state: every connection lookup, schema fetch and
 * non-file URL read is proxied to the main thread over RPC, so only the Malloy
 * compiler runs here. DuckDB in particular cannot be loaded into a second
 * isolate of one process (Bun crash 0x20131).
 *
 * Bundled separately by `build.ts` as `dist/package_load_worker.mjs` so
 * `new Worker(...)` does not load the whole server module graph.
 */
import {
   type CacheManager,
   contextOverlay,
   type BuildManifestEntry,
   type Connection,
   type FetchSchemaOptions,
   type LookupConnection,
   MalloyConfig,
   type ModelDef,
   type ModelMaterializer,
   Runtime,
   type SQLSourceDef,
   type SQLSourceRequest,
   type TableSourceDef,
} from "@malloydata/malloy";
import * as Malloy from "@malloydata/malloy-interfaces";
import { parseMalloynb } from "../service/deprecated/malloynb";
import {
   agentsNotReadFindings,
   declaredDeprecatedManifestKeys,
   type DeprecatedManifestKey,
} from "../service/deprecated/manifest_keys";
import type { ApiPackageWarning } from "../service/classification";
import * as fs from "fs";
import * as path from "path";
import { AsyncLocalStorage } from "node:async_hooks";
import { createHash } from "node:crypto";
import { parentPort, threadId, workerData } from "node:worker_threads";
import { fileURLToPath, pathToFileURL } from "url";

import {
   MODEL_FILE_SUFFIX,
   NOTEBOOK_FILE_SUFFIX,
   installRecordPath,
   normalizeModelPath,
   PACKAGE_MANIFEST_NAME,
} from "../constants";
import { isReportEligiblePath, readReportTagOfText } from "../service/report";
import { HackyDataStylesAccumulator } from "../data_styles";
import { overlayKey } from "../service/overlay_key";
import { ModelCompilationError, PackageManifestError } from "../errors";
import { deserializeError, serializeError } from "./error_wire";
import { workerLoadRefusal } from "./load_refusal";
import { wholeFileRefusal } from "./source_refusal";
import {
   columnKey,
   driftRefusals,
   type DeclaredAt,
} from "../service/column_record";
import {
   compileOrder,
   dataStylesForModel,
   fileTextDigests,
   jobFiles,
   ModelCacheView,
   modelFileTexts,
   urlKey,
   type JobFiles,
} from "./job_files";
import { translatorMalloyError } from "../service/translator_error";
import { explainUnresolvedTables } from "../service/unresolved_table_problem";
import { extractCheckedModel } from "../service/model_load_checks";
import { modelInfoOf } from "../service/model_info";
import { compileNotebookCells } from "../service/model_notebook_cell";
import { boundedDeclaration } from "../service/package_revision";
import {
   readPackageWorkflows,
   workflowsToWire,
} from "../service/skills/package_workflows";
import { servedContentSha, type Walked } from "./served_content_sha";
import {
   PackageMaterializationConfig,
   PackageScope,
   materializationWithQueryMetadata,
   parsePackageMaterialization,
   queryBoundaryActive,
   assertQueryMetadataStrings,
   resolveExplores,
   resolvePackageQueryMetadata,
   resolvePackageScope,
} from "../service/package_manifest";
import {
   type ModelEntitiesPlan,
   planModelFileEntities,
} from "../service/entities/plan";
import {
   type PackageRetrievalSettings,
   ignoredRetrievalWarnings,
   readPackageRetrieval,
} from "../service/package_retrieval_settings";
import {
   confinedPackagePath,
   errMessage,
   ImportOutsidePackageError,
   importOutsidePackageProblem,
   listPackageTree,
   packageRelativePath,
   readPackageURL,
} from "../utils";
import {
   declaresExtract,
   hasSyntaxError,
   extractTextDigest,
   unboundExtractMessage,
} from "../service/extracts/extract_scan";
import { RpcWaitAccountant } from "./rpc_wait_accountant";
import { acceptBundledExperimentalDialects } from "../service/experimental_dialects";
import { logger } from "../logger";
import { installProcessSafetyHandlers } from "../process_safety";
import type { SynthesizedRuntimeFactory } from "../service/materialization";
import {
   DeferredForgets,
   type InFlightAnswer,
   SchemaCache,
} from "./schema_cache";
import { plainLogEntry } from "./worker_log";
import { renderTagTargets } from "../service/render_tag_targets";
import { modelAnnotationFindings } from "../service/model_annotation_findings";
import { authorSqlInventory } from "../service/author_sql_inventory";
import { governsAccess } from "../service/governance/ir/array_query";
import { recordConnectionType } from "../service/connection_type";
import type { EligibilityRefusals } from "../service/materialization/domain/package_plan";
import type { PlanDiagnostic } from "../service/materialization/domain/plan_diagnostic";
import {
   collectModelBuildPlan,
   modelPlanArgs,
   collectPlanDiagnostics,
   derivePackagePlan,
   emptyBuildPlanParts,
   finishPackagePlan,
   mergeBuildPlanParts,
   newCrossFileCompanions,
   type BuildPlanParts,
   type CrossFileCompanions,
   type WirePackageMaterialization,
} from "../service/materialization/plan/build_plan";
import type {
   CompileServedCopyRequest,
   CompileServedCopyResult,
   ConnectionMetadata,
   WireDrift,
   ConnectionMetadataRequest,
   ConnectionMetadataResponse,
   LoadPackageError,
   LoadPackageRequest,
   LoadPackageResult,
   MainToWorkerMessage,
   ReadUrlRequest,
   ReadUrlResponse,
   SchemaForSqlRequest,
   SchemaForSqlResponse,
   UpstreamSchemasRequest,
   UpstreamSchemasResponse,
   TargetContainersRequest,
   TargetContainersResponse,
   SchemaForTablesRequest,
   SchemaForTablesResponse,
   SerializedModel,
   SerializedNotebookCell,
   WorkerBuildPlan,
   WorkerLogMessage,
   WorkerPlanFindingsMessage,
   WorkerUnhandledRejectionMessage,
   WorkflowsRead,
} from "./protocol";
import { PACKAGE_LOAD_PROTOCOL_VERSION } from "./protocol";
// Not the barrel, which would load package_materialization and with it
// db-duckdb, which a worker thread must never open
// (duckdb_instance_sharing.spec.ts).
import {
   computeRootReaches,
   declaredSourceIn,
   planStoresNothing,
} from "../service/materialization/plan/index_upstreams";
import type { WorkerIndexReach } from "../service/materialization/domain/index_upstreams";

if (!parentPort) {
   throw new Error(
      "package_load_worker.ts must be loaded inside a worker_threads Worker",
   );
}

// This thread has its own dialect registry; see experimental_dialects.ts.
acceptBundledExperimentalDialects();

const port = parentPort;

// An unhandled rejection in a worker would otherwise end the thread. The main
// thread logs and counts it (see WorkerUnhandledRejectionMessage).
installProcessSafetyHandlers((report) => {
   const msg: WorkerUnhandledRejectionMessage = {
      type: "unhandled-rejection",
      ...report,
   };
   port.postMessage(msg);
});

// ──────────────────────────────────────────────────────────────────────
// RPC plumbing for worker → main calls
// ──────────────────────────────────────────────────────────────────────

let nextRpcId = 0;
const pendingRpc = new Map<
   string,
   { resolve: (value: unknown) => void; reject: (err: Error) => void }
>();

function newRpcId(): string {
   nextRpcId += 1;
   return `w${threadId}-rpc-${nextRpcId}`;
}

function callMain<T>(send: (requestId: string) => void): Promise<T> {
   const requestId = newRpcId();
   return new Promise<T>((resolve, reject) => {
      pendingRpc.set(requestId, {
         resolve: (value) => resolve(value as T),
         reject,
      });
      send(requestId);
   });
}

// Module-level is safe because the pool runs one load per worker at a time.
const schemaWait = new RpcWaitAccountant();

function dispatchMainResponse(message: MainToWorkerMessage): void {
   if (
      message.type === "schema-for-tables-response" ||
      message.type === "schema-for-sql-response" ||
      message.type === "upstream-schemas-response" ||
      message.type === "target-containers-response" ||
      message.type === "read-url-response" ||
      message.type === "connection-metadata-response"
   ) {
      const pending = pendingRpc.get(message.requestId);
      if (!pending) return;
      pendingRpc.delete(message.requestId);
      pending.resolve(message);
      return;
   }
   if (message.type === "rpc-error") {
      const pending = pendingRpc.get(message.requestId);
      if (!pending) return;
      pendingRpc.delete(message.requestId);
      pending.reject(deserializeError(message.error));
      return;
   }
}

// ──────────────────────────────────────────────────────────────────────
// Proxy connection: stand-in for non-duckdb connections at compile time
// ──────────────────────────────────────────────────────────────────────

type CachedSchema = TableSourceDef | SQLSourceDef;

/**
 * Schemas fetched through the main thread, kept across loads within
 * PACKAGE_LOAD_SCHEMA_CACHE_BYTES of serialized schema (heap use is a few
 * times that). Without a budget from the pool, nothing is cached.
 */
const schemaCache = new SchemaCache<CachedSchema>(
   (workerData as { schemaCacheBytes?: number } | null)?.schemaCacheBytes ?? 0,
);

/** What other workers refetched, forgotten here between jobs. */
const deferredForgets = new DeferredForgets(schemaCache);

/**
 * A refreshing load's refresh (see LoadPackageRequest.refreshTimestamp): its
 * stamp, and the cache keys it has refetched so far. Each key is refetched
 * once per load; later asks in the load share that fetch or its entry.
 */
interface SchemaRefresh {
   timestamp: number;
   refetched: Set<string>;
}

/** What a job carries while it runs in this worker (see runJob). */
interface JobContext {
   jobId: string;
   packagePath: string;
}

/** The running job, carried across awaits so jobs' logs never mix. */
const jobContext = new AsyncLocalStorage<JobContext>();

// OpenTelemetry log export exists only on the main thread, so a job's log
// entries are intercepted at `write` (where every call arrives as winston's
// built entry) and forwarded (see the pool's handleWorkerLog). Outside a job,
// entries write to this thread's stdout.
const writeEntry = logger.write.bind(logger) as (entry: unknown) => boolean;
(logger as unknown as { write: (entry: unknown) => boolean }).write = (
   entry: unknown,
) => {
   const job = jobContext.getStore();
   if (!job) return writeEntry(entry);
   if (logger.isLevelEnabled(String((entry as { level?: unknown }).level))) {
      const { level, message, meta } = plainLogEntry(entry);
      const msg: WorkerLogMessage = {
         type: "log",
         jobId: job.jobId,
         packagePath: job.packagePath,
         level,
         message,
         meta,
      };
      port.postMessage(msg);
   }
   return true;
};

class ProxyConnection {
   public readonly name: string;
   public readonly dialectName: string;
   private readonly digest: string;
   private readonly jobId: string;
   /** Prefix of this connection's schema-cache keys. */
   private readonly cacheScope: string;
   private readonly refresh: SchemaRefresh | undefined;

   /** A published version's accepted schemas, answering what drifted (see {@link Baseline}). */
   private readonly baseline: Baseline | undefined;
   /** See the constructor's `lost`. */
   private readonly lost: string | undefined;

   constructor(
      metadata: ConnectionMetadata,
      jobId: string,
      environmentScope: string,
      refresh?: SchemaRefresh,
      baseline?: Baseline,
      /** Why the connection cannot be opened, when it is gone: every table is lost. */
      lost?: string,
   ) {
      this.baseline = baseline;
      this.lost = lost;
      this.name = metadata.name;
      this.dialectName = metadata.dialectName;
      this.digest = metadata.digest;
      this.jobId = jobId;
      this.refresh = refresh;
      // The environment is in the key because a digest can be a configured
      // fingerprint, and two environments must never share what one can see.
      // The generation retires entries when the connection is replaced.
      this.cacheScope = [
         environmentScope,
         this.name,
         this.digest,
         metadata.generation,
      ].join("\0");
   }

   getDigest(): string {
      return this.digest;
   }

   /**
    * The tables' schemas, as the warehouse holds them, except that a
    * published version (with an accepted column record) reads each table it
    * recorded as its accepted publish did: a table gone, unreadable or behind
    * a connection that cannot be opened answers its recorded schema, and one
    * whose columns changed answers its recorded types. So the version
    * compiles as it was accepted, and what changed is noted (`baseline.drift`)
    * for the load to refuse what reads it. Never cached: the cache holds
    * what the warehouse answered.
    */
   async fetchSchemaForTables(
      tables: Record<string, string>,
      options: FetchSchemaOptions,
   ): Promise<{
      schemas: Record<string, TableSourceDef>;
      errors: Record<string, string>;
   }> {
      const fetched = this.lost
         ? {
              schemas: {},
              errors: Object.fromEntries(
                 Object.keys(tables).map((key) => [key, this.lost!]),
              ),
           }
         : await this.fetchWarehouseSchemas(tables, options);
      return this.baseline
         ? answerFromBaseline(this, tables, fetched, this.baseline)
         : fetched;
   }

   private async fetchWarehouseSchemas(
      tables: Record<string, string>,
      options: FetchSchemaOptions,
   ): Promise<{
      schemas: Record<string, TableSourceDef>;
      errors: Record<string, string>;
   }> {
      // A refresh is the main thread's to decide, since only its cache knows
      // when each schema was fetched. Its answer replaces the entries.
      if (options.refreshTimestamp !== undefined) {
         const refreshed = await this.fetchSchemaForTablesFromMain(
            tables,
            options,
         );
         this.cacheTableSchemas(tables, refreshed.schemas);
         return refreshed;
      }
      const schemas: Record<string, TableSourceDef> = {};
      const errors: Record<string, string> = {};
      const joined: [string, Promise<InFlightAnswer<CachedSchema>>][] = [];
      const missing: Record<string, string> = {};
      const refetch: Record<string, string> = {};
      for (const [key, tablePath] of Object.entries(tables)) {
         const cacheKey = this.tableCacheKey(tablePath);
         if (this.claimRefetch(cacheKey)) {
            refetch[key] = tablePath;
            continue;
         }
         const hit = schemaCache.get(cacheKey);
         const pending =
            hit === undefined ? schemaCache.joinInFlight(cacheKey) : undefined;
         if (hit) {
            schemas[key] = hit as TableSourceDef;
         } else if (pending) {
            joined.push([key, pending]);
         } else {
            missing[key] = tablePath;
         }
      }
      const fetches = [this.fetchAndCacheTables(missing, options)];
      if (this.refresh && Object.keys(refetch).length > 0) {
         fetches.push(
            this.fetchAndCacheTables(refetch, {
               ...options,
               refreshTimestamp: this.refresh.timestamp,
            }),
         );
      }
      for (const fetched of await Promise.all(fetches)) {
         Object.assign(schemas, fetched.schemas);
         Object.assign(errors, fetched.errors);
      }
      // A table already being fetched takes that fetch's outcome, error
      // included (errors are per table), rather than asking again.
      for (const [key, pending] of joined) {
         const answer = await pending;
         if (answer.value) {
            schemaCache.noteJoinedHit();
            schemas[key] = answer.value as TableSourceDef;
         } else {
            errors[key] = answer.error ?? "No schema returned for the table";
         }
      }
      return { schemas, errors };
   }

   /**
    * Fetch `tables` through the main thread, recorded as under way so
    * concurrent asks share the fetch, and cache what comes back.
    */
   private async fetchAndCacheTables(
      tables: Record<string, string>,
      options: FetchSchemaOptions,
   ): Promise<{
      schemas: Record<string, TableSourceDef>;
      errors: Record<string, string>;
   }> {
      if (Object.keys(tables).length === 0) return { schemas: {}, errors: {} };
      const request = this.fetchSchemaForTablesFromMain(tables, options);
      for (const [key, tablePath] of Object.entries(tables)) {
         schemaCache.trackInFlight(
            this.tableCacheKey(tablePath),
            request.then((r) => ({
               value: r.schemas[key],
               error: r.errors[key],
            })),
         );
      }
      const fetched = await request;
      this.cacheTableSchemas(tables, fetched.schemas);
      return fetched;
   }

   /**
    * Whether a refreshing load must refetch `cacheKey`: true the first time
    * the load asks for it, when its cached entry is dropped so the load's
    * later asks wait on the refetch rather than read the old entry. Another
    * fetch already under way is not joined, since it may answer from the
    * main thread's cache.
    */
   private claimRefetch(cacheKey: string): boolean {
      if (!this.refresh || this.refresh.refetched.has(cacheKey)) return false;
      this.refresh.refetched.add(cacheKey);
      schemaCache.forget(cacheKey);
      return true;
   }

   private cacheTableSchemas(
      requested: Record<string, string>,
      schemas: Record<string, TableSourceDef>,
   ): void {
      for (const [key, schema] of Object.entries(schemas)) {
         const tablePath = requested[key];
         if (tablePath !== undefined) {
            schemaCache.set(this.tableCacheKey(tablePath), schema);
         }
      }
   }

   private tableCacheKey(tablePath: string): string {
      return `${this.cacheScope}\0table\0${tablePath}`;
   }

   private async fetchSchemaForTablesFromMain(
      tables: Record<string, string>,
      options: FetchSchemaOptions,
   ): Promise<{
      schemas: Record<string, TableSourceDef>;
      errors: Record<string, string>;
   }> {
      schemaWait.noteStart(this.jobId);
      try {
         const response = await callMain<SchemaForTablesResponse>(
            (requestId) => {
               const req: SchemaForTablesRequest = {
                  type: "schema-for-tables",
                  requestId,
                  jobId: this.jobId,
                  connectionName: this.name,
                  tables,
                  options: serializeFetchOptions(options),
               };
               port.postMessage(req);
            },
         );
         return { schemas: response.schemas, errors: response.errors };
      } finally {
         schemaWait.noteSettle(this.jobId);
      }
   }

   async fetchSchemaForSQLStruct(
      sentence: SQLSourceRequest,
      options: FetchSchemaOptions,
   ): Promise<
      | { structDef: SQLSourceDef; error?: undefined }
      | { error: string; structDef?: undefined }
   > {
      const cacheKey = `${this.cacheScope}\0sql\0${sentence.connection}\0${sentence.selectStr}`;
      // See fetchSchemaForTables: a refresh is the main thread's to decide.
      if (options.refreshTimestamp !== undefined) {
         const refreshed = await this.fetchSchemaForSQLStructFromMain(
            sentence,
            options,
         );
         if (refreshed.structDef !== undefined) {
            schemaCache.set(cacheKey, refreshed.structDef);
         }
         return refreshed;
      }
      const refetch = this.claimRefetch(cacheKey);
      const hit = refetch ? undefined : schemaCache.get(cacheKey);
      if (hit) return { structDef: hit as SQLSourceDef };
      const pending = refetch ? undefined : schemaCache.joinInFlight(cacheKey);
      if (pending) {
         const answer = await pending;
         if (answer.value) {
            schemaCache.noteJoinedHit();
            return { structDef: answer.value as SQLSourceDef };
         }
         return { error: answer.error ?? "No schema returned for the SQL" };
      }
      const request = this.fetchSchemaForSQLStructFromMain(
         sentence,
         refetch && this.refresh
            ? { ...options, refreshTimestamp: this.refresh.timestamp }
            : options,
      );
      schemaCache.trackInFlight(
         cacheKey,
         request.then((r) => ({ value: r.structDef, error: r.error })),
      );
      const result = await request;
      if (result.structDef !== undefined) {
         schemaCache.set(cacheKey, result.structDef);
      }
      return result;
   }

   private async fetchSchemaForSQLStructFromMain(
      sentence: SQLSourceRequest,
      options: FetchSchemaOptions,
   ): Promise<
      | { structDef: SQLSourceDef; error?: undefined }
      | { error: string; structDef?: undefined }
   > {
      schemaWait.noteStart(this.jobId);
      let response: SchemaForSqlResponse;
      try {
         response = await callMain<SchemaForSqlResponse>((requestId) => {
            const req: SchemaForSqlRequest = {
               type: "schema-for-sql",
               requestId,
               jobId: this.jobId,
               connectionName: this.name,
               sentence: sentence as unknown,
               options: serializeFetchOptions(options),
            };
            port.postMessage(req);
         });
      } finally {
         schemaWait.noteSettle(this.jobId);
      }
      if (response.error !== undefined) return { error: response.error };
      if (response.structDef === undefined) {
         return { error: "Empty SQL schema response from main thread" };
      }
      return { structDef: response.structDef };
   }

   // Compilation never executes SQL; throw so a misrouted call surfaces loudly.
   async runSQL(): Promise<never> {
      throw new Error(
         `ProxyConnection(${this.name}): runSQL is not available in package-load workers`,
      );
   }
   isPool(): false {
      return false;
   }
   canPersist(): false {
      return false;
   }
   canStream(): false {
      return false;
   }
   async close(): Promise<void> {
      /* no-op */
   }
   async idle(): Promise<void> {
      /* no-op */
   }
   async estimateQueryCost(): Promise<never> {
      throw new Error(
         `ProxyConnection(${this.name}): estimateQueryCost not available in package-load workers`,
      );
   }
   async fetchMetadata(): Promise<Record<string, unknown>> {
      return {};
   }
   async fetchTableMetadata(): Promise<Record<string, unknown>> {
      return {};
   }
}

function serializeFetchOptions(options: FetchSchemaOptions): {
   refreshTimestamp?: number;
} {
   const out: {
      refreshTimestamp?: number;
   } = {};
   if (options.refreshTimestamp !== undefined) {
      out.refreshTimestamp = options.refreshTimestamp;
   }
   return out;
}

// ──────────────────────────────────────────────────────────────────────
// URLReader: file:// → fs, inside the package only; everything else proxies
// to the main thread
// ──────────────────────────────────────────────────────────────────────

function makeWorkerUrlReader(
   job: Pick<
      LoadPackageRequest,
      | "packagePath"
      | "requestId"
      | "overlay"
      | "replacement"
      | "rewrites"
      | "extractBound"
   >,
): {
   readURL: (url: URL) => Promise<string>;
   /** The text `url` was read as before a rewrite: what a load records. */
   original?: (url: URL) => string | undefined;
} {
   const rewrites = new Map<string, string>();
   for (const file of job.rewrites ?? [])
      rewrites.set(file.modelPath, file.source);
   const bound = job.extractBound
      ? new Map(job.extractBound.map((f) => [f.modelPath, f.sha256]))
      : undefined;
   const originals = new Map<string, string>();
   const inner = makeUnrewrittenReader(job);
   if (rewrites.size === 0 && !bound) return inner;
   return {
      readURL: async (url: URL): Promise<string> => {
         const contents = await inner.readURL(url);
         if (url.protocol !== "file:") return contents;
         // However the compile named the file: as spelled, or through the
         // package's realpath, which its reader also accepts.
         const modelPath = packageRelativePath(
            job.packagePath,
            fileURLToPath(url),
         );
         if (modelPath === undefined) return contents;
         // The text the load scanned, which alone its rewrite was made from.
         const scanned =
            !bound || bound.get(modelPath) === extractTextDigest(contents);
         // A declaration the load did not bind is never compiled, whatever
         // way the compile reached its file: refused as a compile error,
         // or, in text that does not parse, left to its own syntax errors.
         if (!scanned && declaresExtract(contents)) {
            if (hasSyntaxError(contents)) return contents;
            throw new ModelCompilationError({
               message: unboundExtractMessage(modelPath),
            });
         }
         const rewritten = rewrites.get(modelPath);
         // Text changed since the scan compiles as itself, never as the
         // rewrite of the text it replaced.
         if (rewritten === undefined || !scanned) return contents;
         originals.set(url.toString(), contents);
         return rewritten;
      },
      original: (url: URL) => originals.get(url.toString()),
   };
}

function makeUnrewrittenReader(
   job: Pick<
      LoadPackageRequest,
      "packagePath" | "requestId" | "overlay" | "replacement"
   >,
): {
   readURL: (url: URL) => Promise<string>;
} {
   // The replacement and the overlay, by resolved path; the replacement wins.
   const inMemory = new Map<string, string>();
   for (const file of job.overlay ?? []) {
      inMemory.set(path.resolve(job.packagePath, file.modelPath), file.source);
   }
   if (job.replacement) {
      inMemory.set(
         path.resolve(job.packagePath, job.replacement.modelPath),
         job.replacement.source,
      );
   }
   return {
      readURL: async (url: URL): Promise<string> => {
         if (url.protocol === "file:") {
            const filePath = fileURLToPath(url);
            const held = inMemory.get(path.resolve(filePath));
            if (held !== undefined) return held;
            return readPackageURL(job.packagePath, url);
         }
         const response = await callMain<ReadUrlResponse>((requestId) => {
            const req: ReadUrlRequest = {
               type: "read-url",
               requestId,
               jobId: job.requestId,
               url: url.toString(),
            };
            port.postMessage(req);
         });
         return response.contents;
      },
   };
}

// ──────────────────────────────────────────────────────────────────────
// A published version's accepted schemas (its column record)
// ──────────────────────────────────────────────────────────────────────

/** What a load of a published version noted drifted, per table key (`connection:table`). */
export interface Drift {
   /** Tables the warehouse could not answer, with what it said. */
   lost: Map<string, string>;
   /** Tables answered, with the columns whose type or collation changed. */
   changed: Map<string, Set<string>>;
   /** Tables answered, with the recorded columns they no longer hold. */
   dropped: Map<string, Set<string>>;
   /** The definitions the drift refused, by sourceID, for the build plan. */
   refusedIDs: Map<string, { reason: string; message: string }>;
   /** Where each refused definition is declared, by sourceID, for lineage. */
   refusedAt: Map<string, DeclaredAt>;
}

/** A published version's accepted schemas, and what its load finds drifted. */
interface Baseline {
   types: Record<string, Record<string, string>>;
   collationChanged: ReadonlySet<string>;
   drift: Drift;
}

/** The Malloy types a recorded column may be answered as. */
const BASELINE_TYPES = new Set([
   "string",
   "number",
   "boolean",
   "date",
   "timestamp",
   "timestamptz",
]);

/** Each job's drift, by job id, read once its models compiled. */
const jobDrift = new Map<string, Drift>();

/** The drift a job's loads noted, created on first ask. */
export function driftOf(jobId: string): Drift {
   let drift = jobDrift.get(jobId);
   if (!drift) {
      drift = {
         lost: new Map(),
         changed: new Map(),
         dropped: new Map(),
         refusedIDs: new Map(),
         refusedAt: new Map(),
      };
      jobDrift.set(jobId, drift);
   }
   return drift;
}

/** `plan` with the definitions drift refused (see `CompiledBuildPlan.driftRefused`). */
function withDriftRefused<T extends object>(plan: T, drift: Drift): T {
   return drift.refusedIDs.size === 0
      ? plan
      : { ...plan, driftRefused: Object.fromEntries(drift.refusedIDs) };
}

/** A job's drift for the main thread, when anything drifted. */
function wireDriftOf(jobId: string): { drift?: WireDrift } {
   const drift = jobDrift.get(jobId);
   if (!drift) return {};
   const columns = (of: Map<string, Set<string>>) =>
      [...of].flatMap(([table, cs]) => [...cs].map((c) => columnKey(table, c)));
   const wire: WireDrift = {
      lost: [...drift.lost],
      changed: columns(drift.changed),
      dropped: columns(drift.dropped),
   };
   return wire.lost.length + wire.changed.length + wire.dropped.length > 0
      ? { drift: wire }
      : {};
}

/** Forget a job's drift once its outcome is built. */
export function forgetDrift(jobId: string): void {
   jobDrift.delete(jobId);
}

function baselineOf(
   job: Pick<LoadPackageRequest, "requestId"> &
      Partial<Pick<LoadPackageRequest, "tolerant">>,
): Baseline | undefined {
   const record = job.tolerant?.columnRecord;
   if (!record) return undefined;
   return {
      types: record.types,
      collationChanged: new Set(job.tolerant?.collationChanged ?? []),
      drift: driftOf(job.requestId),
   };
}

/** Whether a baseline records any table on `connection`. */
function recordsConnection(baseline: Baseline, connection: string): boolean {
   return Object.keys(baseline.types).some((key) =>
      key.startsWith(`${connection}:`),
   );
}

/**
 * The metadata a connection gone from the environment answers with: its
 * record answers its tables (each lost), so its dialect only lets them
 * compile, and no statement on it ever runs.
 */
function lostConnectionResponse(
   name: string,
   error: unknown,
): ConnectionMetadataResponse & { lost: string } {
   return {
      type: "connection-metadata-response",
      requestId: "",
      ok: true,
      metadata: {
         name,
         dialectName: "duckdb",
         digest: "lost",
         generation: -1,
      },
      lost: `could not connect: ${error instanceof Error ? error.message : String(error)}`,
   };
}

/** The record's key for `tablePath` on `connection`, as it was recorded. */
function recordKey(
   baseline: Baseline,
   connection: string,
   tablePath: string,
): string | undefined {
   return [`${connection}:${tablePath}`, `${connection}:'${tablePath}'`].find(
      (key) => baseline.types[key] !== undefined,
   );
}

function baselineField(name: string, type: string): Record<string, unknown> {
   return { name, type };
}

/** `fetched`, each recorded table answered as its accepted publish read it. */
function answerFromBaseline(
   connection: { name: string; dialectName: string },
   tables: Record<string, string>,
   fetched: {
      schemas: Record<string, TableSourceDef>;
      errors: Record<string, string>;
   },
   baseline: Baseline,
): {
   schemas: Record<string, TableSourceDef>;
   errors: Record<string, string>;
} {
   const schemas = { ...fetched.schemas };
   const errors = { ...fetched.errors };
   for (const [key, tablePath] of Object.entries(tables)) {
      const recorded = recordKey(baseline, connection.name, tablePath);
      if (!recorded) continue;
      // A view a record written before views were left out is no column.
      const types = Object.fromEntries(
         Object.entries(baseline.types[recorded]).filter(
            ([, type]) => type !== "turtle",
         ),
      );
      if (Object.values(types).some((type) => !BASELINE_TYPES.has(type))) {
         continue;
      }
      const real = schemas[key];
      if (!real) {
         baseline.drift.lost.set(recorded, errors[key] ?? "not answered");
         delete errors[key];
         schemas[key] = {
            type: "table",
            name: tablePath,
            tablePath,
            connection: connection.name,
            dialect: connection.dialectName,
            fields: Object.entries(types).map(([name, type]) =>
               baselineField(name, type),
            ),
         } as unknown as TableSourceDef;
         continue;
      }
      const fields = (real.fields ?? []) as unknown as {
         name: string;
         type: string;
      }[];
      const byName = new Map(fields.map((f) => [f.name, f]));
      const changed = new Set<string>();
      const dropped = new Set<string>();
      for (const [column, type] of Object.entries(types)) {
         const now = byName.get(column);
         if (!now) {
            dropped.add(column);
         } else if (now.type !== type) {
            // A collation change refuses only a gate comparing the column
            // (`Drift.collation`); a reader reads it as it did.
            changed.add(column);
         }
      }
      // A column the record holds no type for is unknown, never trusted:
      // what reads it is refused as for a changed one (fail closed). It is
      // answered as the warehouse has it.
      const unrecorded = fields
         .map((f) => f.name)
         .filter((name) => !(name in types));
      if (changed.size === 0 && dropped.size === 0 && unrecorded.length === 0) {
         continue;
      }
      if (changed.size > 0 || unrecorded.length > 0) {
         baseline.drift.changed.set(
            recorded,
            new Set([...changed, ...unrecorded]),
         );
      }
      if (dropped.size > 0) baseline.drift.dropped.set(recorded, dropped);
      for (const column of dropped) changed.add(column);
      schemas[key] = {
         ...real,
         fields: [
            ...fields
               .filter((f) => !changed.has(f.name))
               .map((f) => f as unknown),
            ...[...changed].map((column) =>
               baselineField(column, types[column]),
            ),
         ],
      } as unknown as TableSourceDef;
   }
   return { schemas, errors };
}

// ──────────────────────────────────────────────────────────────────────
// MalloyConfig assembly inside the worker
// ──────────────────────────────────────────────────────────────────────

/**
 * Build the package's MalloyConfig in the worker. Every connection name,
 * `"duckdb"` included, resolves to a {@link ProxyConnection}. Concurrent
 * lookups of one name share one metadata RPC, since a compile fans out many
 * lookups before any resolves.
 */
function buildWorkerMalloyConfig(
   job: Pick<
      LoadPackageRequest,
      "packagePath" | "requestId" | "defaultConnectionName" | "environmentName"
   > &
      Partial<Pick<LoadPackageRequest, "tolerant">>,
   refresh?: SchemaRefresh,
): MalloyConfig {
   const proxies = new Map<string, ProxyConnection>();
   const inflight = new Map<string, Promise<ProxyConnection>>();

   const config = new MalloyConfig(
      { connections: {} },
      { config: contextOverlay({ rootDirectory: job.packagePath }) },
   );
   config.wrapConnections(
      (_base: LookupConnection<Connection>): LookupConnection<Connection> => ({
         lookupConnection: async (name?: string): Promise<Connection> => {
            const effectiveName = name ?? job.defaultConnectionName ?? "duckdb";
            const cached = proxies.get(effectiveName);
            if (cached) return cached as unknown as Connection;
            let pending = inflight.get(effectiveName);
            if (!pending) {
               pending = (async () => {
                  const baseline = baselineOf(job);
                  const response = await callMain<ConnectionMetadataResponse>(
                     (requestId) => {
                        const req: ConnectionMetadataRequest = {
                           type: "connection-metadata",
                           requestId,
                           jobId: job.requestId,
                           connectionName: effectiveName,
                        };
                        port.postMessage(req);
                     },
                  ).catch((error: unknown) => {
                     // A connection a published version's record holds tables
                     // on, gone from the environment (a lost managed
                     // destination): its tables are answered from the record,
                     // each lost, so only what reads them is refused.
                     if (
                        !baseline ||
                        !recordsConnection(baseline, effectiveName)
                     ) {
                        throw error;
                     }
                     return lostConnectionResponse(effectiveName, error);
                  });
                  const proxy = recordConnectionType(
                     new ProxyConnection(
                        response.metadata,
                        job.requestId,
                        job.environmentName,
                        refresh,
                        baseline,
                        "lost" in response
                           ? (response as { lost: string }).lost
                           : undefined,
                     ),
                     response.metadata.connectionType,
                     {
                        ...(response.metadata.managedSchemas
                           ? {
                                managed: true,
                                schemas: new Set(
                                   response.metadata.managedSchemas,
                                ),
                             }
                           : {}),
                        remoteType: response.metadata.remoteConnectionType,
                     },
                  );
                  proxies.set(effectiveName, proxy);
                  inflight.delete(effectiveName);
                  return proxy;
               })();
               inflight.set(effectiveName, pending);
            }
            return (await pending) as unknown as Connection;
         },
      }),
   );
   return config;
}

// ──────────────────────────────────────────────────────────────────────
// Filesystem helpers
// ──────────────────────────────────────────────────────────────────────

/** The install location the server recorded for the package, if any. */
async function readInstallRecord(
   packagePath: string,
): Promise<string | undefined> {
   try {
      const raw = await fs.promises.readFile(
         installRecordPath(
            path.dirname(packagePath),
            path.basename(packagePath),
         ),
         "utf8",
      );
      const record: unknown = JSON.parse(raw);
      const location =
         typeof record === "object" && record !== null
            ? (record as { location?: unknown }).location
            : undefined;
      return typeof location === "string" && location !== ""
         ? location
         : undefined;
   } catch {
      return undefined;
   }
}

/**
 * Which declared `explores` entries are reports, read from each file's text
 * before the compile because the manifest is resolved first. Never throws.
 */
async function declaredReportPaths(
   packagePath: string,
   declared: unknown,
   modelPaths: readonly string[],
): Promise<Set<string>> {
   const reports = new Set<string>();
   if (!Array.isArray(declared)) return reports;
   const known = new Set(modelPaths);
   for (const entry of declared) {
      if (typeof entry !== "string") continue;
      const modelPath = normalizeModelPath(entry);
      if (!known.has(modelPath) || !isReportEligiblePath(modelPath)) continue;
      try {
         const text = await readPackageURL(
            packagePath,
            pathToFileURL(path.join(packagePath, modelPath)),
         );
         if (readReportTagOfText(text).status === "report")
            reports.add(modelPath);
      } catch {
         // Unreadable: not a report as far as the advice goes.
      }
   }
   return reports;
}

/**
 * Parse publisher.json. Takes `modelPaths` because a root `index.malloy`
 * supplies the discovery surface when `explores` is absent (see
 * {@link resolveExplores}).
 */
async function readPackageMetadata(
   packagePath: string,
   modelPaths: readonly string[],
   readWorkflows: LoadPackageRequest["readWorkflows"],
): Promise<{
   name?: string;
   description?: string;
   location?: string;
   explores?: string[];
   queryableSources?: "declared" | "all";
   manifestLocation?: string | null;
   materialization?: PackageMaterializationConfig | null;
   scope?: PackageScope;
   manifestWarnings?: string[];
   deprecatedManifestKeys?: DeprecatedManifestKey[];
   retrieval?: PackageRetrievalSettings;
   manifestFindings?: ApiPackageWarning[];
   workflowsRead?: WorkflowsRead;
   /** What the walk read that the source content sha covers; the sha itself waits for the compile. */
   walked?: Walked;
}> {
   const manifestPath = path.join(packagePath, PACKAGE_MANIFEST_NAME);
   // Inside the package only, and one answer for any manifest that cannot be
   // read (a link out of the package, a directory, no permission), naming
   // nothing it holds or where it leads.
   let contents: string;
   try {
      contents = await readPackageURL(packagePath, pathToFileURL(manifestPath));
   } catch (error) {
      // The package's own file it may not read keeps its errno for the
      // operator; a refusal (a link out, to anything or nothing) says nothing.
      if (!(error instanceof ImportOutsidePackageError)) throw error;
      throw new PackageManifestError(
         `${PACKAGE_MANIFEST_NAME} could not be read. It must be a readable ` +
            `file inside the package.`,
      );
   }
   let parsed: {
      name?: string;
      description?: string;
      location?: unknown;
      explores?: string[];
      queryableSources?: unknown;
      manifestLocation?: unknown;
      materialization?: unknown;
      scope?: unknown;
      queryMetadata?: unknown;
      retrieval?: unknown;
      agents?: unknown;
      skillSets?: unknown;
      workflows?: unknown;
   };
   try {
      parsed = JSON.parse(contents);
   } catch {
      // A PackageManifestError (424), not a bare SyntaxError the pool would
      // report as a worker outage. The parser's message quotes the text, so
      // it is not repeated.
      throw new PackageManifestError(
         `Invalid ${PACKAGE_MANIFEST_NAME}: it is not valid JSON. ` +
            `The package is not served until the file parses. Fix: make it ` +
            `valid JSON; a trailing comma or an unquoted key is the usual cause.`,
      );
   }
   if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
      throw new PackageManifestError(
         `Invalid ${PACKAGE_MANIFEST_NAME}: expected a JSON object, got ` +
            `${Array.isArray(parsed) ? "an array" : parsed === null ? "null" : `a ${typeof parsed}`}. ` +
            `Fix: { "name": "my-package" }.`,
      );
   }
   // Read before the compile, which answers the main thread's schema fetches
   // between awaits that a synchronous walk would stall.
   let workflowsRead: WorkflowsRead | undefined;
   let walked: Walked | undefined;
   if (readWorkflows) {
      const declaration = boundedDeclaration(parsed);
      const walk = readPackageWorkflows(
         packagePath,
         declaration.value,
         readWorkflows.bundledSkillNames,
      );
      workflowsRead = { walk: workflowsToWire(walk) };
      walked = {
         walk,
         ...(declaration.sha !== undefined && {
            declarationSha: declaration.sha,
         }),
      };
   }
   // Scope has two homes (canonical `materialization.scope`, deprecated root);
   // an invalid value or a conflict throws.
   const scope = resolvePackageScope(parsed.scope, parsed.materialization);
   // Query metadata migrates the other way (canonical root, deprecated
   // `materialization.queryMetadata`); a conflict only warns.
   const queryMetadata = resolvePackageQueryMetadata(
      parsed.queryMetadata,
      parsed.materialization,
   );
   // An explicit `explores`, or the `index.malloy` convention where the
   // manifest is silent; downstream cannot tell which, and should not.
   const explores = resolveExplores({
      declaredExplores: parsed.explores,
      declaredQueryableSources: parsed.queryableSources,
      modelPaths,
      reportPaths: await declaredReportPaths(
         packagePath,
         parsed.explores,
         modelPaths,
      ),
   });
   // A value of the winning home that is not a string fails the load.
   assertQueryMetadataStrings(queryMetadata.queryMetadata, queryMetadata.home);
   const manifestWarnings = [
      ...scope.warnings,
      ...queryMetadata.warnings,
      ...explores.warnings,
      // `retrieval` keys an earlier release read: the package loads, they do nothing.
      ...ignoredRetrievalWarnings(parsed.retrieval),
   ];
   return {
      name: parsed.name,
      description: parsed.description,
      // Only from the server's own record outside the package directory (see
      // Environment.writePackageManifest), never from package content: a
      // reload re-fetches from this value, so only the server may set it.
      location: await readInstallRecord(packagePath),
      explores: explores.explores,
      // Fail-safe: anything but an explicit "all" keeps the query boundary.
      queryableSources: parsed.queryableSources === "all" ? "all" : "declared",
      // URI of the control-plane build manifest; the main thread binds it.
      manifestLocation:
         typeof parsed.manifestLocation === "string"
            ? parsed.manifestLocation
            : null,
      // Persistence policy: `schedule`/`freshness` are for the control plane,
      // `queryMetadata` for this server.
      materialization: materializationWithQueryMetadata(
         parsePackageMaterialization(parsed.materialization),
         queryMetadata.queryMetadata,
      ),
      scope: scope.scope,
      manifestWarnings:
         manifestWarnings.length > 0 ? manifestWarnings : undefined,
      deprecatedManifestKeys: declaredDeprecatedManifestKeys(parsed),
      // Validated and read here so a bad key or unreadable prompt file fails
      // the load by name, and a prompt edit takes effect on reload.
      retrieval: await readPackageRetrieval(packagePath, parsed.retrieval),
      // Findings with a code, which a manifestWarning has none of.
      manifestFindings: agentsNotReadFindings(parsed),
      workflowsRead,
      walked,
   };
}

/**
 * Every file in the package, package-relative, sorted. `recursive-readdir`
 * yields libuv completion order, and this order becomes `listModels()` order,
 * so sorting keeps it stable across reloads and servers.
 */
async function listPackageFiles(packagePath: string): Promise<string[]> {
   const files = await listPackageTree(packagePath);
   return (
      files
         .map((full: string) =>
            path.relative(packagePath, full).replace(/\\/g, "/"),
         )
         // Codepoint order: localeCompare follows LANG/LC_ALL, which varies by server.
         .sort((a, b) => (a < b ? -1 : a > b ? 1 : 0))
   );
}

function filterModelPaths(allRelative: string[]): string[] {
   return allRelative.filter(
      (p) => p.endsWith(MODEL_FILE_SUFFIX) || p.endsWith(NOTEBOOK_FILE_SUFFIX),
   );
}

// `explores` is not validated here: the policy differs by context (reject at
// publish, warn at load), so it lives on the main thread
// (Package.getInvalidExplores). An unmatched entry simply lists nothing.

// ──────────────────────────────────────────────────────────────────────
// Model compile (the served shape and load checks are model_load_checks.ts)
// ──────────────────────────────────────────────────────────────────────

/**
 * Wrap a URLReader so the text it hands the compiler is kept, keyed by URL:
 * the only copy of the bytes the IR was built from (see
 * `SerializedModel.modelSourceText`). First read wins.
 */
function captureReadText(inner: {
   readURL: (url: URL) => Promise<string>;
   original?: (url: URL) => string | undefined;
}): {
   reader: { readURL: (url: URL) => Promise<string> };
   textFor: (url: URL) => string | undefined;
   /** Every `file:` text read so far, by absolute path. */
   fileTexts: () => Map<string, string>;
} {
   const texts = new Map<string, string>();
   return {
      reader: {
         readURL: async (url: URL): Promise<string> => {
            const contents = await inner.readURL(url);
            const key = url.toString();
            // The file's own text, never a rewrite of it.
            if (!texts.has(key)) {
               texts.set(key, inner.original?.(url) ?? contents);
            }
            return contents;
         },
      },
      textFor: (url: URL) => texts.get(url.toString()),
      fileTexts: () => {
         const byPath = new Map<string, string>();
         for (const [href, text] of texts) {
            if (href.startsWith("file:")) {
               byPath.set(fileURLToPath(href), text);
            }
         }
         return byPath;
      },
   };
}

/** `reader`, with `overlay`'s files (by URL) read in place of the ones it holds. */
function overlaidReader(
   reader: { readURL: (url: URL) => Promise<string> },
   overlay: ReadonlyMap<string, string>,
): { readURL: (url: URL) => Promise<string> } {
   return {
      readURL: (url: URL) => {
         const text = overlay.get(url.href) ?? overlay.get(url.toString());
         return text !== undefined
            ? Promise.resolve(text)
            : reader.readURL(url);
      },
   };
}

/** A Runtime for the job: its connections and its build manifest. */
function jobRuntime(
   job: LoadPackageRequest,
   malloyConfig: MalloyConfig,
   urlReader: { readURL: (url: URL) => Promise<string> },
   cacheManager?: CacheManager,
): Runtime {
   return new Runtime({
      urlReader,
      config: malloyConfig,
      cacheManager,
      buildManifest:
         job.buildManifest !== undefined && job.buildManifest !== null
            ? {
                 entries: job.buildManifest as Record<
                    string,
                    BuildManifestEntry
                 >,
                 strict: false,
              }
            : undefined,
   });
}

function buildRuntimeForModel(
   job: LoadPackageRequest,
   malloyConfig: MalloyConfig,
): {
   runtime: Runtime;
   urlReader: HackyDataStylesAccumulator;
   textFor: (url: URL) => string | undefined;
   fileTexts: () => Map<string, string>;
} {
   const { reader, textFor, fileTexts } = captureReadText(
      makeWorkerUrlReader(job),
   );
   const urlReader = new HackyDataStylesAccumulator(reader);
   const runtime = jobRuntime(job, malloyConfig, urlReader);
   return { runtime, urlReader, textFor, fileTexts };
}

/**
 * A `.malloy` model's Runtime over the load's shared files and model cache
 * (see job_files.ts).
 */
function sharedRuntimeForModel(
   job: LoadPackageRequest,
   malloyConfig: MalloyConfig,
   files: JobFiles,
   modelURL: URL,
): {
   runtime: Runtime;
   textFor: (url: URL) => string | undefined;
   compiledTextFor: (url: URL) => string | undefined;
   fileTexts: (dependencies: unknown) => Map<string, string>;
} {
   const runtime = jobRuntime(
      job,
      malloyConfig,
      files.reader,
      new ModelCacheView(files, modelURL.toString()),
   );
   return {
      runtime,
      textFor: (url: URL) => files.texts.get(url.toString()),
      compiledTextFor: (url: URL) => files.compiledTexts.get(url.toString()),
      fileTexts: (dependencies: unknown) =>
         modelFileTexts(files, modelURL.toString(), dependencies),
   };
}

/**
 * Per-load state for the work done on the main thread's behalf (build plan,
 * render-tag results, entities). Each model's share runs right after its
 * compile, so no compiled model is held past it.
 */
interface LoadContext {
   /**
    * Past this (a `performance.now()` time) the work is left to the main
    * thread; see LoadPackageRequest.mainThreadWorkBudgetMs.
    */
   softDeadline: number;
   /** Each `.malloy` model's plan parts, when the request asked for a plan. */
   planParts?: Map<string, BuildPlanParts>;
   /**
    * What the models' plan collection found, returned with the plan; dropped
    * when the plan is left to the main thread, which derives it again.
    */
   planDiagnostics?: PlanDiagnostic[];
   /** How many of {@link planDiagnostics} were sent as collected. */
   planDiagnosticsSent?: number;
   /**
    * The companions of cross-file parents' files, compiled once for the
    * package's plan and shared by every model it collects.
    */
   crossFileCompanions?: CrossFileCompanions;
   /** Each model's position in the package's model order. */
   modelOrder: Map<string, number>;
   /** A model failed in a load that wants a plan, which fails anyway; stop the work. */
   failed: boolean;
   /** The files a tolerant load refused whole, by `urlKey`: left out of the plan. */
   refusedFiles: Set<string>;
   /**
    * The first model, in model order, whose plan parts could not be
    * collected. Earlier models keep collecting so the reported failure is the
    * one the main thread's model-by-model derivation would report.
    */
   planError?: { order: number; message: string };
   /** When the first model's plan collection started. */
   planStart?: number;
   /** A model reached its plan parts past the soft deadline; the main thread derives the plan. */
   planLeftToMainThread: boolean;
   /**
    * Plan entities with the boundary's descents taken provisionally: the
    * manifest declares a query boundary (see `BoundaryDescents`).
    */
   provisionalEntities: boolean;
}

async function compileMalloyModel(
   job: LoadPackageRequest,
   malloyConfig: MalloyConfig,
   modelPath: string,
   load: LoadContext,
   files: JobFiles,
): Promise<SerializedModel> {
   const compileStart = performance.now();
   const fullPath = path.join(job.packagePath, modelPath);
   // Not a `file://` template, which parses host=`D:` on Windows.
   const modelURL = pathToFileURL(fullPath);
   const importBaseURL = new URL(".", modelURL);

   const shared = sharedRuntimeForModel(job, malloyConfig, files, modelURL);
   const { textFor, compiledTextFor, fileTexts } = shared;
   const runtime = shared.runtime;
   const mm = runtime.loadModel(modelURL, { importBaseURL });
   const compiled = await mm.getModel();
   const modelDef = compiled._modelDef;

   const { sources, queries, filterMap, givens, sourceInfos, warnings } =
      await extractCheckedModel(mm, compiled);

   const compileDurationMs = performance.now() - compileStart;
   const { renderTagResults, renderTagResultsDigest } =
      await prepareForMainThread(job, malloyConfig, load, {
         modelPath,
         materializer: mm,
         model: compiled,
         runtime,
         importBaseURL,
         queries,
         sources,
      });
   const entities = await planEntitiesForMainThread(job, malloyConfig, load, {
      relativePath: modelPath,
      absolutePath: fullPath,
      model: compiled,
      texts: fileTexts(modelDef.dependencies),
   });

   return {
      modelPath,
      modelType: "model",
      modelDef,
      modelInfo: modelInfoOf(modelDef),
      sourceInfos,
      // `sources`/`queries` ship complete (authorize + filter enforcement and
      // join resolution read the full set); the Model's discovery accessors
      // filter them down to the export closure (`modelDef.exports`) to match
      // `modelInfo`/`sourceInfos`.
      sources,
      queries,
      filterMap: Array.from(filterMap.entries()),
      givens,
      // The bytes this compile read, so a consumer slicing a
      // DocumentLocation out of them is cutting the same snapshot the
      // coordinates were computed against. See SerializedModel.
      modelSourceText: textFor(modelURL),
      modelCompiledText: compiledTextFor(modelURL),
      dataStyles: dataStylesForModel(
         files,
         modelURL.toString(),
         modelDef.dependencies,
      ),
      compileDurationMs,
      problems: job.collectProblems ? compiled.problems : undefined,
      gateWarnings: warnings.length > 0 ? warnings : undefined,
      renderTagResults,
      renderTagResultsDigest,
      entities,
      governsAccess: governsAccess(modelDef),
      annotationFindings: [...modelAnnotationFindings(modelDef)],
      authorSql: authorSqlInventory(modelDef),
   };
}

/**
 * Plan one compiled model's entities for the main thread, which then only
 * resolves the plan against the package's query route. Before the soft
 * deadline only, like the rest of the work done for the main thread: past it,
 * the main thread plans the model itself. Never throws (a failed plan says so).
 */
async function planEntitiesForMainThread(
   job: LoadPackageRequest,
   malloyConfig: MalloyConfig,
   load: LoadContext,
   file: {
      relativePath: string;
      absolutePath: string;
      model: Awaited<ReturnType<ModelMaterializer["getModel"]>>;
      /** Every file the compile read, by absolute path. */
      texts: Map<string, string>;
   },
): Promise<ModelEntitiesPlan | undefined> {
   if (!job.withEntities || load.failed) return undefined;
   if (performance.now() >= load.softDeadline) return undefined;
   // The text the model compiled from, as the main thread would read it.
   let text = file.texts.get(file.absolutePath);
   if (text === undefined) {
      try {
         text = await readPackageURL(
            job.packagePath,
            pathToFileURL(file.absolutePath),
         );
      } catch {
         return undefined;
      }
      file.texts.set(file.absolutePath, text);
   }
   return planModelFileEntities(
      {
         relativePath: file.relativePath,
         absolutePath: file.absolutePath,
         model: file.model,
         text,
      },
      {
         packageRoot: job.packagePath,
         connections: malloyConfig.connections,
         provisional: load.provisionalEntities,
         texts: file.texts,
      },
   );
}

/**
 * A field's `reference_id` in a result's annotation text, as JSON quotes it:
 * a UUID Malloy draws afresh on every compile, an identity for drilling and
 * not part of any tag the check reads.
 */
const REFERENCE_ID = /reference_id = \\"[0-9a-f-]{36}\\"/g;

/**
 * The digest of every render-tag target's prepared result, labels included:
 * the whole input of the main thread's tag check bar the validator itself, so
 * equal digests mean equal findings (SerializedModel.renderTagResultsDigest).
 * Each compile's fresh `reference_id`s are blanked first, or no two loads of
 * one model would agree. `JSON.stringify` drops an undefined property and
 * writes NaN as null, so results differing only there share a digest; a
 * `Malloy.Result` is plain JSON-shaped data, where neither carries meaning.
 * Undefined when a result cannot be serialized.
 */
function digestRenderTagResults(
   results: { label: string; result?: Malloy.Result }[],
): string | undefined {
   try {
      const json = JSON.stringify(results).replace(
         REFERENCE_ID,
         'reference_id = \\"\\"',
      );
      return createHash("sha256").update(json).digest("hex");
   } catch {
      return undefined;
   }
}

/**
 * Do one compiled model's share of the main thread's work: render-tag
 * results, then build-plan parts. Past the soft deadline (checked before each
 * target and before the parts) the rest is left to the main thread, so a slow
 * package loads rather than hitting the job limit. Never throws: a failure
 * fails at most the plan.
 */
async function prepareForMainThread(
   job: LoadPackageRequest,
   malloyConfig: MalloyConfig,
   load: LoadContext,
   model: {
      modelPath: string;
      materializer: ModelMaterializer;
      model: Awaited<ReturnType<ModelMaterializer["getModel"]>>;
      runtime: Runtime;
      importBaseURL: URL;
      queries: Parameters<typeof renderTagTargets>[0];
      sources: Parameters<typeof renderTagTargets>[1];
   },
): Promise<{
   renderTagResults?: { label: string; result?: Malloy.Result }[];
   renderTagResultsDigest?: string;
}> {
   if (load.failed) return {};
   const pastDeadline = (): boolean => performance.now() >= load.softDeadline;
   const { modelPath, materializer, importBaseURL } = model;

   // On the main thread these prepares would block the event loop (see
   // SerializedModel.renderTagResults).
   const renderTagResults: { label: string; result?: Malloy.Result }[] = [];
   const targets = renderTagTargets(model.queries, model.sources);
   // Build the shared QueryModel once, as Model.ensureSharedQueryModel does:
   // Malloy reuses it only once it exists, otherwise each prepare builds one.
   if (targets.length > 0 && !load.failed && !pastDeadline()) {
      try {
         void model.model.queryModel;
      } catch {
         // The prepares below build their own.
      }
   }
   for (const target of targets) {
      if (load.failed || pastDeadline()) break;
      try {
         const prepared = await materializer
            .loadQuery(target.queryString)
            .getPreparedResult();
         // Without its SQL: the tag check never reads it, and it is about
         // half of each result's size.
         const { sql: _sql, ...result } = prepared.toStableResult();
         renderTagResults.push({
            label: target.label,
            result: result as Malloy.Result,
         });
      } catch {
         // A view or query that fails to prepare is reported by the normal
         // compile path; the render-tag check skips it.
         renderTagResults.push({ label: target.label });
      }
   }

   const renderTagResultsDigest =
      renderTagResults.length === targets.length
         ? digestRenderTagResults(renderTagResults)
         : undefined;

   const order = load.modelOrder.get(modelPath) ?? 0;
   let wantsPlan =
      load.planParts !== undefined &&
      !load.failed &&
      !load.planLeftToMainThread &&
      !(load.planError && load.planError.order < order);
   if (wantsPlan && pastDeadline()) {
      load.planLeftToMainThread = true;
      wantsPlan = false;
   }

   // The runtime the companion compiles in: the model's own, reading the
   // synthesized model's text from the overlay.
   const companionRuntime: SynthesizedRuntimeFactory = async (overlay) => ({
      runtime: jobRuntime(
         job,
         malloyConfig,
         overlaidReader(makeWorkerUrlReader(job), overlay),
      ),
      importBaseURL,
   });
   // Rechecked, since another model may have left the plan to the main
   // thread meanwhile.
   if (wantsPlan && load.planLeftToMainThread) {
      wantsPlan = false;
   }
   if (wantsPlan && (load.failed || pastDeadline())) {
      // The deadline passed while the render-tag results were prepared.
      load.planLeftToMainThread = true;
   } else if (wantsPlan) {
      load.planStart ??= performance.now();
      try {
         const parts = emptyBuildPlanParts();
         await collectPlanDiagnostics((load.planDiagnostics ??= []), () =>
            collectModelBuildPlan(
               parts,
               modelPlanArgs(
                  {
                     modelPath,
                     packagePath: job.packagePath,
                     materializer,
                     malloyModel: model.model,
                     runtime: model.runtime,
                     getRuntime: companionRuntime,
                  },
                  // A load has no bind, so it has no bound inputs: what an
                  // absent one means is the plan's (`BuildPlanPackage`).
                  {},
                  {
                     crossFileCompanions: (load.crossFileCompanions ??=
                        newCrossFileCompanions()),
                  },
               ),
            ),
         );
         load.planParts?.set(modelPath, parts);
      } catch (error) {
         if (!load.planError || order < load.planError.order) {
            load.planError = {
               order,
               message: `${modelPath}: ${errMessage(error)}`,
            };
         }
      } finally {
         sendPlanFindings(job.requestId, load);
      }
   }

   return { renderTagResults, renderTagResultsDigest };
}

async function compileNotebookModel(
   job: LoadPackageRequest,
   malloyConfig: MalloyConfig,
   modelPath: string,
   files: JobFiles,
): Promise<SerializedModel> {
   const compileStart = performance.now();
   const fullPath = path.join(job.packagePath, modelPath);
   const modelURL = pathToFileURL(fullPath);
   const importBaseURL = new URL(".", modelURL);

   const { runtime, urlReader } = buildRuntimeForModel(job, malloyConfig);
   const fileContents = await readPackageURL(job.packagePath, modelURL);
   files.notebookShas.set(
      urlKey(modelURL.href),
      createHash("sha256").update(fileContents).digest("hex"),
   );
   const { materializer, cells } = await compileNotebookCells(
      runtime,
      importBaseURL,
      parseMalloynb(fileContents, modelPath).statements,
   );
   const notebookCells: SerializedNotebookCell[] = cells.map((cell) =>
      cell.type === "markdown"
         ? cell
         : {
              type: "code",
              text: cell.text,
              ...(cell.line !== undefined ? { line: cell.line } : {}),
              cellModelDef: cell.modelDef,
              cellQueryDef: cell.query?.queryDef,
              newSources: cell.newSources,
              queryInfo: cell.queryInfo,
           },
   );

   // An all-markdown notebook has no model.
   const compiled = await materializer?.getModel();
   const checked =
      materializer && compiled
         ? await extractCheckedModel(materializer, compiled)
         : undefined;
   const modelDef = compiled?._modelDef;
   return {
      modelPath,
      modelType: "notebook",
      modelDef,
      modelInfo: modelDef ? modelInfoOf(modelDef) : undefined,
      sourceInfos: checked?.sourceInfos,
      sources: checked?.sources,
      queries: checked?.queries,
      filterMap: checked ? Array.from(checked.filterMap.entries()) : undefined,
      givens: checked?.givens,
      notebookCells,
      dataStyles: urlReader.getHackyAccumulatedDataStyles(),
      compileDurationMs: performance.now() - compileStart,
      problems: job.collectProblems ? compiled?.problems : undefined,
      gateWarnings:
         checked && checked.warnings.length > 0 ? checked.warnings : undefined,
      governsAccess: modelDef ? governsAccess(modelDef) : undefined,
      annotationFindings: modelDef
         ? [...modelAnnotationFindings(modelDef, { notebook: true })]
         : undefined,
      authorSql: modelDef ? authorSqlInventory(modelDef) : undefined,
   };
}

/** Whether the job compiles `modelPath` from text it carries, not the disk. */
function heldInMemory(job: LoadPackageRequest, modelPath: string): boolean {
   return (
      job.replacement?.modelPath === modelPath ||
      (job.overlay ?? []).some((file) => file.modelPath === modelPath)
   );
}

async function compileOneModel(
   job: LoadPackageRequest,
   malloyConfig: MalloyConfig,
   modelPath: string,
   load: LoadContext,
   files: JobFiles,
): Promise<SerializedModel> {
   try {
      // A model or notebook file that is itself a link out of the package is
      // refused before it is read, as an import out of it is. Text held in
      // memory (a dry run's replacement or overlay) is not on disk to check.
      if (!heldInMemory(job, modelPath)) {
         await confinedPackagePath(
            job.packagePath,
            pathToFileURL(path.join(job.packagePath, modelPath)),
         );
      }
      if (modelPath.endsWith(MODEL_FILE_SUFFIX)) {
         const compiled = await compileMalloyModel(
            job,
            malloyConfig,
            modelPath,
            load,
            files,
         );
         return job.tolerant?.columnRecord
            ? withDriftRefusals(job, modelPath, compiled)
            : compiled;
      }
      if (modelPath.endsWith(NOTEBOOK_FILE_SUFFIX)) {
         const notebook = await compileNotebookModel(
            job,
            malloyConfig,
            modelPath,
            files,
         );
         return job.tolerant?.columnRecord
            ? withDriftRefusals(job, modelPath, notebook)
            : notebook;
      }
      return {
         modelPath,
         modelType: "model",
         compilationError: {
            name: "Error",
            message: `Unknown model file suffix: ${modelPath}`,
         },
      };
   } catch (error) {
      if (job.tolerant) {
         return refuseWholeFile(
            job,
            malloyConfig,
            modelPath,
            load,
            files,
            error,
         );
      }
      // That load fails anyway; stop the remaining main-thread work.
      if (job.computeBuildPlan) load.failed = true;
      return failedModel(
         modelPath,
         await explainedError(error, malloyConfig, files),
      );
   }
}

/**
 * A compile failure as it crosses to the main thread, classified before
 * serializing (the check reads the stack), so it crosses as a compile
 * problem rather than an outage.
 */
async function explainedError(
   error: unknown,
   malloyConfig: MalloyConfig,
   files: JobFiles,
): Promise<unknown> {
   return error instanceof ImportOutsidePackageError
      ? importOutsidePackageProblem()
      : (translatorMalloyError(error) ??
           (await explainUnresolvedTables(
              error,
              (name) => malloyConfig.connections.lookupConnection(name),
              (url) => files.texts.get(url) ?? files.texts.get(urlKey(url)),
           )));
}

function failedModel(
   modelPath: string,
   error: unknown,
   refused?: SerializedModel["refused"],
): SerializedModel {
   return {
      modelPath,
      modelType: modelPath.endsWith(NOTEBOOK_FILE_SUFFIX)
         ? "notebook"
         : "model",
      compilationError: serializeError(error),
      ...(refused ? { refused } : {}),
   };
}

/**
 * A compiled model of a published version, with the definitions it declares
 * that a drifted table or column refuses (service/column_record.ts,
 * `driftRefusals`). They stay compiled: a query that reaches one is refused
 * when it runs, after its gates are decided as for the healthy version.
 */
function withDriftRefusals(
   job: LoadPackageRequest,
   modelPath: string,
   compiled: SerializedModel,
): SerializedModel {
   if (compiled.modelType === "notebook") {
      return withNotebookDriftRefusal(job, modelPath, compiled);
   }
   if (!compiled.modelDef) return compiled;
   const drift = driftOf(job.requestId);
   const refusals = driftRefusals(modelPath, compiled.modelDef, {
      ...drift,
      collation: new Set(job.tolerant?.collationChanged ?? []),
   });
   if (refusals.length === 0) return compiled;
   const contents =
      (
         compiled.modelDef as {
            contents?: Record<string, { sourceID?: unknown }>;
         }
      ).contents ?? {};
   for (const r of refusals) {
      const id = contents[r.name]?.sourceID;
      const declared = (contents[r.name] as { location?: DeclaredAt })
         ?.location;
      if (typeof id === "string" && declared) drift.refusedAt.set(id, declared);
      if (typeof id === "string") {
         drift.refusedIDs.set(id, {
            reason: r.code,
            message: `What ${r.keyword} ${r.name} declares is not built here: the ${r.keyword} was refused when this version loaded (${r.code}).`,
         });
      }
   }
   const exports = (compiled.modelDef as { exports?: unknown }).exports;
   const exported = (name: string) =>
      !Array.isArray(exports) || exports.length === 0 || exports.includes(name);
   return {
      ...compiled,
      refused: refusals.map((r) => ({
         scope: "source" as const,
         code: r.code,
         names: [r.name],
         keyword: r.keyword,
         ...(r.at ? { line: r.at.line, character: r.at.character } : {}),
         ...(r.connection !== undefined ? { connection: r.connection } : {}),
         ...(r.table !== undefined ? { table: r.table } : {}),
         ...(r.column !== undefined ? { tableColumn: r.column } : {}),
         ...(r.dependsOn !== undefined ? { dependsOn: r.dependsOn } : {}),
         ...(r.via !== undefined ? { via: r.via } : {}),
         exported: exported(r.name),
      })),
   };
}

/**
 * A notebook that declares a definition drift refuses, or reaches one it
 * imports: refused whole (`scope: model`), under its own refusal's code, else
 * `load-import-refused`. Its model (or its last code cell's) holds every
 * definition.
 */
function withNotebookDriftRefusal(
   job: LoadPackageRequest,
   modelPath: string,
   notebook: SerializedModel,
): SerializedModel {
   const modelDef =
      notebook.modelDef ??
      [...(notebook.notebookCells ?? [])]
         .reverse()
         .find((cell) => cell.cellModelDef !== undefined)?.cellModelDef;
   if (!modelDef) return notebook;
   const drift = driftOf(job.requestId);
   const own = driftRefusals(modelPath, modelDef, {
      ...drift,
      collation: new Set(job.tolerant?.collationChanged ?? []),
   })[0];
   const contents =
      (modelDef as { contents?: Record<string, { sourceID?: unknown }> })
         .contents ?? {};
   const imported = Object.values(contents).some(
      (def) =>
         typeof def?.sourceID === "string" &&
         drift.refusedIDs.has(def.sourceID),
   );
   if (!own && !imported) return notebook;
   return {
      ...notebook,
      refused: [
         {
            scope: "model",
            code: own?.code ?? "load-import-refused",
            names: [],
            ...(own?.connection !== undefined
               ? { connection: own.connection }
               : {}),
            ...(own?.table !== undefined ? { table: own.table } : {}),
            ...(own?.column !== undefined ? { tableColumn: own.column } : {}),
         },
      ],
   };
}

/**
 * A tolerant load's answer to a model file whose own text does not compile:
 * refused whole (a drifted table never fails a published version's
 * compile), and left out of the build plan rather than failing it.
 */
async function refuseWholeFile(
   job: LoadPackageRequest,
   malloyConfig: MalloyConfig,
   modelPath: string,
   load: LoadContext,
   files: JobFiles,
   error: unknown,
): Promise<SerializedModel> {
   const modelURL = pathToFileURL(path.join(job.packagePath, modelPath));
   const part = wholeFileRefusal(
      modelURL.toString(),
      translatorMalloyError(error) ?? error,
      load.refusedFiles,
      urlKey,
   );
   load.refusedFiles.add(urlKey(modelURL.toString()));
   return failedModel(
      modelPath,
      await explainedError(error, malloyConfig, files),
      [part],
   );
}

// ──────────────────────────────────────────────────────────────────────
// The actual load-package job
// ──────────────────────────────────────────────────────────────────────

async function loadPackage(
   job: LoadPackageRequest,
): Promise<LoadPackageResult> {
   const loadStart = performance.now();

   // Listed BEFORE the manifest read, which needs to know whether a root
   // index.malloy exists. Both are excluded from the compile timing.
   const allFiles = await listPackageFiles(job.packagePath);
   const modelPaths = filterModelPaths(allFiles);

   // Resolved against the ON-DISK tree, before the replacement: a /compile
   // preview proposing an index.malloy must not re-curate the package.
   const { walked, ...packageMetadata } = await readPackageMetadata(
      job.packagePath,
      modelPaths,
      job.readWorkflows,
   );
   const refresh: SchemaRefresh | undefined =
      job.refreshTimestamp !== undefined
         ? { timestamp: job.refreshTimestamp, refetched: new Set() }
         : undefined;
   const malloyConfig = buildWorkerMalloyConfig(job, refresh);

   const replacementMatchedExisting = job.replacement
      ? modelPaths.includes(job.replacement.modelPath)
      : undefined;
   if (job.replacement && !replacementMatchedExisting) {
      modelPaths.push(job.replacement.modelPath);
   }
   // An overlaid file new to the package compiles too.
   for (const file of job.overlay ?? []) {
      if (!modelPaths.includes(file.modelPath)) modelPaths.push(file.modelPath);
   }

   // The compile region starts here; schema-fetch accounting begins at the
   // same boundary so `compileDurationMs = compileRegion - schemaFetchWait`
   // holds exactly.
   const compileRegionStart = performance.now();
   const schemaCacheHitsAtStart = schemaCache.hits;
   schemaWait.begin(job.requestId);
   const load: LoadContext = {
      softDeadline: loadStart + job.mainThreadWorkBudgetMs,
      planParts: job.computeBuildPlan
         ? new Map<string, BuildPlanParts>()
         : undefined,
      modelOrder: new Map(modelPaths.map((modelPath, i) => [modelPath, i])),
      failed: false,
      refusedFiles: new Set<string>(),
      planLeftToMainThread: false,
      provisionalEntities: queryBoundaryActive(packageMetadata),
   };
   const files = jobFiles(makeWorkerUrlReader(job));
   const { waitsOn } = await compileOrder(
      job.packagePath,
      modelPaths,
      files.reader,
      files.imported,
   );
   // Each model starts once the package files it imports have compiled, so
   // their translations are in the cache; the rest overlaps as it used to.
   // compileOneModel reports a failure in-band, so a failed import still lets
   // its importers start.
   const compiles = new Map<string, Promise<SerializedModel>>();
   const compile = (modelPath: string): Promise<SerializedModel> => {
      let started = compiles.get(modelPath);
      if (!started) {
         // A tolerant load's notebook reads the package files as refusal
         // left them, so it starts once every `.malloy` file has settled.
         const waits =
            job.tolerant && modelPath.endsWith(NOTEBOOK_FILE_SUFFIX)
               ? modelPaths.filter((m) => m.endsWith(MODEL_FILE_SUFFIX))
               : (waitsOn.get(modelPath) ?? []);
         started = Promise.allSettled(waits.map(compile)).then(() =>
            compileOneModel(job, malloyConfig, modelPath, load, files),
         );
         compiles.set(modelPath, started);
      }
      return started;
   };
   // In the package's model order, as the main thread reads them.
   const models = await Promise.all(modelPaths.map(compile));

   const compileEnd = performance.now();
   const schemaFetchDurationMs = schemaWait.waitMs;
   const schemaFetchCount = schemaWait.fetches;
   const schemaCacheHits = schemaCache.hits - schemaCacheHitsAtStart;
   // Only a published version's tables are named per version.
   const versionScoped =
      !!job.publishedVersion && packageMetadata.scope === "version";
   const buildPlan = await finishWorkerBuildPlan(
      malloyConfig,
      modelPaths.filter(
         (modelPath) =>
            !models.some(
               (m) =>
                  m.modelPath === modelPath &&
                  m.refused?.some((part) => part.scope === "model"),
            ),
      ),
      load,
      packageMetadata.materialization ?? null,
      versionScoped,
      job.requestId,
      job.planProxiesAsHost === true,
      job.extractReaderStored ?? [],
   );
   const timings = {
      // Clamped: rounding can nudge it slightly negative.
      compileDurationMs: Math.max(
         0,
         compileEnd - compileRegionStart - schemaFetchDurationMs,
      ),
      schemaFetchDurationMs,
      schemaFetchCount,
      schemaCacheHits,
      translationsStored: files.stats.stored,
      translationsReused: files.stats.reused,
   };
   const refused = workerLoadRefusal(job, models, buildPlan, versionScoped);
   if (refused) {
      return {
         type: "load-package-result",
         requestId: job.requestId,
         protocolVersion: PACKAGE_LOAD_PROTOCOL_VERSION,
         packageMetadata,
         models: [],
         loadDurationMs: performance.now() - loadStart,
         timings,
         buildPlan,
         refused,
      };
   }
   const indexReach = workerIndexReach(job.packagePath, models, buildPlan);
   const loadEnd = performance.now();
   const fileDigests = fileTextDigests(files);
   return {
      type: "load-package-result",
      requestId: job.requestId,
      protocolVersion: PACKAGE_LOAD_PROTOCOL_VERSION,
      packageMetadata,
      models,
      ...wireDriftOf(job.requestId),
      replacementMatchedExisting,
      ...(refresh ? { refreshedSchemaKeys: [...refresh.refetched] } : {}),
      fileDigests,
      notebookDigests: Object.fromEntries(files.notebookShas),
      ...(walked
         ? {
              sourceContentSha: servedContentSha(
                 job.packagePath,
                 models,
                 fileDigests,
                 files.notebookShas,
                 walked,
              ),
           }
         : {}),
      loadDurationMs: loadEnd - loadStart,
      timings,
      buildPlan,
      ...(indexReach ? { indexReach } : {}),
   };
}

/**
 * The reach of each source an `#(index)` dimension of this load's entities
 * plans is on, walked here so the main thread only matches and renders it
 * (`LoadPackageResult.indexReach`), against the plan this load derived
 * (none: no digest, and not known to store nothing). Undefined when no
 * model planned an indexed dimension. Never throws: a reach that could not
 * be read is unknown, and a failure here leaves the walk to the main thread.
 */
function workerIndexReach(
   packagePath: string,
   models: readonly SerializedModel[],
   buildPlan: WorkerBuildPlan | undefined,
): WorkerIndexReach | undefined {
   try {
      const indexed: { modelPath: string; sourceName: string }[] = [];
      for (const model of models) {
         const plan = model.entities;
         if (plan?.status !== "planned") continue;
         for (const { entity } of plan.entities) {
            if (!entity.dim_index_fingerprint) continue;
            indexed.push({
               modelPath: plan.relativePath,
               sourceName: entity.source ?? "",
            });
         }
      }
      if (indexed.length === 0) return undefined;
      const packagePlan = buildPlan?.ok ? buildPlan.packagePlan : undefined;
      const modelDefs = new Map(
         models.map((m) => [m.modelPath, m.modelDef as ModelDef | undefined]),
      );
      const modelDefOf = (modelPath: string) => modelDefs.get(modelPath);
      const connectionDigests = packagePlan?.connectionDigests ?? {};
      const storesNothing = packagePlan
         ? planStoresNothing(
              true,
              packagePlan.plan,
              packagePlan.buildConnectionNames,
              Object.fromEntries(
                 Object.entries(packagePlan.tables)
                    .filter(([, table]) => "rollup" in table && table.rollup)
                    .map(([sourceID]) => [sourceID, null]),
              ),
           )
         : false;
      return {
         connectionDigests,
         storesNothing,
         roots: computeRootReaches(indexed, {
            modelDefOf,
            connectionDigests,
            declaredSource: (sourceID) =>
               declaredSourceIn(packagePath, sourceID, modelDefOf),
            storesNothing,
         }),
      };
   } catch {
      return undefined;
   }
}

/**
 * Send the plan findings collected since the last send
 * ({@link WorkerPlanFindingsMessage}), so a job that times out after a
 * model's plan was collected keeps what that model's plan found.
 */
function sendPlanFindings(jobId: string, load: LoadContext): void {
   const found = load.planDiagnostics ?? [];
   const sent = load.planDiagnosticsSent ?? 0;
   if (found.length <= sent) return;
   const msg: WorkerPlanFindingsMessage = {
      type: "plan-findings",
      jobId,
      diagnostics: found.slice(sent),
   };
   port.postMessage(msg);
   load.planDiagnosticsSent = found.length;
}

/**
 * Merge the models' plan parts, in model order, into the package build plan,
 * as `computePackageBuildPlan` does. Undefined when not asked for, when a
 * model failed, or when the plan was left to the main thread.
 */
async function finishWorkerBuildPlan(
   malloyConfig: MalloyConfig,
   modelPaths: string[],
   load: LoadContext,
   materializationConfig: WirePackageMaterialization | null,
   versionScoped: boolean,
   /** The job the main thread answers this load's requests for. */
   jobId: string,
   /** See LoadPackageRequest.planProxiesAsHost. */
   planProxiesAsHost: boolean,
   /** See LoadPackageRequest.extractReaderStored. */
   extractReaderStored: NonNullable<LoadPackageRequest["extractReaderStored"]>,
): Promise<WorkerBuildPlan | undefined> {
   if (!load.planParts || load.failed || load.planLeftToMainThread) {
      return undefined;
   }
   const start = performance.now();
   const eligibilityRefused: EligibilityRefusals = {};
   // The models' findings, then the tail's.
   const diagnostics = load.planDiagnostics ?? [];
   try {
      if (load.planError) throw new Error(load.planError.message);
      const parts = emptyBuildPlanParts();
      for (const modelPath of modelPaths) {
         if (!modelPath.endsWith(MODEL_FILE_SUFFIX)) continue;
         const own = load.planParts.get(modelPath);
         if (!own) throw new Error(`Model ${modelPath} did not compile`);
         mergeBuildPlanParts(parts, own);
      }
      const finished = await collectPlanDiagnostics(diagnostics, () =>
         // Before the refusal passes, so a table over a drift-refused
         // definition is refused for drift, never for its unread upstream.
         finishPackagePlan(withDriftRefused(parts, driftOf(jobId)), {
            getMalloyConnection: (name: string) =>
               malloyConfig.connections.lookupConnection(name),
            versionScoped,
            planProxiesAsHost,
            extractReaderStored,
            // Read on the main thread, which holds the connections; refetched
            // there under a refreshing load.
            readUpstreamSchemas: async (tables) =>
               (
                  await callMain<UpstreamSchemasResponse>((requestId) => {
                     const req: UpstreamSchemasRequest = {
                        type: "upstream-schemas",
                        requestId,
                        jobId,
                        tables,
                     };
                     port.postMessage(req);
                  })
               ).readings,
            // Read on the main thread too, each container once.
            readTargetContainers: async (containers) =>
               (
                  await callMain<TargetContainersResponse>((requestId) => {
                     const req: TargetContainersRequest = {
                        type: "target-containers",
                        requestId,
                        jobId,
                        containers,
                     };
                     port.postMessage(req);
                  })
               ).readings,
         }),
      );
      return {
         ok: true,
         packagePlan: collectPlanDiagnostics(diagnostics, () =>
            derivePackagePlan(
               withDriftRefused(finished, driftOf(jobId)),
               materializationConfig,
               eligibilityRefused,
            ),
         ),
         durationMs: performance.now() - (load.planStart ?? start),
         diagnostics,
      };
   } catch (error) {
      return {
         ok: false,
         error: errMessage(error),
         durationMs: performance.now() - (load.planStart ?? start),
         diagnostics,
         eligibilityRefused,
      };
   }
}

// ──────────────────────────────────────────────────────────────────────
// Message dispatcher
// ──────────────────────────────────────────────────────────────────────

let shuttingDown = false;
const inFlightJobs = new Set<string>();

port.on("message", (message: MainToWorkerMessage) => {
   if (message.type === "shutdown") {
      shuttingDown = true;
      maybeExit();
      return;
   }
   if (message.type === "load-package") {
      if (shuttingDown) {
         const errMsg: LoadPackageError = {
            type: "load-package-error",
            requestId: message.requestId,
            error: {
               name: "ShuttingDown",
               message: "Package-load worker is shutting down",
            },
         };
         port.postMessage(errMsg);
         return;
      }
      jobStarted(message.requestId);
      void runJob(message);
      return;
   }
   if (message.type === "compile-served-copy") {
      jobStarted(message.requestId);
      void runServedCopyJob(message);
      return;
   }
   if (message.type === "forget-schemas") {
      deferredForgets.forget(message.keys);
      return;
   }
   dispatchMainResponse(message);
});

/**
 * Compile one pass of a served copy (see CompileServedCopyRequest): the
 * package's model over the re-rooted files, as `packageFiles(...).loadModel`
 * compiles it on the main thread. Its failure is the result, in-band.
 */
async function compileServedCopy(
   job: CompileServedCopyRequest,
): Promise<CompileServedCopyResult> {
   const start = performance.now();
   const done = (
      outcome: Pick<CompileServedCopyResult, "modelDef" | "error">,
   ): CompileServedCopyResult => ({
      type: "compile-served-copy-result",
      requestId: job.requestId,
      protocolVersion: PACKAGE_LOAD_PROTOCOL_VERSION,
      ...outcome,
      compileDurationMs: performance.now() - start,
   });
   try {
      const files = new Map(job.files);
      const packageReader = makeWorkerUrlReader(job);
      const urlReader = new HackyDataStylesAccumulator({
         readURL: async (url: URL): Promise<string> =>
            files.get(overlayKey(url)) ?? packageReader.readURL(url),
      });
      const runtime = new Runtime({
         urlReader,
         config: buildWorkerMalloyConfig(job),
      });
      // Not a `file://` template, which parses host=`D:` on Windows.
      const modelURL = pathToFileURL(path.join(job.packagePath, job.modelPath));
      const virtualMap = job.virtualMap
         ? new Map(
              job.virtualMap.map(
                 ([connection, handles]) =>
                    [connection, new Map(handles)] as const,
              ),
           )
         : undefined;
      const model = await runtime
         .loadModel(modelURL, {
            importBaseURL: new URL(".", modelURL),
            ...(virtualMap ? { virtualMap } : {}),
         })
         .getModel();
      return done({ modelDef: model._modelDef });
   } catch (error) {
      return done({ error: serializeError(error) });
   }
}

async function runServedCopyJob(job: CompileServedCopyRequest): Promise<void> {
   const context: JobContext = {
      jobId: job.requestId,
      packagePath: job.packagePath,
   };
   try {
      port.postMessage(
         await jobContext.run(context, () => compileServedCopy(job)),
      );
   } catch (error) {
      // Answer the job in-band rather than leave it waiting for the job timeout.
      const result: CompileServedCopyResult = {
         type: "compile-served-copy-result",
         requestId: job.requestId,
         protocolVersion: PACKAGE_LOAD_PROTOCOL_VERSION,
         error: serializeError(error),
         compileDurationMs: 0,
      };
      port.postMessage(result);
   } finally {
      jobEnded(job.requestId);
   }
}

async function runJob(job: LoadPackageRequest): Promise<void> {
   const context: JobContext = {
      jobId: job.requestId,
      packagePath: job.packagePath,
   };
   try {
      const result = await jobContext.run(context, () => loadPackage(job));
      port.postMessage(result);
   } catch (error) {
      const errMsg: LoadPackageError = {
         type: "load-package-error",
         requestId: job.requestId,
         error: serializeError(error),
      };
      port.postMessage(errMsg);
   } finally {
      jobEnded(job.requestId);
      forgetDrift(job.requestId);
   }
}

function jobStarted(jobId: string): void {
   inFlightJobs.add(jobId);
   deferredForgets.jobStarted(jobId);
}

function jobEnded(jobId: string): void {
   inFlightJobs.delete(jobId);
   deferredForgets.jobEnded(jobId);
   maybeExit();
}

function maybeExit(): void {
   if (shuttingDown && inFlightJobs.size === 0 && pendingRpc.size === 0) {
      // A tick for the postMessage queue to flush before exit.
      setImmediate(() => process.exit(0));
   }
}

// The pool dispatches nothing to a new worker until this arrives.
port.postMessage({ type: "ready" });
