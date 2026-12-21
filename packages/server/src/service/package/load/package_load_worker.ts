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
import type { StoredAddressPort } from "../../materialization/domain/plan_input";
import { storedAddressFilesOf } from "../stored_address_files";
import { compileFacts } from "../../model/compile_facts";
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
import { parseMalloynb } from "../../deprecated/malloynb";
import { loadsModelPath } from "../../testing/test_files";
import {
   agentsNotReadFindings,
   declaredDeprecatedManifestKeys,
   type DeprecatedManifestKey,
} from "../../deprecated/manifest_keys";
import type { ApiPackageWarning } from "../../governance/classification";
import * as fs from "fs";
import * as path from "path";
import { AsyncLocalStorage } from "node:async_hooks";
import { parentPort, threadId, workerData } from "node:worker_threads";
import { fileURLToPath, pathToFileURL } from "url";

import {
   MODEL_FILE_SUFFIX,
   NOTEBOOK_FILE_SUFFIX,
   installRecordPath,
   normalizeModelPath,
} from "../../../constants";
import {
   isReportEligiblePath,
   readReportTagOfText,
} from "../../reports/report";
import { HackyDataStylesAccumulator } from "../../model/data_styles";
import { overlayKey } from "../../core/overlay_key";
import { ModelCompilationError, PackageManifestError } from "../../../errors";
import { deserializeError, serializeError } from "./error_wire";
import { workerLoadRefusal } from "./load_refusal";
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
import { translatorMalloyError } from "../../model/translator_error";
import { explainUnresolvedTables } from "../../model/unresolved_table_problem";
import { extractCheckedModel } from "../../model/model_load_checks";
import { modelInfoOf } from "../../model/model_info";
import { compileNotebookCells } from "../../model/model_notebook_cell";
import { boundedDeclaration } from "../../core/package_revision";
import {
   readPackageWorkflows,
   workflowsToWire,
} from "../../skills/package_workflows";
import { servedContentSha, type Walked } from "./served_content_sha";
import {
   PackageMaterializationConfig,
   PackageScope,
   materializationWithQueryMetadata,
   parsePackageMaterialization,
   refuseUnknownMaterializationKeys,
   queryBoundaryActive,
   assertQueryMetadataStrings,
   resolveExplores,
   resolvePackageQueryMetadata,
   readPackageManifest,
   resolvePackageScope,
} from "../../core/package_manifest";
import {
   type ModelEntitiesPlan,
   planModelFileEntities,
} from "../../entities/plan";
import {
   type PackageRetrievalSettings,
   ignoredRetrievalWarnings,
   readPackageRetrieval,
} from "../package_retrieval_settings";
import {
   confinedPackagePath,
   errMessage,
   ImportOutsidePackageError,
   importOutsidePackageProblem,
   listPackageTree,
   packageRelativePath,
   readPackageURL,
} from "../../../utils";
import {
   declaresExtract,
   hasSyntaxError,
   extractTextDigest,
   unboundExtractMessage,
} from "../../extracts/extract_scan";
import { RpcWaitAccountant } from "./rpc_wait_accountant";
import { acceptBundledExperimentalDialects } from "../../model/experimental_dialects";
import { logger } from "../../../logger";
import { installProcessSafetyHandlers } from "../../../process_safety";
import type { SynthesizedRuntimeFactory } from "../../materialization";
import {
   DeferredForgets,
   type InFlightAnswer,
   SchemaCache,
} from "./schema_cache";
import { plainLogEntry } from "./worker_log";
import { renderTagTargets } from "../../model/render_tag_targets";
import { modelAnnotationFindings } from "../../model/model_annotation_findings";
import { authorSqlInventory } from "../../model/author_sql_inventory";
import { physicalTableReads } from "../../model/physical_table_reads";
import { modelTestInventory } from "../../testing/model_tests";
import { authoredNotes } from "../../model/annotation_near_miss";
import { governsAccess } from "../../model/ir/array_query";
import { recordConnectionType } from "../../connections/connection_type";
import type { EligibilityRefusals } from "../../materialization/domain/package_plan";
import type { PlanDiagnostic } from "../../materialization/domain/plan_diagnostic";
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
} from "../../materialization/plan/build_plan";
import type {
   CompileServedCopyRequest,
   CompileServedCopyResult,
   ConnectionMetadata,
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
import {
   type DestinationMove,
   destinationTablePath,
} from "../../materialization/domain/destination_table_path";
import { answeredElsewhere } from "./answered_elsewhere";
import { PACKAGE_LOAD_PROTOCOL_VERSION } from "./protocol";
import {
   ColumnReads,
   inputKey,
   readKey,
   type ColumnReadOptions,
} from "../../model/ir/column_reads";
import {
   buildContract,
   ContractTypeUncheckedError,
   decodeContract,
   nativeTypeOf,
} from "../../inputs/contract";
import { getDialect } from "@malloydata/malloy";
import { errorCodeOf } from "../../../error_code";
import { ContractSchemas } from "../../inputs/contract_schemas";
import { currentRelease } from "../../inputs/release";

/** The `contractLargeColumns` default, for a job that names none. */
const DEFAULT_CONTRACT_LARGE_COLUMNS = 5000;
import {
   affirmativeUnreadCode,
   checkIncomplete,
   checkReadInput,
   inputTypeUnchecked,
   virtualTypeConflict,
   contractLarge,
   type FindingDraft,
   type LiveRelation,
} from "../../inputs/binding_check";
import type { InputContract, VersionContract } from "../../inputs/contract";
import { upstreamTableKey } from "../../materialization/domain/upstream_schemas";
import {
   applyNativeReadings,
   beforeDeadline,
   declaredFindings,
   LATE,
   thrownCheckProblems,
   unreadForNow,
   confirmMissing,
} from "./check_reads";
// Not the barrel, which would load package_materialization and with it
// db-duckdb, which a worker thread must never open
// (duckdb_instance_sharing.spec.ts).
import {
   computeRootReaches,
   declaredSourceIn,
   planStoresNothing,
} from "../../materialization/plan/index_upstreams";
import type { WorkerIndexReach } from "../../materialization/domain/index_upstreams";
import {
   indexFreshnessFactsOf,
   modelAnnotationFactsOf,
} from "../../core/annotations/annotation_facts";
import { sha256Hex } from "../../address/digest";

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

/**
 * A load's input contracts (docs/inputs.md, §2): the schemas this load's
 * compile was answered with, recorded as the connections answer them, and
 * the columns each compiled model reads. A capture builds the version's
 * contract from both once every model has compiled.
 */
/** A version's contract as a load's connections answer from it, and how. */
interface ContractAnswers {
   schemas: ContractSchemas;
   /** `observe`: a held read is fetched and answered live, the contract only compared against; `enforce`: answered from the contract. */
   mode: "observe" | "enforce";
}

class JobInputs {
   private readonly tables = new Map<string, unknown>();
   private readonly sql = new Map<string, unknown>();
   readonly reads = new ColumnReads();
   /** Why a model's reads could not be walked; the contract then is not captured. */
   readError?: string;

   /** Add one compiled model's reads; a failure is recorded, never thrown. */
   addModel(...args: Parameters<ColumnReads["addModel"]>): void {
      try {
         this.reads.addModel(...args);
      } catch (error) {
         this.readError ??= errMessage(error);
         logger.warn("A model's column reads could not be walked", {
            code: errorCodeOf(error),
         });
      }
   }
   /**
    * What the compile read live of each contract-held input, by
    * {@link inputKey} of its connection and the path or SQL the compile
    * asked for: the binding check's reading of it, in observe mode.
    */
   readonly live = new Map<string, LiveRelation>();

   /**
    * The table paths a connection answered for an extract's target, at one
    * of its extract addresses ({@link ConnectionMetadata.extractAddresses}):
    * the extract binder's reads, whose state it owns. Their schema is kept,
    * so a version's contract holds what its readers compiled against
    * (F-58), but the binding check does not read them.
    */
   private readonly extractTargets = new Set<string>();

   /**
    * The path the compile asked for, by {@link inputKey} of a table answered
    * at another path: what the binding check reads again, so the connection
    * resolves it as the compile's read did.
    */
   private readonly asked = new Map<string, string>();

   recordTables(
      connectionName: string,
      requested: Record<string, string>,
      schemas: Record<string, TableSourceDef>,
      extractAddresses: ReadonlySet<string>,
   ): void {
      for (const [key, schema] of Object.entries(schemas)) {
         const tablePath = requested[key];
         if (tablePath !== undefined) {
            // A copy: the compile may annotate the object it was answered.
            this.tables.set(
               inputKey(connectionName, tablePath),
               structuredClone(schema),
            );
         }
      }
      this.noteAnsweredElsewhere(
         connectionName,
         requested,
         schemas,
         extractAddresses,
      );
   }

   /**
    * Note each table `schemas` answers at another path than `requested`
    * asked ({@link answeredElsewhere}): its schema is kept under the path it
    * was answered at, and only an extract's target is left to the binder.
    */
   noteAnsweredElsewhere(
      connectionName: string,
      requested: Record<string, string>,
      schemas: Record<string, TableSourceDef>,
      extractAddresses: ReadonlySet<string>,
   ): void {
      for (const {
         asked,
         answered,
         schema,
         extractTarget,
      } of answeredElsewhere(requested, schemas, extractAddresses)) {
         const k = inputKey(connectionName, answered);
         if (extractTarget) this.extractTargets.add(k);
         if (!this.tables.has(k)) this.tables.set(k, structuredClone(schema));
         this.asked.set(k, asked);
      }
   }

   /** Note that the contract answered the compile's read of `asked` with the table it holds at `handle`. */
   noteAnsweredAt(connectionName: string, handle: string, asked: string): void {
      if (handle !== asked)
         this.asked.set(inputKey(connectionName, handle), asked);
   }

   /** The path the compile asked for of the table `tablePath` answered, or `tablePath` itself. */
   askedFor(connectionName: string, tablePath: string): string {
      return this.asked.get(inputKey(connectionName, tablePath)) ?? tablePath;
   }

   /** Whether `tablePath` on `connectionName` is where an extract's target was answered. */
   isExtractTarget(connectionName: string, tablePath: string): boolean {
      return this.extractTargets.has(inputKey(connectionName, tablePath));
   }

   recordSql(connectionName: string, structDef: SQLSourceDef): void {
      this.sql.set(
         inputKey(connectionName, structDef.name),
         structuredClone(structDef),
      );
   }

   table(connectionName: string, tablePath: string): unknown {
      return this.tables.get(inputKey(connectionName, tablePath));
   }

   sqlSchema(connectionName: string, name: string): unknown {
      return this.sql.get(inputKey(connectionName, name));
   }
}

class ProxyConnection {
   public readonly name: string;
   public readonly dialectName: string;
   private readonly digest: string;
   private readonly jobId: string;
   /** Prefix of this connection's schema-cache keys. */
   private readonly cacheScope: string;
   private readonly refresh: SchemaRefresh | undefined;
   /** The job's input capture, when it captures a contract (see JobInputs). */
   private readonly inputs: JobInputs | undefined;
   /** The version's stored contract, which answers the reads it holds (see ContractSchemas). */
   private readonly contract: ContractAnswers | undefined;
   /** Every read is the binding check's: never the load's refusal. */
   private readonly diagnostic: boolean;
   /** See {@link ConnectionMetadata.extractAddresses}. */
   private readonly extractAddresses: ReadonlySet<string>;
   /** See {@link ConnectionMetadata.connectionType}. */
   private readonly connectionType: string | undefined;
   /** See {@link ConnectionMetadata.movesTo}. */
   private readonly movesTo: DestinationMove | undefined;
   /** See {@link ConnectionMetadata.storedIdentity}. */
   public readonly storedIdentity: string | undefined;

   constructor(
      metadata: ConnectionMetadata,
      jobId: string,
      environmentScope: string,
      refresh?: SchemaRefresh,
      inputs?: JobInputs,
      contract?: ContractAnswers,
      diagnostic = false,
   ) {
      this.inputs = inputs;
      this.contract = contract;
      this.diagnostic = diagnostic;
      this.extractAddresses = new Set(metadata.extractAddresses ?? []);
      this.connectionType = metadata.connectionType;
      this.storedIdentity = metadata.storedIdentity;
      this.movesTo = metadata.movesTo
         ? {
              connection: metadata.name,
              destination: metadata.movesTo.destination,
              schemas: new Set(metadata.movesTo.schemas),
           }
         : undefined;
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

   async fetchSchemaForTables(
      tables: Record<string, string>,
      options: FetchSchemaOptions,
   ): Promise<{
      schemas: Record<string, TableSourceDef>;
      errors: Record<string, string>;
   }> {
      const contract = this.contract;
      if (!contract) {
         const answer = await this.fetchTables(tables, options);
         this.inputs?.recordTables(
            this.name,
            tables,
            answer.schemas,
            this.extractAddresses,
         );
         return answer;
      }
      // A read the version's contract holds: under enforce answered from it
      // and never fetched; under observe fetched and answered live, exactly
      // as before contracts, the live read kept for the binding check. The
      // stored schema is only compared against, never answered.
      // [key, the path asked, the contract's handle for it]
      const held = Object.entries(tables).flatMap(([key, path]) => {
         const handle = this.heldHandle(contract.schemas, path);
         return handle === undefined ? [] : [[key, path, handle] as const];
      });
      if (contract.mode === "observe") {
         const answer = await this.fetchTables(tables, options);
         this.inputs?.noteAnsweredElsewhere(
            this.name,
            tables,
            answer.schemas,
            this.extractAddresses,
         );
         for (const [key, , path] of held) {
            const live = answer.schemas[key];
            this.inputs?.live.set(inputKey(this.name, path), {
               ...(live ? { schema: structuredClone(live) } : {}),
               ...(answer.errors[key] ? { error: answer.errors[key] } : {}),
            });
         }
         return answer;
      }
      const heldKeys = new Set(held.map(([key]) => key));
      const toFetch = Object.fromEntries(
         Object.entries(tables).filter(([key]) => !heldKeys.has(key)),
      );
      const answer =
         Object.keys(toFetch).length > 0
            ? await this.fetchTables(toFetch, options)
            : { schemas: {}, errors: {} };
      this.inputs?.noteAnsweredElsewhere(
         this.name,
         toFetch,
         answer.schemas,
         this.extractAddresses,
      );
      const schemas: Record<string, TableSourceDef> = { ...answer.schemas };
      const errors: Record<string, string> = { ...answer.errors };
      for (const [key, path, handle] of held) {
         this.inputs?.noteAnsweredAt(this.name, handle, path);
         const stored = contract.schemas.answerTable(
            this.name,
            this.dialectName,
            path,
            handle,
         );
         if (!stored) continue;
         if ("refused" in stored) errors[key] = stored.refused;
         else schemas[key] = stored.schema;
      }
      return { schemas, errors };
   }

   /**
    * The handle under which the version's contract holds the compile's read
    * of `path`: `path` itself, or the path the connection reads `path` at,
    * derived from the connection, never from the contract: on a connection
    * bound to its package's extracts with a storage destination, where it
    * moves the table to (`destinationTablePath`); on any other DuckLake
    * connection, under its own catalog (`<connection>.<path>`). Only when
    * the contract holds that table as read for `path` and it is not an
    * extract's target. Undefined when the contract does not hold it.
    */
   private heldHandle(
      schemas: ContractSchemas,
      path: string,
   ): string | undefined {
      if (schemas.holdsTable(this.name, path)) return path;
      const readAt = this.movesTo
         ? destinationTablePath(path, this.movesTo)
         : this.connectionType === "ducklake"
           ? `${this.name}.${path}`
           : undefined;
      if (
         readAt === undefined ||
         this.extractAddresses.has(readAt.toLowerCase())
      ) {
         return undefined;
      }
      return schemas.holdsTableReadAs(this.name, readAt, path)
         ? readAt
         : undefined;
   }

   /**
    * `tables`' live schemas, past every cache and the version's contract:
    * the binding check's read of what the tables hold now.
    */
   async fetchLiveTables(tables: Record<string, string>): Promise<{
      schemas: Record<string, TableSourceDef>;
      errors: Record<string, string>;
   }> {
      return this.fetchSchemaForTablesFromMain(
         tables,
         { refreshTimestamp: Date.now() },
         true,
      );
   }

   /** {@link fetchLiveTables} for an `.sql()` source's output. */
   async fetchLiveSql(
      sentence: SQLSourceRequest,
   ): Promise<
      | { structDef: SQLSourceDef; error?: undefined }
      | { error: string; structDef?: undefined }
   > {
      return this.fetchSchemaForSQLStructFromMain(
         sentence,
         { refreshTimestamp: Date.now() },
         true,
      );
   }

   private async fetchTables(
      tables: Record<string, string>,
      options: FetchSchemaOptions,
   ): Promise<{
      schemas: Record<string, TableSourceDef>;
      errors: Record<string, string>;
   }> {
      // The binding check's reads (the check file's compile of a declared
      // input) are live: never answered from this worker's schema cache,
      // which a compile before the warehouse changed filled, and never
      // written to it (docs/inputs.md, §4).
      if (this.diagnostic) {
         return this.fetchSchemaForTablesFromMain(
            tables,
            { ...options, refreshTimestamp: Date.now() },
            true,
         );
      }
      // A refresh is the main thread's to decide, since only its cache knows
      // when each schema was fetched. Its answer replaces the entries.
      if (options.refreshTimestamp !== undefined) {
         const refreshed = await this.fetchSchemaForTablesFromMain(
            tables,
            options,
            this.diagnostic,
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
      const request = this.fetchSchemaForTablesFromMain(
         tables,
         options,
         this.diagnostic,
      );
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
      /** The binding check's read: never the load's refusal. */
      diagnostic = false,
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
                  ...(diagnostic ? { diagnostic: true as const } : {}),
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
      const contract = this.contract;
      if (!contract?.schemas.holdsSql(this.name, sentence.selectStr)) {
         const answer = await this.fetchSql(sentence, options);
         if (answer.structDef) {
            this.inputs?.recordSql(this.name, answer.structDef);
         }
         return answer;
      }
      // As fetchSchemaForTables, for the SQL the compile asks for: under
      // observe answered live, under enforce from the contract.
      if (contract.mode === "observe") {
         const live = await this.fetchSql(sentence, options);
         this.inputs?.live.set(inputKey(this.name, sentence.selectStr), {
            ...(live.structDef
               ? { schema: structuredClone(live.structDef) }
               : {}),
            ...(live.error !== undefined ? { error: live.error } : {}),
         });
         return live;
      }
      const stored = contract.schemas.answerSql(
         this.name,
         this.dialectName,
         sentence.selectStr,
      );
      if (!stored) return { error: "No schema returned for the SQL" };
      if ("refused" in stored) return { error: stored.refused };
      return { structDef: stored.schema };
   }

   private async fetchSql(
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
            this.diagnostic,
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
         this.diagnostic,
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
      diagnostic = false,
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
               ...(diagnostic ? { diagnostic: true as const } : {}),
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
            // A load that is not a test run compiles no test file, so a read
            // of one is a serving model importing it: what a test file
            // holds is not served, and a broken one must not fail the load.
            // Checked before an overlay's text, so a preview refuses what a
            // save would.
            const rel = path
               .relative(job.packagePath, filePath)
               .split(path.sep)
               .join("/");
            if (!rel.startsWith("../") && !loadsModelPath(rel)) {
               throw new Error(
                  `${rel} is a test file (docs/testing.md, "The skip rule"), which a serving model cannot import: move what the model shares with it into a serving model`,
               );
            }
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
   >,
   refresh?: SchemaRefresh,
   inputs?: JobInputs,
   contract?: ContractAnswers,
   /** Every read this config makes is the binding check's (diagnostic). */
   diagnostic = false,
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
                  const response = await callMain<ConnectionMetadataResponse>(
                     (requestId) => {
                        const req: ConnectionMetadataRequest = {
                           type: "connection-metadata",
                           requestId,
                           jobId: job.requestId,
                           connectionName: effectiveName,
                           // The first lookup of a name sends the one request: it says what opened the connection.
                           ...(name ? {} : { defaulted: true as const }),
                        };
                        port.postMessage(req);
                     },
                  );
                  const proxy = recordConnectionType(
                     new ProxyConnection(
                        response.metadata,
                        job.requestId,
                        job.environmentName,
                        refresh,
                        inputs,
                        contract,
                        diagnostic,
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
   // A manifest that is not a readable JSON object is a PackageManifestError
   // (424), not a bare SyntaxError the pool would report as a worker outage.
   const read = await readPackageManifest(packagePath);
   if (!("manifest" in read)) throw new PackageManifestError(read.message);
   const parsed = read.manifest as {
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
   // A key under `materialization` nothing reads fails the load (freshness
   // v1, checks 7 and 8).
   refuseUnknownMaterializationKeys(parsed.materialization);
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
      (p) =>
         (p.endsWith(MODEL_FILE_SUFFIX) || p.endsWith(NOTEBOOK_FILE_SUFFIX)) &&
         // The skip rule: test models load only in a test run.
         loadsModelPath(p),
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
   /** The load's input capture (see JobInputs), when it captures a contract. */
   inputs?: JobInputs;
   /** The published surface of each compiled model, for its column reads. */
   surfaceOf?: (
      modelPath: string,
      modelDef: { exports?: readonly string[] },
   ) => ColumnReadOptions["surface"];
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

   const {
      sources,
      queries,
      filterMap,
      givens,
      sourceInfos,
      warnings,
      gateUsage,
   } = await extractCheckedModel(mm, compiled);
   load.inputs?.addModel(modelDef, {
      surface: load.surfaceOf?.(modelPath, modelDef) ?? "all",
      gateUsage,
   });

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
      physicalTableReads: physicalTableReads(modelDef),
      testInventory: modelTestInventory(modelDef, authoredNotes(modelDef)),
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
      // Its own JSON, kept: a per-load comparison of render-tag results.
      return sha256Hex(json);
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
         // Without its SQL: the tag check never reads it, and it is about
         // half of each result's size.
         const result = (
            await compileFacts(materializer.loadQuery(target.queryString))
         ).stableResult();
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
   load?: LoadContext,
): Promise<SerializedModel> {
   const compileStart = performance.now();
   const fullPath = path.join(job.packagePath, modelPath);
   const modelURL = pathToFileURL(fullPath);
   const importBaseURL = new URL(".", modelURL);

   const { runtime, urlReader } = buildRuntimeForModel(job, malloyConfig);
   const fileContents = await readPackageURL(job.packagePath, modelURL);
   files.notebookShas.set(urlKey(modelURL.href), sha256Hex(fileContents));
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
   // A notebook's own sources are on no surface; what its cells read counts.
   if (modelDef) {
      load?.inputs?.addModel(modelDef, {
         surface: new Set(),
         gateUsage: checked?.gateUsage,
      });
      // Each cell extends the model before it, which keeps no earlier cell's
      // `run:` (its queryList starts empty): every cell's query is read
      // against its own cell's model.
      for (const cell of cells) {
         if (cell.type !== "code" || !cell.modelDef) continue;
         const queryDef = cell.query?.queryDef;
         load?.inputs?.addModel(
            queryDef
               ? { ...cell.modelDef, queryList: [queryDef] }
               : cell.modelDef,
            { surface: new Set() },
         );
      }
   }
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
      physicalTableReads: modelDef ? physicalTableReads(modelDef) : undefined,
      testInventory: modelDef
         ? modelTestInventory(modelDef, authoredNotes(modelDef))
         : undefined,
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
         return await compileMalloyModel(
            job,
            malloyConfig,
            modelPath,
            load,
            files,
         );
      }
      if (modelPath.endsWith(NOTEBOOK_FILE_SUFFIX)) {
         return await compileNotebookModel(
            job,
            malloyConfig,
            modelPath,
            files,
            load,
         );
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
      // That load fails anyway; stop the remaining main-thread work.
      if (job.computeBuildPlan) load.failed = true;
      const modelType: SerializedModel["modelType"] = modelPath.endsWith(
         NOTEBOOK_FILE_SUFFIX,
      )
         ? "notebook"
         : "model";
      return {
         modelPath,
         modelType,
         // Classified before serializing (the check reads the stack), so it
         // crosses as a compile problem rather than an outage.
         compilationError: serializeError(
            error instanceof ImportOutsidePackageError
               ? importOutsidePackageProblem()
               : (translatorMalloyError(error) ??
                    (await explainUnresolvedTables(
                       error,
                       (name) =>
                          malloyConfig.connections.lookupConnection(name),
                       (url) =>
                          files.texts.get(url) ?? files.texts.get(urlKey(url)),
                    ))),
         ),
      };
   }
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
   // A load that captures a contract, or checks one, reads its inputs.
   const jobInputs =
      job.inputs?.capture || job.inputs?.contract ? new JobInputs() : undefined;
   // A version with a contract (docs/inputs.md, §8): under observe every
   // input compiles live, exactly as before contracts, and the contract is
   // only compared against; under enforce each input it holds compiles from
   // it. The binding check then reads each input fresh, its own read.
   const contractSchemas = job.inputs?.contract
      ? new ContractSchemas(job.inputs.contract)
      : undefined;
   const malloyConfig = buildWorkerMalloyConfig(
      job,
      refresh,
      jobInputs,
      contractSchemas
         ? {
              schemas: contractSchemas,
              mode: job.inputs?.mode === "enforce" ? "enforce" : "observe",
           }
         : undefined,
   );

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
      planLeftToMainThread: false,
      provisionalEntities: queryBoundaryActive(packageMetadata),
      ...(jobInputs
         ? {
              inputs: jobInputs,
              surfaceOf: (modelPath, modelDef) =>
                 publishedSurface(packageMetadata, modelPath, modelDef),
           }
         : {}),
   };
   const files = jobFiles(makeWorkerUrlReader(job));
   const { waitsOn } = await compileOrder(
      job.packagePath,
      modelPaths,
      files.reader,
      files.imported,
   );
   // Each model starts once the package files it imports have compiled, so
   // their translations are in the cache; the rest compile concurrently.
   // compileOneModel reports a failure in-band, so a failed import still lets
   // its importers start.
   const compiles = new Map<string, Promise<SerializedModel>>();
   const compile = (modelPath: string): Promise<SerializedModel> => {
      let started = compiles.get(modelPath);
      if (!started) {
         started = Promise.allSettled(
            (waitsOn.get(modelPath) ?? []).map(compile),
         ).then(() =>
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
   // After the compile's counters are read: the check's own reads are not
   // the compile's. A capture shares the plan's catalog reads, so it runs
   // first; the binding check runs after the plan, so its fresh reads can
   // never be what the plan reads.
   const captured =
      jobInputs && !job.inputs?.contract
         ? await captureContract(job, jobInputs, models, load.softDeadline)
         : undefined;
   // Only a published version's tables are named per version.
   const versionScoped =
      !!job.publishedVersion && packageMetadata.scope === "version";
   const buildPlan = await finishWorkerBuildPlan(
      malloyConfig,
      modelPaths,
      load,
      packageMetadata.materialization ?? null,
      versionScoped,
      job.requestId,
      job.planProxiesAsHost === true,
      job.extractReaderStored ?? [],
      job,
   );
   const inputs =
      jobInputs && job.inputs?.contract
         ? await checkInputs(
              job,
              malloyConfig,
              job.inputs.contract,
              jobInputs,
              models,
              load.softDeadline,
           )
         : captured;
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
   // The package's `#(index)` dimensions, as the freshness checks read
   // them: walked off the main thread, and only when something reads them.
   const indexFreshnessFacts = () =>
      buildPlan?.ok
         ? indexFreshnessFactsOf(
              models.map((m) => [
                 m.modelPath,
                 {
                    annotationFacts: () =>
                       modelAnnotationFactsOf(
                          (m.sourceInfos ?? []) as Malloy.SourceInfo[],
                          m.modelDef as
                             | { contents?: Record<string, unknown> }
                             | undefined,
                       ),
                 },
              ]),
              buildPlan.packagePlan.plan,
              buildPlan.packagePlan.freshnessFacts,
           )
         : [];
   const refused = workerLoadRefusal(
      job,
      models,
      buildPlan,
      versionScoped,
      packageMetadata.materialization ?? null,
      indexFreshnessFacts,
   );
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
   const indexReach = workerIndexReach(
      job.packagePath,
      models,
      buildPlan,
      // A file the load bound an extract in: the package declares one.
      (job.extractBound?.length ?? 0) > 0,
   );
   // The package's `#(index)` dimensions for the freshness checks a
   // compile runs on this plan: walked here, off the main thread, and only
   // for a job that reads them (a compile), not every served load.
   const indexFreshness =
      job.withIndexFreshness && buildPlan?.ok
         ? indexFreshnessFacts()
         : undefined;
   const loadEnd = performance.now();
   const fileDigests = fileTextDigests(files);
   return {
      type: "load-package-result",
      requestId: job.requestId,
      protocolVersion: PACKAGE_LOAD_PROTOCOL_VERSION,
      packageMetadata,
      models,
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
      ...(indexFreshness ? { indexFreshness } : {}),
      ...(inputs ? { inputs } : {}),
   };
}

/** What the binding check read of a contract's inputs, by the input's {@link readKey}. */
type LiveInputs = Map<string, LiveRelation>;

/**
 * What each input of `contract` the compiled models read holds now. Every
 * path and SQL text read is the compiled model's, never the contract's: a
 * table read's path, a `virtual()` handle read as a canonical table path by
 * the runtime default, an `.sql()` source's compiled SQL. In observe mode
 * the compile's own live reads are reused; anything else is read here, as
 * the check's (diagnostic) reads. It runs after the build plan. Each
 * table's native types are read fresh and unrecorded (`fresh`: never kept as
 * the table's last reading, which a plan reads), and not at all past the
 * load's soft deadline. An input no compiled model reads is not read. Never
 * throws: an input that cannot be read carries its error.
 */
async function readLiveInputs(
   job: LoadPackageRequest,
   malloyConfig: MalloyConfig,
   contract: VersionContract,
   jobInputs: JobInputs,
   softDeadline: number,
): Promise<LiveInputs> {
   const live: LiveInputs = new Map();
   const proxyOf = async (name: string) =>
      (await malloyConfig.connections.lookupConnection(
         name,
      )) as unknown as ProxyConnection;
   /**
    * The tables to read, by connection: input key -> its compiled bound path
    * and the path the compile asked for of it.
    */
   const tables = new Map<
      string,
      Map<string, { path: string; asked: string }>
   >();
   /** What each input key read, so a table read as missing is read again. */
   const targets = new Map<
      string,
      | { kind: "sql"; connectionName: string; selectStr: string }
      | { kind: "table"; connectionName: string; path: string }
   >();
   for (const input of contract.inputs) {
      const key = readKey(input.connectionName, input.kind, input.handle);
      const read = jobInputs.reads.inputs.get(key);
      if (!read || read.kind !== input.kind) continue;
      if (read.kind === "sql") {
         if (read.selectStr === undefined) continue;
         targets.set(key, {
            kind: "sql",
            connectionName: read.connectionName,
            selectStr: read.selectStr,
         });
         const seen = jobInputs.live.get(
            inputKey(read.connectionName, read.selectStr),
         );
         if (seen) {
            live.set(key, seen);
            continue;
         }
         try {
            const proxy = await proxyOf(read.connectionName);
            const answer = await beforeDeadline(
               () =>
                  proxy.fetchLiveSql({
                     connection: read.connectionName,
                     selectStr: read.selectStr,
                  } as SQLSourceRequest),
               softDeadline,
            );
            live.set(
               key,
               answer === LATE
                  ? { incomplete: ["structure"] }
                  : answer.structDef
                    ? { schema: answer.structDef }
                    : { error: answer.error ?? "no schema" },
            );
         } catch (error) {
            live.set(key, { error: errMessage(error) });
         }
         continue;
      }
      let path = read.handle;
      if (read.kind === "virtual") {
         let dialectName: string;
         try {
            dialectName = (await proxyOf(read.connectionName)).dialectName;
         } catch (error) {
            live.set(key, { error: errMessage(error) });
            continue;
         }
         const bound = boundPath(dialectName, read.handle);
         if (bound === undefined) {
            live.set(key, {
               error: `The handle is not a ${dialectName} table path`,
            });
            continue;
         }
         path = bound;
      }
      // An extract's target, answered at its address: the extract binder
      // holds it to its own state (EXTRACT_REFUSED, awaiting build), not
      // this check.
      if (jobInputs.isExtractTarget(read.connectionName, path)) continue;
      // A table its connection answered at another path than the compile
      // asked for (a DuckLake table under its catalog) is read again as the
      // compile asked, so the connection resolves it as that read did.
      const asked = jobInputs.askedFor(read.connectionName, path);
      targets.set(key, {
         kind: "table",
         connectionName: read.connectionName,
         path: asked,
      });
      const byPath = tables.get(read.connectionName) ?? new Map();
      byPath.set(key, { path, asked });
      tables.set(read.connectionName, byPath);
   }
   for (const [connectionName, byKey] of tables) {
      const unread = [...byKey].filter(([key, { path }]) => {
         const seen = jobInputs.live.get(inputKey(connectionName, path));
         if (seen) live.set(key, { ...seen });
         return !seen;
      });
      if (unread.length === 0) continue;
      try {
         const proxy = await proxyOf(connectionName);
         // Keyed as Malloy keys a table's fetch (`<connection>:<path>`). The
         // read is the check's own (diagnostic): the main thread reads past
         // the connection's schema cache without writing it, or, on a
         // connection that overrides the cached fetch, from that cache with
         // no refresh, so it never changes what a later compile reads.
         const read = await beforeDeadline(
            () =>
               proxy.fetchLiveTables(
                  Object.fromEntries(
                     unread.map(([, { asked }]) => [
                        `${connectionName}:${asked}`,
                        asked,
                     ]),
                  ),
               ),
            softDeadline,
         );
         // Not read by the load's deadline: what the table holds is unknown,
         // never taken as unchanged (inputs.md, decided 2026-12-12).
         if (read === LATE) {
            for (const [key] of unread) {
               live.set(key, { incomplete: ["structure"] });
            }
            continue;
         }
         for (const [key, { asked }] of unread) {
            const k = `${connectionName}:${asked}`;
            live.set(key, {
               ...(read.schemas[k] ? { schema: read.schemas[k] } : {}),
               ...(read.errors[k] ? { error: read.errors[k] } : {}),
            });
         }
      } catch (error) {
         for (const [key] of unread) {
            live.set(key, { error: errMessage(error) });
         }
      }
   }
   for (const [key, relation] of live) live.set(key, unreadForNow(relation));
   // A table read as missing is refused only if a second read, a few seconds
   // later, still finds it missing: a deploy's create-or-replace is not a
   // drop (docs/inputs.md, §4).
   await confirmMissing(
      live,
      async (keys) => {
         const again = new Map<string, LiveRelation>();
         for (const key of keys) {
            const target = targets.get(key);
            if (!target) continue;
            try {
               const proxy = await proxyOf(target.connectionName);
               if (target.kind === "sql") {
                  const answer = await proxy.fetchLiveSql({
                     connection: target.connectionName,
                     selectStr: target.selectStr,
                  } as SQLSourceRequest);
                  again.set(
                     key,
                     answer.structDef
                        ? { schema: answer.structDef }
                        : { error: answer.error ?? "no schema" },
                  );
                  continue;
               }
               const k = `${target.connectionName}:${target.path}`;
               const read = await proxy.fetchLiveTables({ [k]: target.path });
               again.set(key, {
                  ...(read.schemas[k] ? { schema: read.schemas[k] } : {}),
                  ...(read.errors[k] ? { error: read.errors[k] } : {}),
               });
            } catch (error) {
               again.set(key, { error: errMessage(error) });
            }
         }
         return again;
      },
      softDeadline,
   );
   // Native types, read fresh: a failed read is unknown, never the last one.
   const reads = [...tables].flatMap(([connectionName, byKey]) =>
      [...byKey].map(([key, { path }]) => ({
         key,
         connectionName,
         table: path,
      })),
   );
   // Past the load's soft deadline the check stands on Malloy's types: the
   // native-type read is skipped, as a capture's is, and each table it would
   // have read is marked incomplete.
   const markNativeUnread = (keys: Iterable<string>) => {
      for (const key of keys) {
         const relation = live.get(key);
         if (relation?.schema !== undefined && !relation.nativeTypes) {
            relation.incomplete = [...(relation.incomplete ?? []), "native"];
         }
      }
   };
   if (reads.length > 0 && performance.now() >= softDeadline) {
      markNativeUnread(reads.map((r) => r.key));
   } else if (reads.length > 0) {
      const readings = await beforeDeadline(
         () =>
            callMain<UpstreamSchemasResponse>((requestId) => {
               const req: UpstreamSchemasRequest = {
                  type: "upstream-schemas",
                  requestId,
                  jobId: job.requestId,
                  tables: reads.map(({ connectionName, table }) => ({
                     connectionName,
                     table,
                  })),
                  fresh: true,
               };
               port.postMessage(req);
            })
               .then((r) => r.readings)
               .catch(() => undefined),
         softDeadline,
      );
      // Not read by the deadline, or the read failed: the native types are
      // unknown, never taken as unchanged.
      if (readings === LATE || readings === undefined) {
         markNativeUnread(reads.map((r) => r.key));
         return live;
      }
      // A table whose own catalog read failed is unknown too.
      applyNativeReadings(
         live,
         reads.map(({ key, connectionName, table }) => ({
            key,
            readingKey: upstreamTableKey({ connectionName, table }),
         })),
         readings,
      );
   }
   return live;
}

/**
 * The binding check (docs/inputs.md, §4), in observe mode: each input of
 * the version's contract held to what {@link readLiveInputs} read of its
 * bound relation. An inferred contract is compared column by column; a
 * declared one is checked by compiling the check file of `source: chk_<n>
 * is <conn>.table(<bound path>)::<T_n>` against the live schemas. Its
 * findings are returned, never thrown: nothing is refused. A check that
 * cannot run is logged and reports nothing.
 */
async function checkInputs(
   job: LoadPackageRequest,
   malloyConfig: MalloyConfig,
   contract: VersionContract,
   jobInputs: JobInputs,
   models: readonly SerializedModel[],
   softDeadline: number,
): Promise<NonNullable<LoadPackageResult["inputs"]>> {
   try {
      const live = await readLiveInputs(
         job,
         malloyConfig,
         contract,
         jobInputs,
         softDeadline,
      );
      const sourcesOf = (input: InputContract): string[] => {
         const read = jobInputs.reads.inputs.get(
            readKey(input.connectionName, input.kind, input.handle),
         );
         return read ? [...read.sources].sort() : [];
      };
      // The sources told of a column the table or query gained: those with
      // a plain read of it, not one that reads it only through a declared
      // type, `table('t')::T`. A `.sql()` read is always plain.
      const untypedSourcesOf = (input: InputContract): string[] => {
         const read = jobInputs.reads.inputs.get(
            readKey(input.connectionName, input.kind, input.handle),
         );
         if (read?.kind !== "table") return sourcesOf(input);
         return sourcesOf(input).filter((s) => read.plainSources?.has(s));
      };
      const findings: FindingDraft[] = [];
      const declared: InputContract[] = [];
      const checkedInputs: { connectionName: string; handle: string }[] = [];
      for (const input of contract.inputs) {
         const key = readKey(input.connectionName, input.kind, input.handle);
         // Only what a compiled model reads is checked.
         if (!live.has(key)) continue;
         checkedInputs.push({
            connectionName: input.connectionName,
            handle: input.handle,
         });
         const sources = sourcesOf(input);
         const checked = checkReadInput(
            input,
            live.get(key) ?? {},
            sources,
            untypedSourcesOf(input),
            contract.capturedBy,
         );
         findings.push(...checked.findings);
         if (checked.declared) declared.push(input);
      }
      findings.push(
         ...(await checkDeclared(
            job,
            declared,
            sourcesOf,
            softDeadline,
            (input) => {
               const relation = live.get(
                  readKey(input.connectionName, input.kind, input.handle),
               );
               return (
                  relation?.schema === undefined &&
                  affirmativeUnreadCode(relation?.error) ===
                     "load-table-missing"
               );
            },
         )),
      );
      const large = contractLarge(
         contract,
         job.inputs?.contractLargeColumns ?? DEFAULT_CONTRACT_LARGE_COLUMNS,
      );
      if (large) findings.push(large);
      findings.push(
         ...[...jobInputs.reads.inputs.values()].flatMap(virtualTypeConflict),
      );
      return { findings, checked: checkedInputs };
   } catch (error) {
      logger.warn("The binding check did not run", {
         packageName: job.packageName,
         code: errorCodeOf(error),
         models: models.length,
      });
      // Nothing was checked: every input it reads is incomplete, so each
      // keeps the verdict it had, never healed by a check that did not run.
      return {
         checked: [],
         findings: contract.inputs.flatMap((input) => {
            const read = jobInputs.reads.inputs.get(
               readKey(input.connectionName, input.kind, input.handle),
            );
            return read
               ? checkIncomplete(input, ["structure"], [...read.sources].sort())
               : [];
         }),
      };
   }
}

/** `handle` as a canonical table path in `dialectName`; undefined when it is not one. */
function boundPath(dialectName: string, handle: string): string | undefined {
   try {
      const checked = getDialect(dialectName).sqlValidateTableName(handle);
      return checked.ok ? checked.canonical : undefined;
   } catch {
      return undefined;
   }
}

/**
 * A declared contract's check: one check file, one `source: chk_<n> is
 * <conn>.table(<bound path>)::<T_n>` per input, each `T_n` written by the
 * served copy's type generator, compiled once against the live schemas.
 * Each problem maps back to its input by the line it is reported on.
 */
async function checkDeclared(
   job: LoadPackageRequest,
   declared: readonly InputContract[],
   sourcesOf: (input: InputContract) => string[],
   softDeadline: number,
   confirmedMissing: (input: InputContract) => boolean,
): Promise<FindingDraft[]> {
   const checkFile = job.inputs?.checkFile;
   if (declared.length === 0 || !checkFile) return [];
   const sourceLine = new Map<number, InputContract>();
   // Lines of the check file's `source:` statements for a handle no compiled
   // model reads: blanked, so nothing the contract alone names is read, and
   // the inputs a model does read are still checked.
   const unread = new Set<number>();
   for (const { line, connectionName, handle } of checkFile.sources) {
      const input = declared.find(
         (i) => i.connectionName === connectionName && i.handle === handle,
      );
      if (input) sourceLine.set(line, input);
      else unread.add(line);
   }
   if (sourceLine.size === 0) return [];
   // Its own connections: every read is the check's (diagnostic), and no
   // read is answered from the contract.
   const malloyConfig = buildWorkerMalloyConfig(
      job,
      undefined,
      undefined,
      undefined,
      true,
   );
   const url = pathToFileURL(
      path.join(job.packagePath, "__publisher_binding_check__.malloy"),
   );
   const text =
      unread.size === 0
         ? checkFile.text
         : checkFile.text
              .split("\n")
              // `sources[].line` is 0-based.
              .map((l, i) => (unread.has(i) ? "" : l))
              .join("\n");
   const runtime = new Runtime({
      urlReader: {
         readURL: async (u: URL) => {
            if (u.toString() === url.toString()) return text;
            throw new Error(`not readable: ${u.toString()}`);
         },
      },
      config: malloyConfig,
   });
   let problems: { code?: string; message: string; line?: number }[] = [];
   try {
      const model = await beforeDeadline(
         () => runtime.loadModel(url).getModel(),
         softDeadline,
      );
      // Not compiled by the load's deadline: each declared input it would
      // have checked is incomplete, never taken as unchanged.
      if (model === LATE) {
         return [...sourceLine.values()].flatMap((input) =>
            checkIncomplete(input, ["structure"], sourcesOf(input)),
         );
      }
      problems = model.problems
         .filter((p) => p.severity === "error")
         .map((p) => ({
            code: p.code,
            message: p.message,
            line: p.at?.range.start.line,
         }));
   } catch (error) {
      const thrown = thrownCheckProblems(error);
      // A compile that threw with no problem of its own says nothing of any
      // table: every declared input it would have checked is incomplete, as
      // when the whole check fails.
      if (!thrown) {
         return [...sourceLine.values()].flatMap((input) =>
            checkIncomplete(input, ["structure"], sourcesOf(input)),
         );
      }
      problems = thrown;
   }
   const byInput = new Map<
      InputContract,
      { code?: string; message: string }[]
   >();
   for (const p of problems) {
      // 0-based lines; the input whose `source:` line it is on, else all.
      const input = p.line !== undefined ? sourceLine.get(p.line) : undefined;
      for (const target of input ? [input] : declared) {
         const list = byInput.get(target) ?? [];
         list.push({ ...(p.code ? { code: p.code } : {}), message: p.message });
         byInput.set(target, list);
      }
   }
   return [...byInput].flatMap(([input, list]) =>
      declaredFindings(input, list, sourcesOf(input), confirmedMissing(input)),
   );
}

/**
 * The surface a caller may query in one compiled model (docs/inputs.md, §2),
 * by the query route's own rule (`queryBoundaryActive`): every source when no
 * boundary is active (`queryableSources: "all"`, or no or an empty
 * `explores`), since the route then admits any name; else the model's
 * exports when it is a surface file, and nothing when it is not.
 */
function publishedSurface(
   meta: { explores?: string[]; queryableSources?: "declared" | "all" },
   modelPath: string,
   modelDef: { exports?: readonly string[] },
): ColumnReadOptions["surface"] {
   if (!queryBoundaryActive(meta)) return "all";
   return meta.explores!.includes(modelPath)
      ? new Set(modelDef.exports ?? [])
      : new Set();
}

/**
 * The version's inferred contract, from what this load's compile read: the
 * schemas its connections answered and the columns its models depend on,
 * each table column with its native type read from the catalog. A load with a
 * model that did not compile captures nothing (its reads are incomplete). A
 * capture never fails the load: what went wrong is returned instead.
 */
async function captureContract(
   job: LoadPackageRequest,
   jobInputs: JobInputs,
   models: readonly SerializedModel[],
   /** Past it, no native types are read: the load's result comes first. */
   softDeadline: number,
): Promise<NonNullable<LoadPackageResult["inputs"]>> {
   if (models.some((m) => m.compilationError)) {
      return { captureError: "a model did not compile" };
   }
   if (jobInputs.readError !== undefined) {
      return {
         captureError: `a model's reads could not be walked: ${jobInputs.readError}`,
      };
   }
   try {
      const reads = [...jobInputs.reads.inputs.values()];
      // The catalog read is bounded (upstream_schema_read.ts), and past the
      // load's soft deadline it is not started: the contract then stands on
      // Malloy's types, as when the read fails.
      const tables =
         performance.now() >= softDeadline
            ? []
            : reads
                 .filter((r) => r.kind === "table")
                 .map((r) => ({
                    connectionName: r.connectionName,
                    table: r.handle,
                 }));
      const readings =
         tables.length === 0
            ? {}
            : await callMain<UpstreamSchemasResponse>((requestId) => {
                 const req: UpstreamSchemasRequest = {
                    type: "upstream-schemas",
                    requestId,
                    jobId: job.requestId,
                    tables,
                    current: true,
                 };
                 port.postMessage(req);
              })
                 .then((r) => r.readings)
                 // Native types are what the catalog adds; the contract
                 // stands on Malloy's types without them.
                 .catch(() => ({}));
      const nativeTypes = new Map<string, Map<string, string>>();
      for (const t of tables) {
         const reading = (
            readings as Record<string, { columns?: unknown } | undefined>
         )[upstreamTableKey(t)];
         if (!reading || !Array.isArray(reading.columns)) continue;
         nativeTypes.set(
            inputKey(t.connectionName, t.table),
            new Map(
               (reading.columns as { name: string; nativeType: string }[]).map(
                  (c) => [c.name, c.nativeType],
               ),
            ),
         );
      }
      const contract = buildContract(
         reads,
         {
            table: (c, p) => jobInputs.table(c, p),
            sql: (c, name) => jobInputs.sqlSchema(c, name),
            nativeType: (c, p, column) =>
               nativeTypeOf(nativeTypes.get(inputKey(c, p)), column),
         },
         new Date(),
         currentRelease(),
      );
      // The main thread decodes the contract by these rules (a handle's
      // length, a field's depth): one it would refuse is no capture, never
      // a failed load.
      decodeContract(contract);
      const large = contractLarge(
         contract,
         job.inputs?.contractLargeColumns ?? DEFAULT_CONTRACT_LARGE_COLUMNS,
      );
      const findings = [
         ...(large ? [large] : []),
         ...reads.flatMap(virtualTypeConflict),
      ];
      return { contract, ...(findings.length > 0 ? { findings } : {}) };
   } catch (error) {
      // A declared type the check cannot declare: no capture, and the load
      // says which input and columns run unchecked.
      if (error instanceof ContractTypeUncheckedError) {
         return {
            captureError: errMessage(error),
            findings: [inputTypeUnchecked(error.unchecked)],
         };
      }
      return { captureError: errMessage(error) };
   }
}

/**
 * The reach of each source an `#(index)` dimension of this load's entities
 * plans is on, walked here so the main thread only matches and renders it
 * (`LoadPackageResult.indexReach`), against the plan this load derived
 * (none: no digest, and not known to store nothing), the extracts the
 * package declares (`holdsExtract`) counted. Undefined when no
 * model planned an indexed dimension. Never throws: a reach that could not
 * be read is unknown, and a failure here leaves the walk to the main thread.
 */
function workerIndexReach(
   packagePath: string,
   models: readonly SerializedModel[],
   buildPlan: WorkerBuildPlan | undefined,
   holdsExtract: boolean,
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
              holdsExtract,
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
 * The package's answers for its tables' text addresses, as a run's plan
 * reads them on the main thread (`Package.storedAddressPort`): its
 * definitions' texts and files read here, and each connection's stored
 * identity as the main thread read it from the connection as built
 * ({@link ConnectionMetadata.storedIdentity}), so the load addresses every
 * table as the run that builds it does.
 */
async function workerStoredAddressPort(
   job: Pick<
      LoadPackageRequest,
      | "packagePath"
      | "environmentName"
      | "packageName"
      | "version"
      | "overlay"
      | "replacement"
   >,
): Promise<StoredAddressPort> {
   // A compile dry-run's draft is the text its models compile: the
   // overlay's files, then the replacement over them.
   const draft = new Map<string, string>();
   for (const file of job.overlay ?? []) draft.set(file.modelPath, file.source);
   if (job.replacement) {
      draft.set(job.replacement.modelPath, job.replacement.source);
   }
   const port = await storedAddressFilesOf({
      packagePath: job.packagePath,
      environmentName: job.environmentName,
      packageName: job.packageName,
      versionId: job.version?.versionId,
      ...(job.version?.files ? { files: job.version.files } : {}),
      ...(draft.size > 0 ? { overlay: draft } : {}),
   });
   return {
      ...port,
      connectionIdentity: (name, connection) => {
         const identity = (connection as unknown as { storedIdentity?: string })
            .storedIdentity;
         if (identity === undefined) {
            throw new Error(`connection ${name} has no stored identity`);
         }
         return identity;
      },
   };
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
   /** The package and version its tables' text addresses are computed for. */
   job: Pick<
      LoadPackageRequest,
      | "packagePath"
      | "environmentName"
      | "packageName"
      | "version"
      | "overlay"
      | "replacement"
   >,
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
      const storedAddressPort = await workerStoredAddressPort(job);
      const finished = await collectPlanDiagnostics(diagnostics, () =>
         finishPackagePlan(parts, {
            getMalloyConnection: (name: string) =>
               malloyConfig.connections.lookupConnection(name),
            storedAddressPort,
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
               finished,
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
