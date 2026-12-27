// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The query use case REST (query.controller) and MCP (execute_query_tool)
 * share: one fixed sequence, so the two transports cannot drift on the steps
 * that decide what runs and what is recorded.
 *
 *   withAccessRecord → metadata parse → resolve the model (with the
 *   transport's early refusal and eager compile) → audit.version →
 *   query-metadata input → concurrency slot → runModelQuery, whose pipeline
 *   checks the request's shape (query_target.ts) once it is admitted
 *
 * What each transport decides for itself is an explicit option
 * ({@link QueryTransportOptions}): how a missing model is found and worded,
 * which result shape is built and byte-capped, whether the caller's
 * `#(authorize)` bypass is honored, and the label a refusal at the slot cap is
 * counted under. Shaping the answer (the REST `QueryResult`, the MCP
 * envelope) stays with the adapter.
 */

import type { GivenValue } from "@malloydata/malloy";
import { getQueryTimeoutMs } from "../config";
import {
   AccessDeniedError,
   BadRequestError,
   modelNotQueryable,
   StorageAccessDeniedError,
   SourceRefusedError,
} from "../errors";
import {
   boundSlotHold,
   type QuerySlotHandle,
   type QuerySlots,
} from "../service/query/query_concurrency";
import {
   type AccessIdentity,
   type AccessRecordBase,
   type QueryAudit,
   recordRefusal,
   runUnrecorded,
   withAccessRecord,
} from "../service/governance/access_record";
import type { Environment } from "../service/environment/environment";
import type { PackageLookup } from "../service/server_root/environment_ports";
import type { FilterParams } from "../service/governance/filter";
import type { Model } from "../service/package/model";
import type { Package } from "../service/package/package";
import { isAdHocRequest } from "../service/query/query_target";
import {
   buildQueryMetadataInput,
   parseQueryClass,
   parseSuppliedQueryMetadata,
   type QueryClass,
   type QueryMetadata,
} from "../service/connections/query_metadata";
import type { VersionRef } from "../service/core/identity";
import { resolveQueryModel, runModelQuery } from "./run_model_query";
import { assertAnnotationsWithinLimits } from "../service/compile/annotation_size";

/** What a query asks for, and of whom, as either transport received it. */
export interface QueryCommand {
   environmentName: string;
   packageName: string;
   modelPath: string;
   sourceName?: string;
   queryName?: string;
   query?: string;
   filterParams?: FilterParams;
   bypassFilters?: boolean;
   givens?: Record<string, GivenValue>;
   /** Unvalidated: a bad bag becomes a 400 inside the record, not a connector refusal. */
   queryMetadata?: unknown;
   queryClass?: unknown;
   /** The published version to query; absent means `latest`. */
   version?: VersionRef;
   /** Honored only when {@link QueryTransportOptions.honorBypassAuthorize} is set. */
   bypassAuthorize?: boolean;
   includeHiddenFilesAndSources?: boolean;
   /** Aborted when the client goes away: cancels the query, and the record says so. */
   clientSignal?: AbortSignal;
   /** The query's timeout, when it is not PUBLISHER_QUERY_TIMEOUT_MS (a value lookup's). */
   timeoutMs?: number;
   /**
    * The source an ad-hoc lookup the server writes itself enters (a value
    * lookup's), recorded as `requestedSource`. Never part of the query: ad-hoc
    * text names its own source, and a `sourceName` beside it is refused.
    */
   recordedSource?: string;
   /** The caller from the deployment's header and the trace id, for the access record. */
   identity: AccessIdentity;
}

/**
 * Find the environment, package and model a command names. `model` is
 * undefined when the package serves no such file; how that is refused is
 * {@link QueryTransportOptions}'. A thrown error is what the access record
 * classifies.
 */
type QueryModelResolver = (
   environmentStore: PackageLookup,
   command: QueryCommand,
) => Promise<{ environment: Environment; pkg: Package; model?: Model }>;

/** The named version of the package (`latest` when none is named), unrefused. */
export const resolveCommandModel: QueryModelResolver = (
   environmentStore,
   command,
) => resolveQueryModel(environmentStore, command);

/** Each transport's documented differences, stated rather than re-coded. */
export interface QueryTransportOptions {
   /** How the model is found. */
   resolveModel: QueryModelResolver;
   /**
    * The refusal for a package that serves no such model, thrown after the
    * answering version is recorded. Its wording is the transport's.
    */
   modelNotFound: (command: QueryCommand) => Error;
   /** The result shape the transport sends, so exactly that one is built and byte-capped. */
   shape: "compact" | "full";
   /**
    * Whether the command's `bypassAuthorize` reaches the model. False sends
    * an explicit `false` whatever the command carries.
    */
   honorBypassAuthorize: boolean;
   /**
    * Take the concurrency slot here, after the model resolves, under this
    * rejection label. Absent: no slot is taken here (a system query, or a
    * caller that holds one).
    */
   querySlotLabel?: string;
   /** Debug message logged when a connection's query-metadata layers cannot be read. */
   noLayersLogMessage: string;
   /** The surface a cancelled query is counted under (publisher_query_cancelled_total); `model` when absent. */
   surface?: "model" | "mcp";
   /**
    * Refuse a notebook as no queryable model, and refuse a missing model
    * while resolving, before the answering version is recorded (MCP).
    * Without it a notebook is queried as resolved and a missing model is
    * refused after the version is recorded (REST).
    */
   refuseNotebook?: boolean;
   /**
    * Compile the model while resolving, so a compile error is a setup
    * refusal rather than a failure partway through the query (MCP).
    */
   eagerCompile?: boolean;
   /**
    * Told of an error thrown while the model is resolved or eagerly
    * compiled, before it is rethrown, so the transport can word it as a
    * setup failure. Not told of the {@link modelNotFound} refusal.
    */
   onSetupError?: (error: unknown) => void;
   /**
    * A query the system issues for itself (the value-index build at package
    * load): no caller asked for it, so it is owed no access record. It sends
    * one set of givens to every model in a package, and Malloy refuses a
    * given the model does not declare, so each model gets only its own.
    */
   system?: boolean;
}

/** What {@link resolveQueryTarget} reads from a transport's options. */
export type QueryResolutionOptions = Pick<
   QueryTransportOptions,
   | "resolveModel"
   | "modelNotFound"
   | "refuseNotebook"
   | "eagerCompile"
   | "onSetupError"
>;

/**
 * The resolving step of {@link QueryUseCase.run}, on its own for a caller
 * that needs the model without running a query (value search): the
 * command's model, with the transport's early refusal and eager compile.
 */
export async function resolveQueryTarget(
   environmentStore: PackageLookup,
   command: QueryCommand,
   options: QueryResolutionOptions,
): Promise<{ environment: Environment; pkg: Package; model?: Model }> {
   let resolved: Awaited<ReturnType<QueryModelResolver>>;
   try {
      resolved = await options.resolveModel(environmentStore, command);
   } catch (error) {
      options.onSetupError?.(error);
      throw error;
   }
   const { model } = resolved;
   if (options.refuseNotebook && (!model || model.getType() === "notebook")) {
      throw options.modelNotFound(command);
   }
   // A file off the surface answers the query route's 404 whether or not it
   // compiles (ModelServing checks the surface first), so its compile error
   // is never surfaced here.
   if (
      options.eagerCompile &&
      model &&
      (command.includeHiddenFilesAndSources || model.isFileOnSurface())
   ) {
      try {
         // Surface a compilation error here rather than mid-query: the error
         // `getModel()` throws, without building and serializing the compiled
         // model it returns on success (a whole-modelDef walk per query).
         if (model.getType() === "model") {
            const compilationError = model.getCompilationError();
            if (compilationError) throw compilationError;
         } else {
            await model.getModel();
         }
      } catch (error) {
         options.onSetupError?.(error);
         throw error;
      }
   }
   return resolved;
}

/** The options REST's query route runs with. */
export const REST_QUERY_OPTIONS: Omit<QueryTransportOptions, "shape"> = {
   resolveModel: resolveCommandModel,
   // Worded exactly as Model.assertQueryBoundaryEarly's generic refusal, so
   // a 404 cannot tell a gated hidden file from a missing one.
   modelNotFound: ({ modelPath }) => modelNotQueryable(modelPath),
   // From the `x-publisher-bypass-authorize` header the route reads.
   honorBypassAuthorize: true,
   noLayersLogMessage: "No query-metadata layers for connection",
};

/** What a query answered, for the adapter to shape. */
interface QueryOutcome {
   pkg: Package;
   /** The version that answered; undefined for a package with no versions. */
   version: string | undefined;
   result: Awaited<ReturnType<typeof runModelQuery>>;
}

function accessBase({
   environmentName,
   packageName,
   modelPath,
   sourceName,
   queryName,
   query,
   recordedSource,
   identity,
}: Pick<
   QueryCommand,
   | "environmentName"
   | "packageName"
   | "modelPath"
   | "sourceName"
   | "queryName"
   | "query"
   | "recordedSource"
   | "identity"
>): AccessRecordBase {
   const requestedSource = sourceName || recordedSource;
   return {
      environment: environmentName,
      package: packageName,
      modelPath,
      // Only a string is recorded: a request carrying anything else is
      // refused (see assertOptionalStrings) and recorded without it.
      ...(typeof queryName === "string" && queryName ? { queryName } : {}),
      ...(typeof requestedSource === "string" && requestedSource
         ? { requestedSource }
         : {}),
      adHoc: isAdHocRequest({ query, sourceName, queryName }),
      ...identity,
   };
}

/** Refuse a `query`, `sourceName` or `queryName` that is present but not a string. */
function assertOptionalStrings(
   command: Pick<QueryCommand, "query" | "sourceName" | "queryName">,
): void {
   for (const field of ["query", "sourceName", "queryName"] as const) {
      const value: unknown = command[field];
      if (value !== undefined && value !== null && typeof value !== "string") {
         throw new BadRequestError(`${field} must be a string`);
      }
   }
}

export class QueryUseCase {
   constructor(
      private readonly environmentStore: PackageLookup,
      /** The process's slot pool; taken here when the transport names a label. */
      private readonly querySlots: QuerySlots,
   ) {}

   /**
    * Run a query and emit its access record (`access_record.ts`), on success
    * and on refusal alike. `present` shapes the answer for the transport; it
    * runs inside the record and while the slot is held, so a failure to
    * shape is recorded as the request's outcome.
    */
   run<T>(
      command: QueryCommand,
      options: QueryTransportOptions,
      present: (outcome: QueryOutcome) => T | Promise<T>,
   ): Promise<T> {
      const recorded = (run: (audit: QueryAudit) => Promise<T>) =>
         options.system
            ? runUnrecorded(run)
            : withAccessRecord(accessBase(command), command.clientSignal, run);
      return recorded(async (audit) => {
         // The transports pass the request body's fields through as they
         // arrived (MCP types them; REST does not): a non-string here is
         // the caller's mistake, refused as a 400 inside the record.
         assertOptionalStrings(command);
         assertAnnotationsWithinLimits(
            [command.query, command.sourceName, command.queryName].filter(
               (text): text is string => typeof text === "string",
            ),
         );

         let requestMetadata: QueryMetadata | undefined;
         let queryClass: QueryClass | undefined;
         try {
            requestMetadata = parseSuppliedQueryMetadata(command.queryMetadata);
            queryClass = parseQueryClass(command.queryClass);
         } catch (error) {
            throw new BadRequestError((error as Error).message);
         }

         const { environment, pkg, model } = await resolveQueryTarget(
            this.environmentStore,
            command,
            options,
         );
         const version = pkg.getVersionId();
         if (version) audit.version = version;
         if (!model) throw options.modelNotFound(command);
         // A file off the surface answers the boundary's 404 before a slot is
         // taken, so a full pool never tells a hidden file from a missing one.
         if (!command.includeHiddenFilesAndSources) model.assertFileOnSurface();

         const answer = async (timeoutMs: number | undefined): Promise<T> => {
            let querySlot: QuerySlotHandle | null = null;
            try {
               if (options.querySlotLabel !== undefined) {
                  // Let go at twice the query's own timeout if it never
                  // settles: a driver that ignores its abort would otherwise
                  // keep it for good. No timeout, no bound.
                  querySlot = boundSlotHold(
                     this.querySlots.tryAcquire(options.querySlotLabel),
                     options.querySlotLabel,
                     timeoutMs ?? getQueryTimeoutMs(),
                  );
               }
               const queryMetadataInput = buildQueryMetadataInput({
                  environmentName: command.environmentName,
                  environment,
                  pkg,
                  request: requestMetadata,
                  queryClass,
                  // The version that answered (latest when none was named),
                  // not the raw request value.
                  version,
                  noLayersLogMessage: options.noLayersLogMessage,
               });
               const result = await withStaleModelNamed(
                  environment,
                  command.packageName,
                  version,
                  () =>
                     withStorageRefusalJudged(environment, () =>
                        runModelQuery(audit, pkg, command.modelPath, model, {
                           sourceName: command.sourceName,
                           queryName: command.queryName,
                           query: command.query,
                           filterParams: command.filterParams,
                           bypassFilters: command.bypassFilters,
                           givens: options.system
                              ? declaredOnly(command.givens, model.getGivens())
                              : command.givens,
                           queryMetadataInput,
                           shape: options.shape,
                           bypassAuthorize: options.honorBypassAuthorize
                              ? command.bypassAuthorize
                              : false,
                           includeHiddenFilesAndSources:
                              command.includeHiddenFilesAndSources,
                           clientSignal: command.clientSignal,
                           timeoutMs,
                           surface: options.surface,
                        }),
                     ),
               );
               return await present({ pkg, version, result });
            } finally {
               // Idempotent, so a double-fault cannot double-decrement.
               querySlot?.release();
            }
         };
         const started = performance.now();
         try {
            return await answer(command.timeoutMs);
         } catch (error) {
            // An input it reads waits for its first check: with the slot
            // given back, wait for that check, then judge once more, also
            // when the wait ran out.
            if (
               !(error instanceof SourceRefusedError) ||
               error.finding.code !== "load-check-incomplete"
            ) {
               throw error;
            }
            const limitMs = command.timeoutMs ?? getQueryTimeoutMs();
            const leftMs = () =>
               limitMs > 0
                  ? Math.floor(limitMs - (performance.now() - started))
                  : undefined;
            await pkg.firstInputCheck(command.clientSignal, leftMs());
            const left = leftMs();
            if (
               command.clientSignal?.aborted ||
               (left !== undefined && left <= 0)
            ) {
               throw error;
            }
            return answer(left ?? command.timeoutMs);
         }
      });
   }

   /**
    * Record a request a transport refused before {@link run} was called, so
    * it is not the one request without a record.
    */
   recordRefusal(
      command: Pick<
         QueryCommand,
         | "environmentName"
         | "packageName"
         | "modelPath"
         | "sourceName"
         | "queryName"
         | "query"
         | "identity"
      >,
      error: Error,
   ): Promise<void> {
      return recordRefusal(accessBase(command), error);
   }
}

/** `givens` cut to the ones `declared` names; undefined when none are left. */
function declaredOnly(
   givens: Record<string, GivenValue> | undefined,
   declared: ReadonlyArray<{ name?: string }>,
): Record<string, GivenValue> | undefined {
   if (!givens) return undefined;
   const names = new Set(declared.map((g) => g.name));
   const kept = Object.entries(givens).filter(([name]) => names.has(name));
   return kept.length > 0 ? Object.fromEntries(kept) : undefined;
}

/**
 * Run `query`, judging a storage refusal it throws against `environment`: a
 * path the environment configures is the storage credentials' fault, any
 * other perhaps a path the query names (StorageAccessDeniedError.managed).
 */
async function withStorageRefusalJudged<T>(
   environment: Pick<Environment, "isConfiguredStorageUrl">,
   query: () => Promise<T>,
): Promise<T> {
   try {
      return await query();
   } catch (error) {
      if (
         error instanceof StorageAccessDeniedError &&
         error.url !== undefined
      ) {
         error.managed = environment.isConfiguredStorageUrl(error.url);
      }
      throw error;
   }
}

/**
 * Run `query`, and when it is refused (403) by a package whose last reload
 * failed, say so in the refusal: the package answers from the model compiled
 * before that reload, so the gate that refused may not be the one in its
 * files. Only that the reload failed, and when; never its error, which the
 * caller reads from `/status` `loadErrors`. The refusal itself is unchanged.
 */
async function withStaleModelNamed<T>(
   environment: Pick<Environment, "getRefusedReloads">,
   packageName: string,
   version: string | undefined,
   query: () => Promise<T>,
): Promise<T> {
   try {
      return await query();
   } catch (error) {
      if (error instanceof AccessDeniedError && version === undefined) {
         // Best effort: a failed lookup leaves the refusal as it was, never a 500.
         let stale: { failedAt: string } | undefined;
         try {
            stale = environment.getRefusedReloads().get(packageName);
         } catch {
            stale = undefined;
         }
         if (stale) {
            error.message +=
               ` Package "${packageName}" is answering from the model it compiled before its last reload, which failed at ${stale.failedAt}, so the access rules in force may not be the ones in its files.` +
               ` GET /api/v0/status (or get_status) lists that reload's error under loadErrors; fix the model and reload.`;
         }
      }
      throw error;
   }
}
