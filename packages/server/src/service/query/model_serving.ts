// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The query pipeline: one query against one model, served or live, with its
 * report. `Model.runQuery` hands its request here; the model supplies what it owns through {@link ModelServingHost}.
 *
 * A query runs in six stages, each a method below:
 *
 * 1. **pin**: the model's snapshot pinned once, so every leg, the run
 *    and the path report read the tables bound at one instant;
 * 2. **prepare**: the query boundary and the advisory pre-compile checks, the
 *    caller-text guards, filter injection, and the caller's own (live) compile;
 * 3. **route**: the legs for the pin (`makeLegs`), tried in order by the
 *    router, into one {@link Answer};
 * 4. **govern**: caller text that does not compile is settled, then
 *    `govern()`, the authority, on whatever answered;
 * 5. **run**: the governed runnable, with the manifest or virtual map the
 *    answer names, retried live when a stored read fails and every binding
 *    it read allows it;
 * 6. **report**: the caps, the metrics, the access record and the path report.
 */

import {
   surfaceOf,
   type SurfaceRule,
   withSurface,
} from "../governance/surface_view";
import type { LoadFinding } from "../inputs/binding_check";
import type { FitAnswer, Permit, Unread } from "../inputs/permit_proof";
import {
   refusalFindingFor,
   refusalOf,
   type InputVerdict,
   type CompiledQuery,
} from "../inputs/refusal";
import { sourceIDsReached, sourcesReached } from "../model/ir/reached_sources";
import {
   recordInputCheckWait,
   recordSourceRefused,
} from "../inputs/inputs_metrics";
import { unlessAborted } from "../core/unless_aborted";
import type { ModelFacts } from "../model/version_facts";
import { errorCodeOf } from "../../error_code";
import { queryTableReads, sourceReads } from "../model/ir/source_reads";
import {
   restoreTargetOutputMetadata,
   type LiveCall,
} from "../extracts/extract_result_metadata";
import {
   assertNoCallerRerootMarker,
   assertRefinementWhere,
   assertTimezoneReads,
   shownSQL,
   type ExtractQueryTarget,
} from "../extracts/extract_query_checks";
import { DUCKLAKE_CATALOG_UNAVAILABLE } from "../duckdb/ducklake_catalog_unavailable";
import {
   EMPTY_BUILD_MANIFEST,
   type GivenValue,
   MalloyError,
   type ModelDef,
   type ModelMaterializer,
   type QueryData,
   type QueryMaterializer,
} from "@malloydata/malloy";
import type * as Malloy from "@malloydata/malloy-interfaces";
import type { DataStyles } from "@malloydata/render";
import { lazyCounter, lazyHistogram } from "../../telemetry";
import {
   type ExtractRefusalReason,
   recordExtractRefusal,
   recordPinExcluded,
} from "../../materialization_metrics";
import { trace } from "@opentelemetry/api";
import {
   type ConsideredVariant,
   recordRouteDenied,
   recordVariantRouting,
   routeQuery,
} from "./query_router";
import type { ColumnTimezones } from "./result_timezones";
import {
   answerOf,
   queryPathFor,
   type QueryServingHost,
   recordingManifest,
   variantsOf,
} from "./query_serving";
import type { components } from "../../api";
import { getMaxQueryRows, getMaxResponseBytes } from "../../config";
import {
   AccessDeniedError,
   BadRequestError,
   ConnectionAuthError,
   ExtractCatalogUnreadableError,
   ExtractRefinementRefusedError,
   ExtractTimezoneRefusedError,
   IndexSourceUnbuiltError,
   ContractRequiredError,
   InputCheckPendingError,
   ModelCompilationError,
   ModelRefusedError,
   PayloadTooLargeError,
   ServiceUnavailableError,
   UnconfiguredConnectionError,
   SourceRefusedError,
   PackageManifestUnavailableError,
   StoredTableUnavailableError,
} from "../../errors";
import { logger } from "../../logger";
import {
   accessPathOf,
   summarizeQueryAccess,
   type QueryAudit,
} from "../governance/access_record";
import {
   manifestUnderCompilerKey,
   pin,
   pinNothing,
   type Pinned,
   type PinnedStore,
   readsByAddress,
   readsUnderCompilerKeys,
   type Snapshot,
   underCompilerKeys,
} from "../materialization/domain/binding";
import type { BuildManifest } from "../materialization/domain/types";
import {
   answeredWith,
   type Answer,
   canDegradeToLive,
   isDestinationCatalogUnavailableError,
   isStoredDecimalArithmeticError,
   isStoredSchemaError,
   liveFallbackAnswer,
   LIVE_ANSWER,
   type Leg,
   runManifestOf,
   type ServedFrom,
   servedFromOf,
} from "../materialization/serve/leg";
import { missingTableName, startsInputRecheck } from "../../relation_errors";
import {
   liveRoundsBigIntegersAsPostgres,
   type ResultRows,
   roundBigIntegersAsLive,
} from "./live_big_integers";
import {
   type Float4Shape,
   float4ColumnsByHandle,
   float4OutputShape,
   liveWritesFloat4AsPostgres,
   type ResultRows as Float4ResultRows,
   roundFloat4AsLive,
} from "./live_float4";
import type { Binding, TableRefusal } from "../materialization/domain/binding";
import {
   queryFieldUsagePaths,
   readPreparedQuery,
   resolveStructRef,
   resolveStructRefSource,
} from "../model/ir/prepared_query";
import { fieldAt, fieldNameOf } from "../model/ir/fields";
import { refusesPastBound } from "../materialization/domain/freshness";
import {
   tableExpiredFinding,
   leftOutWording,
   unplannedTableWhy,
   type UnservedTableCode,
} from "../inputs/binding_check";
import type {
   ServedCopyProblemReason,
   UnreadTable,
} from "../materialization/domain/source_decline";
import type { ServedCopyServe } from "../materialization/serve/served_copy_serve";
import { LegDecline } from "../materialization/domain/leg_decline";
import { neverPlanned } from "../materialization/domain/never_live";
import type { RefusedReason } from "../materialization/domain/types";
import type { ApiQueryPath } from "../materialization/serve/query_path";
import {
   assertNoAuthorizeTagLike,
   assertNoCallerAuthorizeAnnotation,
   assertNoCallerClassificationAnnotation,
} from "../governance/authorize";
import {
   buildFilterClause,
   filterHasValue,
   FilterValidationError,
   injectFilterRefinement,
   type FilterDefinition,
} from "../governance/filter";
import { type QueryRowLimitSource } from "./model_limits";
import {
   isGivenBindingFailure,
   isRuntimeGivenError,
} from "../governance/givens";
import {
   mapRunError,
   prepareAndRun,
   preparedSQL,
   serializeWithinCaps,
   type PreparedRun,
   type StatementUsageHook,
} from "./query_execution";
import { responseBytes } from "../connections/statement_usage";
import { type CallerRegion } from "../governance/caller_joins";
import type {
   ModelQueryMetadataInput,
   QueryMetadata,
} from "../connections/query_metadata";
import {
   BuildQueryCallerDependentError,
   type GovernRequest,
   type QueryGovernor,
} from "../governance/query_governor";
import { EXTRACT_GATE_REFUSAL } from "../materialization/domain/gate_refusal";
import type {
   BuildRunnable,
   CallerRunnable,
} from "../governance/governed_runnable";
import { buildPrepared } from "../governance/build_statement";

import {
   recordAuthorizeGuardRejection,
   recordRowLevelGateDecision,
   type AuthorizeGuardField,
} from "../governance/authorize_metrics";
import {
   compileErrorOf,
   multipleRunStatementsError,
   queryCompileError,
   runStatementCount,
} from "./model_query_compile";
import { quotedIdentifier } from "../core/malloy_text";
import { simulationActive } from "../core/simulation";
import { unbuiltIndexSource } from "./index_query_guard";
import {
   namesSource,
   refusedSourceName,
   sourceVisibility,
} from "./refused_source_name";
import type { QueryPrivileges, QueryRequest } from "./model_query_request";
import {
   isAdHocRequest,
   type QueryTarget,
   queryTargetOf,
} from "./query_target";
import {
   readExtractSoFar,
   recordingExtractReads,
   type ExtractRead,
} from "../extracts/extract_binding";
import { withPinnedExtracts } from "../extracts/extract_pin";

type ApiSource = components["schemas"]["Source"];
type ApiGiven = components["schemas"]["Given"];

const queryExecutionHistogram = lazyHistogram(
   "malloy_model_query_duration",
   "How long it takes to execute a Malloy model query",
);
/**
 * Warehouse bytes SCANNED by model queries, summed — not bytes billed (BigQuery
 * bills a 10MB minimum per query). A counter because the question is a sum over
 * a period; a histogram would need buckets spanning KB to TB.
 *
 * Only advances for backends that report the figure inline — today BigQuery
 * (`totalBytesProcessed`). Absent is not zero: Snowflake has bytes only in
 * `QUERY_HISTORY` (an extra round trip) and Postgres has none, so a sum across
 * connections understates every non-BigQuery one.
 */
const queryScannedBytesCounter = lazyCounter(
   "malloy_model_query_scanned_bytes",
   "Warehouse bytes scanned by Malloy model queries, where the backend reports them. NOT bytes billed: BigQuery bills a 10MB minimum per query, so spend exceeds this on small reads.",
   "By",
);

/** What {@link Model.runQuery} answers. */
export interface ModelQueryResults {
   result: Malloy.Result;
   /**
    * The JSON of the `responseShape` asked for, built once. Callers should
    * send this string: it is the bytes the byte cap measured, and a payload
    * too large to serialize surfaces here as a 413 rather than a bare 500.
    */
   serializedResult: string;
   compactResult: QueryData;
   /** The zone each timestamp column reads in, which `result` can lose; only when the request asks. */
   timezones?: ColumnTimezones;
   modelInfo: Malloy.ModelInfo;
   dataStyles: DataStyles;
   /** Row cap pushed into the SQL: the query's own LIMIT, else the default. */
   rowLimit: number;
   /** Which of those two the cap came from. */
   rowLimitSource: QueryRowLimitSource;
   /**
    * The `query_id` property attached to this query's statements, which is the
    * caller's join key into the backend's own query record. Null when no
    * metadata was attached.
    */
   queryCorrelationId: string | null;
   /**
    * How the answer was produced once the query reached the storage routing
    * decision; null when it never had a storage binding to consider. See
    * {@link ServedFrom} — `live_fallback` is a SUCCESS answered by the live
    * warehouse, so a caller must not read it as a storage hit.
    */
   servedFrom: ServedFrom | null;
   /** When the oldest check of an input behind the rows began; set only when it is overdue. */
   inputsCheckedAt?: string;
   /**
    * The path report (D1): what answered the query and why. Undefined only
    * when it could not be assembled; reporting never fails a query.
    */
   path?: ApiQueryPath;
   /**
    * Wall-clock ms from query handling through execution, excluding
    * serialization and transport; the span the query histogram records.
    */
   executionTimeMs: number;
   /**
    * Warehouse bytes this query SCANNED, when the backend reports it
    * (BigQuery today) — not bytes billed. Null means "not reported",
    * including a storage-served query; never read it as zero cost without
    * checking `servedFrom`. Named after Malloy's `runStats.queryCostBytes`,
    * which it carries verbatim.
    */
   queryCostBytes: number | null;
}

/**
 * How a query reached its stored answer, as the query metrics and the query
 * span both name it: `malloy.model.query.served_from` and, beside it,
 * `malloy.materialization.mode`. A simulated table's answer is never a
 * stored hit (its rows came from live), so it carries no `served_from`, only
 * its mode.
 */
function servedFromAttributes(args: {
   servedFrom?: ServedFrom;
   mode?: Snapshot["mode"];
}): Record<string, string> {
   return {
      ...(args.servedFrom && args.mode !== "simulated"
         ? { "malloy.model.query.served_from": args.servedFrom }
         : {}),
      ...(args.servedFrom && args.mode
         ? { "malloy.materialization.mode": args.mode }
         : {}),
   };
}

/**
 * The query's name and source as the caller made the call (a view target's
 * call re-rooted on its copy keeps its own), for the query's span only:
 * author-chosen names stay off the query metrics' labels.
 */
export function queryNameAttributes(
   request: Pick<QueryRequest, "queryName" | "sourceName">,
   viewCall?: ViewCall,
): Record<string, string> {
   const called = viewCall && "view" in viewCall ? viewCall : undefined;
   const name = called?.view ?? request.queryName;
   const source = called?.source ?? request.sourceName;
   return {
      ...(name ? { "malloy.model.query.name": name } : {}),
      ...(source ? { "malloy.model.query.source": source } : {}),
   };
}

/**
 * The query span's attributes for an answered query: the metrics' (see
 * {@link servedFromAttributes}) and what the answer was measured on, which
 * the metrics leave out.
 */
export function querySpanAttributes(args: {
   servedFrom?: ServedFrom;
   mode?: Snapshot["mode"];
   measuredOn?: "table" | "live";
}): Record<string, string> {
   return {
      ...servedFromAttributes(args),
      ...(args.servedFrom && args.measuredOn
         ? { "malloy.model.query.measured_on": args.measuredOn }
         : {}),
   };
}

/**
 * `pinned`, counting each built table a lookup finds left out
 * (`publisher_materialization_pin_excluded_total`), once per table per
 * query: the legs look a source up more than once. A simulated table was
 * never built, so none is counted.
 */
export function countingExclusions(pinned: Pinned): Pinned {
   const counted = new Set<Binding>();
   return Object.freeze({
      get snapshot() {
         return pinned.snapshot;
      },
      get asOf() {
         return pinned.asOf;
      },
      get fresh() {
         return pinned.fresh;
      },
      get compilerManifest() {
         return pinned.compilerManifest;
      },
      get hasEntries() {
         return pinned.hasEntries;
      },
      serves: (binding: Binding) => pinned.serves(binding),
      isStale: (binding: Binding) => pinned.isStale(binding),
      get store() {
         return pinned.store;
      },
      tableFor(sourceID: string, kind: Parameters<Pinned["tableFor"]>[1]) {
         const lookup = pinned.tableFor(sourceID, kind);
         if (
            lookup.state === "expired" &&
            pinned.snapshot.mode !== "simulated" &&
            !counted.has(lookup.binding)
         ) {
            counted.add(lookup.binding);
            recordPinExcluded("expired");
         }
         return lookup;
      },
   });
}

type PermitAnswer = Awaited<
   ReturnType<NonNullable<ModelServingHost["askPermit"]>>
>;

/** `asked`, until `signal` ends the query. The check that it may wait for goes on. */
async function waitedFor<Answer extends PermitAnswer | FitAnswer<LoadFinding>>(
   asked: Promise<Answer>,
   signal: AbortSignal | undefined,
): Promise<Answer> {
   const since = performance.now();
   let outcome: Parameters<typeof recordInputCheckWait>[0] = "left";
   try {
      const answer = await unlessAborted(asked, signal);
      outcome =
         "permit" in answer
            ? "permitted"
            : "waiting" in answer
              ? "pending"
              : "refused";
      return answer;
   } finally {
      if (outcome !== "left" || signal?.aborted) {
         recordInputCheckWait(outcome, (performance.now() - since) / 1000);
      }
   }
}

/** The source a compiled query runs on, as its text or the model names it. */
function queriedSourceName(
   query: unknown,
   request: QueryRequest,
): string | undefined {
   const ref = (query as { structRef?: unknown } | undefined)?.structRef;
   if (typeof ref === "string") return ref;
   // Not its `name`, which names the table.
   const { as } = (ref ?? {}) as { as?: unknown };
   return typeof as === "string" ? as : request.sourceName;
}

/** A stored table that cannot answer, before the caller is told of it. */
interface UnnamedTable {
   /** Its own source, where it is known. */
   readonly sourceName?: string;
   /** Each source that it stores: another of the file can have the same name. */
   readonly sourceIDs?: readonly string[];
   readonly address?: string;
   /** Whether the table is a named query's. */
   readonly storedQuery?: boolean;
   /** What it is held for, where it may answer live itself. */
   readonly heldFor?: readonly string[];
}

/** What the pipeline reads from the model that owns the query. */
export interface ModelServingHost {
   /**
    * The package copy's input verdicts (docs/inputs.md, §5): a query that
    * reaches a refused handle answers 409 `SOURCE_REFUSED`. Absent, or
    * undefined, when nothing is refused.
    */
   inputVerdicts?(): ReadonlyMap<string, InputVerdict> | undefined;
   /**
    * Where no permit is asked: what says whether the connections that a query reads
    * still fit what its package was loaded for, in the form of {@link askPermit}.
    * Undefined while every one does, which the settings alone say.
    */
   askFit?():
      | ((
           compiled: CompiledQuery,
           asker: { sourceName: string | undefined; runs: boolean },
        ) => Promise<FitAnswer<LoadFinding>>)
      | undefined;
   /**
    * Asks for the permit to run a query that reaches what `compiled` does
    * (inputs/permit.ts), called only once the gates have admitted its caller.
    * `refused` is in the caller's form. Present, it decides in place of
    * {@link inputVerdicts}. `runs` is false when its SQL is only shown.
    */
   askPermit?(
      compiled: CompiledQuery & {
         /** The model's, or `undefined` for none. */
         givens: unknown;
      },
      asker: {
         /** The source the query is on, where its caller may be told of it. */
         sourceName: string | undefined;
         /** The source it is on, for the server's log. */
         queried?: string;
         /** Whether it will run; a compile that only shows its SQL does not. */
         runs: boolean;
         /** The stored tables that it answers from, though a bind has moved on since. */
         pinned?: Pick<Snapshot, "bindings" | "entries">;
      },
   ): Promise<
      | { permit: Permit; checkedAt?: Date }
      | { refused: LoadFinding }
      | { waiting: true; unread?: Unread }
      /** The server answers by a named contract alone, and has none. */
      | { contractRequired: true }
   >;
   /**
    * A query the warehouse rejected because what it read does not exist:
    * the version's inputs are checked again, in the background, when the
    * version enforces a contract (the package decides).
    */
   onWarehouseRejection?(
      compiled: () => Promise<CompiledQuery & { givens: unknown }>,
   ): void;
   /** The `sourceID`s `struct` derives from, itself first (materialization's source map). */
   sourceChainOf?(struct: unknown, modelDef: unknown): readonly string[];
   /** Every source that what a query reads is built on, whatever file declares it. */
   sourcesBuiltOn?(
      reads: Parameters<ServedCopyServe["sourcesBuiltOn"]>[0],
   ): ReadonlySet<string>;
   /**
    * The package's extract targets, as a query's checks read them
    * (extracts/extract_query_checks.ts); empty, or absent, with none.
    */
   extractQueryTargets?(): readonly ExtractQueryTarget[];
   readonly packageName: string;
   readonly modelPath: string;
   readonly governor: QueryGovernor;
   compilationError(): MalloyError | Error | undefined;
   /**
    * Refuse a file off the package's published surface with the boundary's
    * 404 (`Model.assertFileOnSurface`): decided from the package's surface
    * alone, so it is asked before this file's compile error is.
    */
   assertFileOnSurface(): void;
   modelMaterializer(): ModelMaterializer | undefined;
   modelDef(): ModelDef | undefined;
   /** The version's facts of the model, for a query compiled against it; undefined for any other. */
   factsFor(runnable: QueryMaterializer): ModelFacts | undefined;
   /** The model that the package compiled for the file at `url`. */
   siblingModelDef?(url: string): unknown;
   /** Whether a stored table of `snapshot` may answer, for the access rules on the query. */
   storedMayAnswer(
      runnable: QueryMaterializer,
      bypassesGates: boolean,
      snapshot: Snapshot,
   ): Promise<boolean>;
   modelInfo(): Malloy.ModelInfo | undefined;
   dataStyles(): DataStyles;
   sources(): ApiSource[] | undefined;
   givens(): ApiGiven[] | undefined;
   /** Every table the model serves now; pinned once per query. */
   snapshot(): Snapshot;
   /** See ModelPolicy.reportIncompatible. */
   reportIncompatible(handles: readonly string[]): void;
   /** The model's served copy now (captured once per query). */
   servedCopy(): ServedCopyServe;
   /** The legs for one pin (`makeLegs`), around `servedCopy`. */
   legs(pinned: Pinned, servedCopy: ServedCopyServe): readonly Leg[];
   /** What the path report reads of the model, around `servedCopy`. */
   servingHost(servedCopy: ServedCopyServe): QueryServingHost;
   /** Whether the view or query leg is on (the path report then names the called view or query). */
   persistedViewsEnabled(): boolean;
   /** `manifest` with the rollups' own entries removed. */
   withoutPreaggregateEntries(
      manifest: BuildManifest | undefined,
   ): BuildManifest | undefined;
   ensureSharedQueryModel(materializer: ModelMaterializer): Promise<void>;
   getFilters(sourceName: string): FilterDefinition[];
   assertFilterGivens(givens: Record<string, GivenValue> | undefined): void;
   assertQueryBoundaryEarly(
      sourceName?: string,
      queryName?: string,
      query?: string,
   ): "cleared" | "deferred";
   /**
    * The refusal for caller text that did not compile and names a source the
    * caller may not query (the boundary's 404), or undefined when the
    * compiler's own problems may be shown.
    */
   unqueryableTextRefusal(
      query: string,
      compileError: MalloyError,
   ): Error | undefined;
   /** The rule caller text compiles under (`Model.surfaceRule`); absent, the whole model. */
   surfaceRule?(): SurfaceRule | undefined;
   resolveQueryMetadata(
      input: ModelQueryMetadataInput | undefined,
      connectionName: string | undefined,
      sourceName?: string,
   ): QueryMetadata | undefined;
}

/** What admission settled before anything compiled. */
interface Admitted {
   /** The boundary's early answer; "deferred" is settled on the compile. */
   readonly boundary: "cleared" | "deferred";
   /** The caller's own text; its joins are checked as extra run targets. */
   readonly callerRegion: CallerRegion | undefined;
   /** The run target the advisory checks resolved before compiling. */
   readonly earlySource: string | undefined;
}

/** The caller's query, compiled live. */
interface Prepared {
   /** The text the router saw: the caller's, with any filter injected. */
   readonly queryString: string;
   /** The caller's own compile; the run-time live retry runs it. */
   readonly liveRunnable: QueryMaterializer;
   /** See filterGivensToModelSurface. */
   readonly surfaceGivens: Record<string, GivenValue> | undefined;
}

/** The query as governance left it. */
interface Governed {
   readonly runnable: CallerRunnable;
   /** The query over the author's own model. */
   readonly live: QueryMaterializer;
   readonly request: GovernRequest;
   readonly decision: Awaited<ReturnType<QueryGovernor["govern"]>>["decision"];
   readonly compiledSource: string | undefined;
}

/** What the run produced, and the answer as the run left it. */
interface Ran {
   readonly run: PreparedRun;
   readonly answer: Answer;
   readonly executionTime: number;
   /** The caps the run was held to, which the result is held to too. */
   readonly maxRows: number;
   readonly maxBytes: number;
   /**
    * A routed answer's: what its rows, latency and cost were measured on,
    * the table that answered or live (a simulated table, a fallback).
    */
   readonly measuredOn?: "table" | "live";
   /** A routed answer's: the SQL that reads its table (`path.servedBy.tableSql`). */
   readonly tableSql?: string;
   /** The extract generations the run's statements read (`path.servedBy.extracts`). */
   readonly extractReads?: readonly ExtractRead[];
}

/** What a routed answer's run reads, as the run stage resolved it. */
interface RoutedRead {
   readonly effectiveBuildManifest: BuildManifest | undefined;
   readonly runManifest: BuildManifest | undefined;
   readonly keyedTable: Parameters<typeof readsByAddress>[1];
   /**
    * The addresses a run over `effectiveBuildManifest` read, from the
    * entries it recorded under `runManifest`: under the same filing.
    */
   readonly readsOf: (
      read: ReadonlySet<string>,
      runManifest: BuildManifest | undefined,
   ) => ReadonlySet<string>;
}

/** A call of an extract's view target, as the run reads it. */
type ViewCall =
   | {
        /** Re-rooted on its copy: the call's drill metadata as live gives it. */
        live: Promise<LiveCall | undefined>;
        /** The target's source, by name, whose `#(filter)`s the call takes. */
        source: string;
        /** The view the caller called, as it named it. */
        view: string;
     }
   | {
        /**
         * Refused, naming its target: answered only after the boundary and
         * the gates admit the caller's query as written.
         */
        refused: Error;
     };

/** The query's request fields and privileges, read once. */
interface QueryContext {
   readonly audit: QueryAudit;
   readonly request: QueryRequest;
   /**
    * What the request runs, by the one rule (query_target.ts). Read only
    * once the surface check and `#(authorize)` admit the request: a
    * malformed request to a file off the surface, or to a source whose
    * `#(authorize)` denies the caller, answers that refusal, never the
    * shape's 400. A row-level gate (`#(access_filter)`) is decided later, in
    * `govern`, after the shape.
    */
   readonly target: QueryTarget;
   readonly privileges: QueryPrivileges;
   readonly startTime: number;
   /**
    * A call of an extract's view target: re-rooted on its copy, with the
    * call's drill metadata as live gives it (extract_result_metadata.ts),
    * read while the query runs, and the target's source, whose `#(filter)`s
    * the call takes as live does; or refused once the gates admit it.
    */
   readonly viewCall?: ViewCall;
   /**
    * How the pinned tables came to be (`Snapshot.mode`), once pinned: on
    * every metric, so a simulated table's answer is never counted as a
    * stored one.
    */
   mode?: Snapshot["mode"];
   /** Set by the permit of the leg that answers: its `inputsCheckedAt`. */
   inputsCheckedAt?: Date;
}

/** A query's context before admission: its shape is not read yet. */
type AdmissionContext = Omit<QueryContext, "target">;

/**
 * `servedBy`, unless the query read extracts: then it was answered by them,
 * their tables the only answer its readers get (docs/extracts.md, "The path
 * report"), and the report is `kind: extract` with each one listed. A
 * database table that answered beside them (a mixed answer) is listed too, by
 * its `tableId`, `origin`, `tier`, how it was read and whether it was
 * stale; its `dataAsOf` is left
 * out, since each extract carries its own. A stored attempt that fell back
 * live is not a table that answered, so nothing of it carries over.
 */
export function servedByExtracts(
   servedBy: ApiQueryPath["servedBy"],
   extractReads: readonly ExtractRead[] | undefined,
   mode: QueryContext["mode"],
): ApiQueryPath["servedBy"] {
   if (!extractReads || extractReads.length === 0) return servedBy;
   const table =
      servedBy.kind !== "live" && servedBy.measuredOn !== "live"
         ? {
              ...(servedBy.tableId ? { tableId: servedBy.tableId } : {}),
              ...(servedBy.origin ? { origin: servedBy.origin } : {}),
              ...(servedBy.tier ? { tier: servedBy.tier } : {}),
              ...(servedBy.via ? { via: servedBy.via } : {}),
              ...(servedBy.tableSql ? { tableSql: servedBy.tableSql } : {}),
              // A table read past its window, beside the extracts.
              ...(servedBy.stale ? { stale: true as const } : {}),
           }
         : {};
   return {
      kind: "extract",
      extracts: [...extractReads],
      ...table,
      ...(mode ? { mode } : {}),
   };
}

/** What labels a query's sample on the query histogram. */
interface QueryMetricArgs {
   environment?: string;
   /** `rejected`: a request malformed before anything compiled, kept out of `error` so the error rate means failed queries. */
   status: "success" | "error" | "rejected";
   connection?: string;
   servedFrom?: ServedFrom;
   /** How the package's tables came to be, once pinned. */
   mode?: Snapshot["mode"];
}

function queryMetricAttributes(
   model: { modelPath: string; packageName: string },
   args: QueryMetricArgs,
): Record<string, string | number | undefined> {
   return {
      "malloy.model.path": model.modelPath,
      "malloy.package": model.packageName,
      "malloy.model.query.status": args.status,
      ...(args.environment ? { "malloy.environment": args.environment } : {}),
      ...(args.connection
         ? { "malloy.model.query.connection": args.connection }
         : {}),
      // No `measured_on`: on this histogram it follows from `served_from`
      // and `mode` (live exactly when live_fallback or simulated), and
      // would double its series. The query's span carries it.
      ...servedFromAttributes(args),
   };
}

/**
 * What `request` runs ({@link queryTargetOf}), or its 400, counted once on
 * the query histogram as `rejected` under the model's labels. Called by the
 * pipeline once the surface check and `#(authorize)` admit the request, so
 * a malformed request to a file off the surface, or to a source whose
 * `#(authorize)` denies the caller, answers that refusal and is not counted.
 * A row-level gate (`#(access_filter)`) is decided after it, in `govern`.
 */
function countedQueryTarget(
   request: Pick<QueryRequest, "query" | "sourceName" | "queryName">,
   model: { modelPath: string; packageName: string; environment?: string },
   startTime: number = performance.now(),
): QueryTarget {
   try {
      return queryTargetOf(request);
   } catch (error) {
      queryExecutionHistogram().record(
         performance.now() - startTime,
         queryMetricAttributes(model, {
            environment: model.environment,
            status: "rejected",
         }),
      );
      throw error;
   }
}

/**
 * Each leg that could apply and did not answer, with each code that it, or a table it
 * tried, was skipped by: `served: served_copy_stale`. It names no table.
 */
function legsSkipped(considered: readonly ConsideredVariant[]): string[] {
   return considered
      .filter((c) => c.reason !== "not_applicable")
      .map((c) => {
         const codes = [c, ...Object.values(c.members ?? {})].map(
            ({ code }) => code ?? c.reason ?? "skipped",
         );
         return `${c.kind}: ${[...new Set(codes)].join(", ")}`;
      });
}

export class ModelServing {
   constructor(private readonly host: ModelServingHost) {}

   /**
    * Run one query: pin, prepare, route, govern, run, report. A refusal an
    * extract gives it is counted ({@link extractRefusalReasonOf}).
    */
   async run(
      audit: QueryAudit,
      request: QueryRequest,
      privileges: QueryPrivileges,
      viewCall?: ViewCall,
   ): Promise<ModelQueryResults> {
      trace
         .getActiveSpan()
         ?.setAttributes(queryNameAttributes(request, viewCall));
      // Caller text, on every leg, compiles against the published surface,
      // so a name off it reads as one the model does not declare
      // (surface_view.ts); a request that may reach hidden names sees all.
      const rule = privileges.includeHiddenFilesAndSources
         ? undefined
         : this.host.surfaceRule?.();
      try {
         return await withSurface(rule, () =>
            this.runQuery(audit, request, privileges, viewCall),
         );
      } catch (error) {
         const reason = extractRefusalReasonOf(error);
         if (reason) recordExtractRefusal(reason);
         throw error;
      }
   }

   private async runQuery(
      audit: QueryAudit,
      request: QueryRequest,
      privileges: QueryPrivileges,
      viewCall?: ViewCall,
   ): Promise<ModelQueryResults> {
      // A stored table is read only by a leg that reports it in the path
      // report: the served copy, the rollup leg or the view leg. The live
      // compile reads none (see the run stage's manifests).
      const servedCopy = this.host.servedCopy();
      const admission: AdmissionContext = {
         audit,
         request,
         privileges,
         startTime: performance.now(),
         ...(viewCall ? { viewCall } : {}),
      };
      // A file off the surface answers the boundary's 404 whether or not it
      // compiles, so its compile error is never the answer.
      if (!privileges.includeHiddenFilesAndSources) {
         this.host.assertFileOnSurface();
      }
      this.assertCompiled();
      if (
         !this.host.modelMaterializer() ||
         !this.host.modelDef() ||
         !this.host.modelInfo()
      )
         throw new BadRequestError("Model has no queryable entities.");
      const pinned = this.pin();
      // Every statement reads the extract generations pinned with the
      // database tables, at the same instant.
      return withPinnedExtracts(pinned, async () => {
         // Under simulation nothing real is bound anywhere on the server, so a
         // table any query routes to is a simulated one, whatever its snapshot
         // says: its routed SQL must never run.
         admission.mode = simulationActive()
            ? "simulated"
            : pinned.snapshot.mode;
         // Without rollup entries, for the persisted-view leg's variant.
         const viewManifest = this.host.withoutPreaggregateEntries(
            pinnedManifest(pinned),
         );
         const admitted = await this.admit(admission);
         // The request's shape, checked (and counted) only once it is
         // admitted, as the query route always has.
         const ctx: QueryContext = Object.assign(admission, {
            target: this.targetOf(request, admission.startTime),
         });
         let prepared: Prepared;
         let answer: Answer;
         // Query parsing errors from the compile and the route map to a 400.
         try {
            prepared = await this.prepare(ctx);
            answer = await this.route(
               ctx,
               prepared,
               pinned,
               admitted,
               servedCopy,
            );
         } catch (error) {
            throw this.preparationError(ctx, error);
         }
         const governed = await this.govern(ctx, admitted, prepared, answer);
         // After the gates, so a denied caller learns nothing of the target.
         if (ctx.viewCall && "refused" in ctx.viewCall) {
            throw ctx.viewCall.refused;
         }
         // After the gates, and before any statement runs: a source whose
         // input fails its binding check answers 409, and nothing reaches the
         // warehouse (docs/inputs.md, §5).
         await this.assertNotRefused(ctx, prepared, answer, pinned);
         await this.assertExtractReads(prepared);
         await this.refuseUnbuiltIndexSource(ctx, {
            pinned,
            prepared,
            answer,
            governed,
            servedCopy,
         });
         // The extract generations its statements read, for the path report.
         const { value: executed, reads: extractReads } =
            await recordingExtractReads(() =>
               this.execute(ctx, {
                  pinned,
                  viewManifest,
                  admitted,
                  prepared,
                  answer,
                  governed,
               }),
            );
         const ran: Ran = { ...executed, extractReads };
         try {
            return await this.report(ctx, {
               pinned,
               prepared,
               governed,
               ran,
               servedCopy,
            });
         } finally {
            // Emitted with the response's size in report(); here only when report
            // threw first (a cap refused the result), so the statement still has
            // its record.
            ran.run.usage?.emit();
         }
      });
   }

   // ---- Stage 1: pin ----------------------------------------------------

   /**
    * Pinned once, before routing: every leg, the run and the path
    * report read the tables bound now, at this instant, so a rebind or a
    * window crossed mid-query cannot split the query.
    */
   private pin(): Pinned {
      return countingExclusions(pin(this.host.snapshot(), new Date()));
   }

   // ---- Stage 2: prepare ------------------------------------------------

   /** The compile failure every query on this model answers with. */
   private assertCompiled(): void {
      const compilationError = this.host.compilationError();
      if (compilationError) {
         // Re-throw MalloyError and ModelCompilationError as-is (they map to
         // 400/424), a file the load refused (409 MODEL_REFUSED), and one
         // with a table that could not be read (503, or 424 for a connection
         // that is not configured or whose stored secret cannot be decrypted).
         if (
            compilationError instanceof MalloyError ||
            compilationError instanceof ModelCompilationError ||
            compilationError instanceof ModelRefusedError ||
            compilationError instanceof ServiceUnavailableError ||
            compilationError instanceof UnconfiguredConnectionError ||
            compilationError instanceof ConnectionAuthError
         ) {
            throw compilationError;
         }
         // For other compilation errors, wrap as BadRequestError (400)
         throw new BadRequestError(
            `Model compilation failed: ${compilationError.message}`,
         );
      }
   }

   /**
    * Query boundary FIRST (404), before authorize and compilation, so a
    * non-queryable source's schema cannot be probed. "deferred" is settled by
    * the compiled backstop in the govern stage. Then the advisory pre-compile
    * checks (`OracleGuard`): a refused caller hears the gate's 403 or the
    * boundary's 404 before any compile error could describe the source. Never
    * the authority; `govern` is.
    */
   private async admit(ctx: AdmissionContext): Promise<Admitted> {
      const { sourceName, queryName, query, givens } = ctx.request;
      const { bypassAuthorize, includeHiddenFilesAndSources } = ctx.privileges;
      const boundary = includeHiddenFilesAndSources
         ? "cleared"
         : this.host.assertQueryBoundaryEarly(sourceName, queryName, query);
      // Text carrying an annotation is left to the forgery rejecter below.
      const callerRegion: CallerRegion | undefined =
         query && isAdHocRequest(ctx.request)
            ? { kind: "query", text: query }
            : undefined;
      const { earlySource } =
         await this.host.governor.oracle.beforeQueryCompile({
            sourceName,
            queryName,
            query,
            givens,
            bypassAuthorize,
            callerRegion,
         });
      return { boundary, callerRegion, earlySource };
   }

   /**
    * The caller's query compiled live: the caller-text guards, the text the
    * router sees, `#(filter)` injection and its bind check.
    */
   private async prepare(ctx: QueryContext): Promise<Prepared> {
      const { givens } = ctx.request;
      assertNoCallerAnnotations(ctx.request);
      if (ctx.request.query) assertNoCallerRerootMarker(ctx.request.query);
      let queryString = this.queryStringOf(ctx);
      const injected = this.injectFilters(ctx, queryString);
      queryString = injected.queryString;

      // Restricted mode keeps untrusted text inside the model's surface: it
      // rejects `import`, raw `connection.table(...)`/`.sql(...)`, raw-SQL
      // functions, and `##!` flags. Only author text, never a caller's, uses
      // the unrestricted `loadQuery`.
      const materializer = await surfaceOf(this.host.modelMaterializer()!);
      await this.host.ensureSharedQueryModel(materializer);
      const runnable = materializer.loadRestrictedQuery(queryString);
      const governor = this.host.governor;
      const surfaceGivens = governor.filterGivensToModelSurface(
         givens,
         await governor.givenNamesReadByQuery(runnable, givens),
      );

      // An injected `#(filter)` reads its dimension by NAME, so a caller's
      // own `rename:`/`except:` can rebind it to another column; check
      // against the struct actually compiled.
      if (
         injected.filters &&
         injected.filters.length > 0 &&
         injected.sourceName
      ) {
         // Prepare first, unguarded, so a genuine compile failure surfaces
         // as itself rather than as the bind check's fail-closed 403.
         await runnable.getPreparedQuery();
         await governor.assertFilterAnnotationsBindToDeclaringSource(
            runnable,
            injected.sourceName,
            injected.filters,
         );
      }
      return { queryString, liveRunnable: runnable, surfaceGivens };
   }

   /**
    * 409 `SOURCE_REFUSED` when no binding satisfies the queried source's
    * contract (docs/inputs.md, §5, "A source is refused only when no binding
    * satisfies its contract"):
    *
    * - A query a stored table answers (the served copy, a rollup, a
    *   persisted view or query, routed above) is checked on that answer's
    *   own compile: a table within its freshness bound keeps serving over a
    *   refused upstream, and only a relation the answer itself still reads
    *   live (a join the table does not store) can refuse it.
    * - A query answered live is refused when a stored table on the queried
    *   source's chain is past its bound and its `freshness.fallback` refuses
    *   (`refuse`), with `load-table-expired`; and
    *   when it reaches an input bound to the refusal provider (through its
    *   source, any source it extends or joins, or any source it names): a
    *   `live` fallback answers live only over a bound upstream.
    *
    * Refusal is whole-source: a query that reads none of the refused input's
    * columns is refused too.
    *
    * With models that were compiled before the bind, a query is also refused as a
    * whole ({@link assertWholeQueryAnswers}), and a refused input comes first: no
    * rebuild repairs that.
    */
   private async assertNotRefused(
      ctx: QueryContext,
      prepared: Prepared,
      answer: Answer,
      pinned: Pinned,
      /** The live run gives the rows of a simulated table that answers the query. */
      forSimulated = false,
   ): Promise<void> {
      const { liveRunnable } = prepared;
      const runnable =
         answer.leg === "live" ? liveRunnable : answer.answer.runnable;
      const held = await this.heldOnWarehouse(ctx, prepared, answer, pinned);
      // A refusal that nothing clears comes before one to retry.
      if (held?.unplanned && neverPlanned(held.unplanned)) {
         throw await this.unservedError(ctx, held, liveRunnable, pinned);
      }
      if (!pinned.snapshot.models) {
         await this.assertNotExpired(
            ctx,
            runnable,
            liveRunnable,
            pinned,
            answer,
            held,
            forSimulated,
         );
         await this.assertRunnableNotRefused(
            ctx,
            runnable,
            liveRunnable,
            pinned,
         );
         return;
      }
      await this.assertRunnableNotRefused(ctx, runnable, liveRunnable, pinned);
      await this.assertWholeQueryAnswers(
         ctx,
         runnable,
         liveRunnable,
         pinned,
         answer,
         forSimulated,
      );
      await this.assertNotExpired(
         ctx,
         runnable,
         liveRunnable,
         pinned,
         answer,
         held,
      );
   }

   /**
    * Refuse what the choice for the whole query does (serve/whole_query.ts), of a
    * query that the file's form or its own model answers.
    */
   private async assertWholeQueryAnswers(
      ctx: QueryContext,
      runnable: QueryMaterializer,
      live: QueryMaterializer,
      pinned: Pinned,
      answer: Answer,
      forSimulated: boolean,
   ): Promise<void> {
      if (answer.leg !== "live" && answer.leg !== "served") return;
      // Where every source may answer live, nothing is refused.
      const { snapshot, store } = pinned;
      const refuses = [...snapshot.handles.values()].some(
         (h) => h.kind === "stored" && store.refusalAt(h.address),
      );
      if (!refuses) return;
      const compiled = await compiledQueryOf(runnable);
      const choice = await this.host.servedCopy().choiceFor(pinned, {
         sourceIDs: this.sourcesReached(ctx, compiled, answer, pinned),
         live: answer.leg === "live" && !forSimulated,
      });
      if ("unavailable" in choice) {
         const { sourceName, state } = choice.unavailable;
         logger.info(
            state === "unread"
               ? "A query waits for its version's manifest to be read"
               : "A query waits for a stored table to be rebuilt",
            { modelPath: this.host.modelPath, table: sourceName, state },
         );
         const named = await this.nameOfTable(ctx, choice.unavailable, live);
         throw state === "unread"
            ? new PackageManifestUnavailableError(named)
            : new StoredTableUnavailableError(named);
      }
      if ("refused" in choice) {
         const { code, reason, unread, unplanned } = choice.refused;
         throw await this.expiredError(
            ctx,
            choice.refused,
            live,
            pinned.asOf,
            code,
            reason || unread ? unreadTableWhy(reason, unread) : undefined,
            unplanned,
         );
      }
   }

   /**
    * Every source, by `sourceID`, that a compiled query reaches, and what those are
    * built on, up to a source that a table answers.
    */
   private sourcesReached(
      ctx: QueryContext,
      {
         query,
         modelDef = this.host.modelDef(),
      }: Awaited<ReturnType<typeof compiledQueryOf>>,
      answer: Answer,
      pinned: Pinned,
   ): ReadonlySet<string> {
      const contents = modelDef?.contents as
         | Record<string, unknown>
         | undefined;
      const ids = sourceIDsReached(query, contents);
      // The queried source's refinement chain, through the model's
      // registry, so a base refined in another file is reached too.
      const ref = (query as { structRef?: unknown } | undefined)?.structRef;
      for (const up of this.host.sourceChainOf?.(
         resolveStructRefSource(ref, modelDef as never),
         modelDef,
      ) ?? []) {
         ids.add(up);
      }
      // A rollup's, a view's or a named query's table stands for all of it.
      if (answer.leg !== "live" && answer.leg !== "served") return ids;
      // And what those are built on that the compiled query does not show.
      const reached = sourcesReached(query, contents);
      return (
         this.host.sourcesBuiltOn?.({
            ids,
            sources: reached,
            text: ctx.request.query,
            saved: pinned.snapshot.saved,
            ...(answer.leg === "served" && {
               ofCopy: true,
               answered: answeredBy(pinned),
               fromTables: fromTablesIn(reached, pinned),
            }),
         }) ?? ids
      );
   }

   /**
    * The rollup, stored view or stored query with no table to read, never to be answered
    * live, whose rows `answer` computes on the warehouse: all of them live, or, on the
    * served copy, from a source of the query that no table stores.
    */
   private async heldOnWarehouse(
      ctx: QueryContext,
      prepared: Prepared,
      answer: Answer,
      pinned: Pinned,
   ): Promise<(TableRefusal & UnnamedTable) | undefined> {
      if (answer.leg !== "live" && answer.leg !== "served") return undefined;
      const covering =
         (await this.heldBehindGate(prepared, answer, pinned)) ??
         refusingCoveringTable(answer, pinned.store);
      if (
         covering &&
         (answer.leg === "live" ||
            (await scansWarehouse(answer.answer.runnable, pinned)))
      ) {
         return covering;
      }
      const { refused } = pinned.store;
      if (!refused.some(({ measure }) => measure)) return undefined;
      const { liveRunnable } = prepared;
      const runnable =
         answer.leg === "live" ? liveRunnable : answer.answer.runnable;
      try {
         const compiled = await compiledQueryOf(runnable);
         const reached = this.sourcesReached(ctx, compiled, answer, pinned);
         return await this.heldMeasure(liveRunnable, answer, reached, pinned);
      } catch {
         // assertNotExpired reads the same, and refuses what it cannot read.
         return undefined;
      }
   }

   /**
    * The refused view or named query that an answer stands in for, where no leg
    * was asked because an access rule stands on the source: the rule can be why it is
    * refused. The leg says whether the query calls it as it is written, and reads no table.
    */
   private async heldBehindGate(
      { liveRunnable, queryString, surfaceGivens }: Prepared,
      answer: Answer,
      pinned: Pinned,
   ): Promise<(TableRefusal & UnnamedTable) | undefined> {
      if (pinned.store.refused.length === 0) return undefined;
      const kinds = answer.considered.flatMap(({ kind, reason }) =>
         reason === "row_level_gate" && (kind === "view" || kind === "query")
            ? [kind]
            : [],
      );
      if (kinds.length === 0) return undefined;
      const legs = this.host.legs(pinned, this.host.servedCopy());
      for (const leg of legs.filter(({ kind }) =>
         kinds.includes(kind as never),
      )) {
         try {
            await leg.attempt(
               {
                  queryString,
                  givens: surfaceGivens,
                  authorRunnable: liveRunnable,
               },
               pinned,
            );
         } catch (error) {
            if (!(error instanceof LegDecline)) continue;
            const { code, tableIds } = error;
            const held = refusingCoveringTable(
               { considered: [{ code, tableIds }] },
               pinned.store,
            );
            if (held) return held;
         }
      }
      return undefined;
   }

   /**
    * 409 `SOURCE_REFUSED` with `load-table-expired` when the live answer
    * stands in for a stored table, on the queried source's chain, that is
    * past its freshness bound and whose fallback refuses rather than
    * answers live.
    */
   private async assertNotExpired(
      ctx: QueryContext,
      runnable: QueryMaterializer,
      live: QueryMaterializer,
      pinned: Pinned,
      answer: Answer = LIVE_ANSWER,
      /** {@link heldOnWarehouse}: its fallback decides, not its base's. */
      held?: TableRefusal & UnnamedTable,
      forSimulated = false,
   ): Promise<void> {
      if (held) throw await this.unservedError(ctx, held, live, pinned);
      // The store's refused stored handles: admission enforces them, since
      // the build manifest has no refused entry.
      const { refused } = pinned.store;
      // With the models compiled before the bind, the choice for the whole query
      // refused these already.
      const overBase =
         answer.leg === "live" && !pinned.snapshot.models && !forSimulated
            ? pinned.store.overBase
            : [];
      const unserved = [...refused, ...overBase];
      if (unserved.length === 0) return;
      const { target } = ctx;
      if (target.kind === "named_query") {
         const named = unserved.find(
            ({ query }) =>
               query?.modelPath === this.host.modelPath &&
               query.name === target.queryName,
         );
         if (named) {
            throw await this.unservedError(
               ctx,
               { ...named, storedQuery: true },
               live,
               pinned,
            );
         }
      }
      let reached: ReadonlySet<string>;
      try {
         const compiled = await compiledQueryOf(runnable);
         reached = this.sourcesReached(ctx, compiled, answer, pinned);
      } catch {
         // What the query reaches is not known: fail closed, since a table
         // that refuses live has no stored answer here.
         throw await this.unservedError(ctx, unserved[0], live, pinned);
      }
      const hits = unserved.filter((t) =>
         t.sourceIDs.some((id) => reached.has(id)),
      );
      // As `chooseForQuery` has it: a final refusal before one to retry, and one that
      // refines a stored source before that source.
      const hit =
         hits.find(({ unplanned }) => unplanned && neverPlanned(unplanned)) ??
         hits.find(({ over }) => over) ??
         hits[0];
      if (hit) throw await this.unservedError(ctx, hit, live, pinned);
   }

   /**
    * The refused rollup that never had a table in the plan, and whose measure `live`
    * aggregates, on its source or through a join. Not one that `answer` reads as a
    * column of a stored source.
    */
   private async heldMeasure(
      live: QueryMaterializer,
      answer: Answer,
      reached: ReadonlySet<string>,
      pinned: Pinned,
   ): Promise<PinnedStore["refused"][number] | undefined> {
      const near = pinned.store.refused.filter(
         ({ measure }) => measure && reached.has(measure.baseSourceID),
      );
      if (near.length === 0) return undefined;
      const view = await readPreparedQuery(live);
      const modelDef = view.modelDef ?? (this.host.modelDef() as ModelDef);
      const source = resolveStructRefSource(view.structRef, modelDef);
      const paths = queryFieldUsagePaths(view);
      // What the query aggregates cannot be told.
      if (!paths) return near[0];
      const isBuiltOn = (struct: unknown, base: string): boolean => {
         const { sourceID } = struct as { sourceID?: string };
         const ids = sourceID === undefined ? [] : [sourceID];
         return (
            this.host
               .sourcesBuiltOn?.({
                  ids,
                  sources: [struct],
                  saved: pinned.snapshot.saved,
                  ...(answer.leg === "served" && {
                     answered: answeredBy(pinned),
                  }),
               })
               .has(base) ?? false
         );
      };
      return near.find(({ measure }) =>
         paths.some((path) => {
            if (path.at(-1) !== measure!.name) return false;
            const joins = path.slice(0, -1);
            const on = joins.length > 0 ? fieldAt(source, joins) : source;
            return !!on && isBuiltOn(on, measure!.baseSourceID);
         }),
      );
   }

   /**
    * 409 `SOURCE_REFUSED` for a refusing table no stored table serves:
    * `load-table-unbuilt` before its first build, `load-table-withdrawn`
    * once taken out for drift or an incompatibility, `load-table-expired`
    * past its bound. One that is lost answers 503 `STORED_TABLE_UNAVAILABLE`, and
    * one that an unread manifest may name 503 `PACKAGE_MANIFEST_UNAVAILABLE`.
    */
   private async unservedError(
      ctx: QueryContext,
      table: UnnamedTable &
         Pick<TableRefusal, "unplanned"> & {
            code: UnservedTableCode;
         },
      live: QueryMaterializer,
      { asOf, store }: Pinned,
   ): Promise<Error> {
      const { code, unplanned, address } = table;
      if (address !== undefined && store.lost(address)) {
         return new StoredTableUnavailableError(
            await this.nameOfTable(ctx, table, live),
         );
      }
      if (address !== undefined && store.unread(address)) {
         return new PackageManifestUnavailableError(
            await this.nameOfTable(ctx, table, live),
         );
      }
      return this.expiredError(
         ctx,
         table,
         live,
         asOf,
         code,
         undefined,
         unplanned,
      );
   }

   /** 409 `SOURCE_REFUSED` with `load-table-expired` (or `code`) for `table`. */
   private async expiredError(
      ctx: QueryContext,
      table: UnnamedTable,
      live: QueryMaterializer,
      asOf: Date,
      code: UnservedTableCode = "load-table-expired",
      /** In place of what the code says of itself. */
      why?: string,
      /** Why the plan holds no table for it. */
      unplanned?: RefusedReason,
   ): Promise<SourceRefusedError> {
      recordSourceRefused(ctx.request.queryMetadataInput?.queryClass);
      const { sourceName, address } = table;
      logger.info(
         "Query refused: no stored table of a source it reads serves",
         {
            packageName: this.host.packageName,
            modelPath: this.host.modelPath,
            source: sourceName,
            ...(sourceName === undefined && { address }),
            code,
         },
      );
      const named = await this.nameOfTable(ctx, table, live);
      // Made with the name that is given: the finding's id is a hash over it.
      const finding = tableExpiredFinding(
         named,
         {
            environment: ctx.request.queryMetadataInput?.environment ?? "",
            package: this.host.packageName,
         },
         asOf,
         undefined,
         code,
      );
      const reason = why ?? (unplanned && unplannedTableWhy(unplanned));
      const words = table.heldFor
         ? leftOutWording(
              this.resultsForCaller(table, named, ctx.privileges),
              named === sourceName,
           )
         : reason !== undefined && { why: reason };
      return new SourceRefusedError(
         named,
         { ...finding, ...words },
         undefined,
         named === undefined || named !== sourceName,
         undefined,
         unplanned !== undefined && neverPlanned(unplanned),
      );
   }

   /** The source that the caller is told of for `table`, which cannot answer. */
   private async nameOfTable(
      ctx: QueryContext,
      { sourceName, sourceIDs, storedQuery }: UnnamedTable,
      live: QueryMaterializer,
   ): Promise<string | undefined> {
      // A stored query was called by its own name, not on the source that its
      // text reads, which may well answer.
      const queried = storedQuery
         ? undefined
         : await compiledQueryOf(live).then(
              ({ query }) => queriedSourceName(query, ctx.request),
              () => ctx.request.sourceName,
           );
      const { contents } = this.host.modelDef() ?? {};
      const own = contents?.[sourceName ?? ""] as
         | { sourceID?: string }
         | undefined;
      const isAnother =
         own?.sourceID !== undefined &&
         sourceIDs !== undefined &&
         !sourceIDs.includes(own.sourceID);
      return this.nameForCaller(
         isAnother ? undefined : sourceName,
         queried,
         ctx.privileges,
      );
   }

   /**
    * Those of the views, measures and queries that `table` is held for that the caller,
    * told of the source `named`, may see: what is public of it, and the queries listed.
    */
   private resultsForCaller(
      { sourceName, heldFor = [] }: UnnamedTable,
      named: string | undefined,
      privileges?: QueryPrivileges,
   ): string[] {
      const contents = this.host.modelDef()?.contents as
         | Record<string, { type?: string; fields?: unknown[] }>
         | undefined;
      const surface = this.host.servingHost(this.host.servedCopy());
      const listed = privileges?.includeHiddenFilesAndSources
         ? undefined
         : surface.publishedNames();
      const fields =
         named !== undefined && named === sourceName
            ? (contents?.[named]?.fields ?? [])
            : [];
      return heldFor.filter(
         (name) =>
            fields.some((field) => {
               const { accessModifier = "public" } = field as {
                  accessModifier?: string;
               };
               return (
                  fieldNameOf(field as never) === name &&
                  accessModifier === "public"
               );
            }) ||
            (contents?.[name]?.type === "query" &&
               (listed === undefined || listed.has(name))),
      );
   }

   /** {@link refusedSourceName} for a caller with `privileges`. */
   private nameForCaller(
      refused: string | undefined,
      queried: string | undefined,
      privileges?: QueryPrivileges,
   ): string | undefined {
      const isVisible = sourceVisibility(
         this.host.servingHost(this.host.servedCopy()),
         privileges?.includeHiddenFilesAndSources ?? false,
      );
      const modelDef = this.host.modelDef();
      return refusedSourceName(
         refused,
         queried,
         (name) => namesSource(modelDef, name) && isVisible(name),
      );
   }

   /**
    * The tables whose rows a live retry of `answer` would compute: those it
    * read, and those of every source its live query is built on, which may be
    * ones it did not read (a table built on another source's rows). The
    * file's form holds every stored source of the file, and another one does
    * not decide for this query.
    */
   private async bindingsStoodFor(
      ctx: QueryContext,
      answer: Answer,
      live: QueryMaterializer,
      pinned: Pinned,
   ): Promise<readonly Binding[]> {
      if (answer.leg === "live") return [];
      const { shapeBindings, tablesRead } = answer.answer;
      if (answer.leg !== "served" || !tablesRead) return shapeBindings;
      let reached: ReadonlySet<string>;
      try {
         reached = this.sourcesReached(
            ctx,
            await compiledQueryOf(live),
            LIVE_ANSWER,
            pinned,
         );
      } catch {
         return shapeBindings;
      }
      return shapeBindings.filter(
         (b) =>
            tablesRead.includes(b) ||
            !b.sourceIDs?.length ||
            b.sourceIDs.some((id) => reached.has(id)),
      );
   }

   /**
    * The refused source, never to be answered live, that a stored answer stands in for by
    * the table of the stored source that it refines.
    */
   private async refusedOverBase(
      ctx: QueryContext,
      answer: Answer,
      { liveRunnable }: Prepared,
      pinned: Pinned,
   ): Promise<UnnamedTable | undefined> {
      const { overBase } = pinned.store;
      if (answer.leg === "live" || overBase.length === 0) return undefined;
      const compiled = await compiledQueryOf(liveRunnable);
      const reached = this.sourcesReached(ctx, compiled, LIVE_ANSWER, pinned);
      return overBase.find((t) => t.sourceIDs.some((id) => reached.has(id)));
   }

   /**
    * Whether a stored answer stands for a table whose `freshness.fallback`
    * refuses rather than answers live (`refuse`): a table it read, or, for a rollup, the rollup's own entry
    * or its base's table. Such an answer is never retried on the warehouse
    * when its store fails (docs/freshness.md).
    */
   private answerRefusesLive(
      answer: Answer,
      pinned: Pinned,
      /** {@link bindingsStoodFor} of it. */
      stoodFor: readonly Binding[],
   ): boolean {
      if (answer.leg === "live") return false;
      const { snapshot } = pinned;
      const routed = answer.answer;
      if (
         [...stoodFor, ...(routed.tablesRead ?? [])].some((b) =>
            refusesPastBound(b.freshnessFallback),
         )
      ) {
         return true;
      }
      if (
         [...answer.databaseRead].some((id) =>
            refusesPastBound(snapshot.entries[id]?.freshnessFallback),
         )
      ) {
         return true;
      }
      const ids = [
         routed.rollupBaseSourceID,
         ...rollupTableIdsOf(routed),
         routed.keyedTable?.tableId,
         routed.viewTable?.tableId,
      ].filter((id): id is string => id !== undefined);
      if (ids.length === 0) return false;
      const planned = this.host
         .servingHost?.(this.host.servedCopy())
         ?.materializedTables()?.planned;
      return ids.some((id) => {
         if (refusesPastBound(snapshot.entries[id]?.freshnessFallback)) {
            return true;
         }
         const address = planned?.get(id)?.sourceEntityId;
         if (
            address !== undefined &&
            refusesPastBound(snapshot.entries[address]?.freshnessFallback)
         ) {
            return true;
         }
         return snapshot.bindings.some(
            (b) =>
               (b.sourceIDs ?? []).includes(id) &&
               refusesPastBound(b.freshnessFallback),
         );
      });
   }

   /**
    * Why `runnable`, a query the access rules have admitted, may not run now,
    * nor its SQL be shown. Undefined when it may. Where the host asks for no permit,
    * only a connection that no longer fits its package refuses it.
    */
   async permitRefusal(
      runnable: QueryMaterializer,
      request: QueryRequest,
      {
         runs,
         ctx,
         pinned,
         live = runnable,
         privileges = ctx?.privileges,
      }: {
         runs: boolean;
         ctx?: QueryContext;
         /** What the caller may see; none where this is not given. */
         privileges?: QueryPrivileges;
         pinned?: Pinned;
         /** The query over the author's own model, where `runnable` is not that. */
         live?: QueryMaterializer;
      },
   ): Promise<
      | SourceRefusedError
      | InputCheckPendingError
      | ContractRequiredError
      | undefined
   > {
      const { askPermit } = this.host;
      const askFit = askPermit ? undefined : this.host.askFit?.();
      if (!askPermit && !askFit) return undefined;
      const compiled = await compiledFormsOf(runnable, live);
      const queried = queriedSourceName(compiled.query, request);
      const named = this.nameForCaller(undefined, queried, privileges);
      const refusedBy = (finding: SourceRefusedError["finding"]) =>
         new SourceRefusedError(
            named,
            finding,
            undefined,
            named === undefined || finding.location?.sourceName !== named,
         );
      const asked: Promise<PermitAnswer | FitAnswer<LoadFinding>> = askPermit
         ? askPermit(compiled, {
              sourceName: named,
              queried,
              runs,
              pinned: pinned?.snapshot,
           })
         : askFit!(compiled, { sourceName: named, runs });
      const answer = runs
         ? await waitedFor(asked, request.abortSignal)
         : await asked;
      if ("permit" in answer) {
         if (ctx && "checkedAt" in answer) {
            ctx.inputsCheckedAt = answer.checkedAt;
         }
         return undefined;
      }
      if ("contractRequired" in answer) return new ContractRequiredError();
      if ("waiting" in answer) {
         if ("failed" in answer && answer.failed !== undefined) {
            // As its run answers where a connection does not open; the log has it already.
            mapRunError(answer.failed, {
               packageName: this.host.packageName,
               modelPath: this.host.modelPath,
               failurePrefix: "Query execution failed",
               subject: named,
               readsStoredData: false,
               passThrough: [],
               logFailure: () => {},
            });
         }
         return new InputCheckPendingError(named, answer.unread);
      }
      return refusedBy(answer.refused);
   }

   /**
    * 409 `SOURCE_REFUSED` when `runnable`'s compiled query reaches an input
    * that is refused. Where the host asks for a permit, that decides, and an
    * input whose check has not finished answers 503 `INPUT_CHECK_PENDING`.
    */
   private async assertRunnableNotRefused(
      ctx: QueryContext,
      runnable: QueryMaterializer,
      live: QueryMaterializer,
      pinned: Pinned,
   ): Promise<void> {
      const denied = await this.permitRefusal(runnable, ctx.request, {
         runs: true,
         ctx,
         pinned,
         live,
      });
      if (denied) {
         if (denied instanceof SourceRefusedError) {
            recordSourceRefused(ctx.request.queryMetadataInput?.queryClass);
         }
         throw denied;
      }
      if (this.host.askPermit) return;
      const verdicts = this.host.inputVerdicts?.();
      if (!verdicts) return;
      if (![...verdicts.values()].some((v) => v.verdict === "refused")) return;
      const compiled = await compiledFormsOf(runnable, live);
      const refusal = refusalOf(
         compiled.query,
         compiled.contents,
         verdicts,
         compiled,
      );
      if (!refusal) return;
      recordSourceRefused(ctx.request.queryMetadataInput?.queryClass);
      const queried = queriedSourceName(compiled.query, ctx.request);
      // Name this source's own finding when the verdict has one; otherwise
      // the refused input is a join's or a base's, and the message says so.
      const own = refusalFindingFor(refusal.verdict, queried ?? "query");
      const named = this.nameForCaller(undefined, queried, ctx.privileges);
      throw new SourceRefusedError(
         named,
         own?.finding ?? refusal.finding,
         undefined,
         named === undefined || (own?.readThrough ?? true),
      );
   }

   /**
    * Refuse a query an extract's copy would answer differently from live
    * (extracts/extract_query_checks.ts): a refinement's `where:` on an
    * output that is not a plain projection of its source's field
    * (`EXTRACT_REFINEMENT_REFUSED`), and a `timezone:` query reading a
    * stored zone-dependent truncation (`EXTRACT_TIMEZONE_REFUSED`). Read
    * from the caller's own compile, before any gate is grafted onto it.
    */
   private async assertExtractReads(prepared: Prepared): Promise<void> {
      const targets = this.extractTargets();
      if (targets.length === 0) return;
      const compiled = await compiledQueryOf(prepared.liveRunnable);
      assertRefinementWhere(compiled.query, compiled.modelDef, targets);
      assertTimezoneReads(compiled.query, compiled.modelDef, targets);
   }

   /**
    * What `request` runs, or the 400 naming its stray or missing field,
    * counted as a rejected query.
    */
   private targetOf(request: QueryRequest, startTime: number): QueryTarget {
      return countedQueryTarget(
         request,
         {
            modelPath: this.host.modelPath,
            packageName: this.host.packageName,
            environment: request.queryMetadataInput?.environment,
         },
         startTime,
      );
   }

   /** The text a request runs. */
   private queryStringOf(ctx: QueryContext): string {
      const { target } = ctx;
      if (target.kind === "adhoc") return "\n" + target.query;
      // NAMES, not Malloy text: quoted so each lexes as one identifier.
      // Unquoted, a newline would open a second statement (Malloy runs
      // the LAST `run:`), and getFilters() would miss the raw name and
      // inject no filter.
      return `\nrun: ${
         target.kind === "view"
            ? `${quotedIdentifier(target.sourceName)} -> `
            : ""
      }${quotedIdentifier(target.queryName)}`;
   }

   /**
    * Inject source filter predicates unless bypassed. For ad-hoc queries
    * resolve the run target through any alias/extend/chain so a protected
    * source can't be read unfiltered under a different name.
    */
   private injectFilters(
      ctx: QueryContext,
      queryString: string,
   ): {
      queryString: string;
      filters: FilterDefinition[] | undefined;
      sourceName: string | undefined;
   } {
      const { sourceName, filterParams } = ctx.request;
      // Only controls how the protected source is resolved for filter
      // injection; both forms are untrusted and compile restricted.
      const { target } = ctx;
      let injectedFilters: FilterDefinition[] | undefined;
      let injectedFilterSourceName: string | undefined;
      if (!ctx.privileges.bypassFilters) {
         const effectiveSource =
            (ctx.viewCall && "source" in ctx.viewCall
               ? ctx.viewCall.source
               : undefined) ??
            (target.kind === "adhoc"
               ? this.host.governor.resolveFilterSource(target.query)
               : sourceName);
         if (effectiveSource) {
            const filters = this.host.getFilters(effectiveSource);
            if (filters.length > 0) {
               const filterClause = buildFilterClause(
                  filters,
                  filterParams ?? {},
               );
               queryString = injectFilterRefinement(queryString, filterClause);
               // Only filters with a value were injected; checking the
               // others would deny a derived source that legitimately
               // `except:`s an unused filter's dimension.
               injectedFilters = filters.filter((f) =>
                  filterHasValue(f, filterParams ?? {}),
               );
               injectedFilterSourceName = effectiveSource;
            }
         }
      }
      return {
         queryString,
         filters: injectedFilters,
         sourceName: injectedFilterSourceName,
      };
   }

   /** An error from the compile or the route, as the caller hears it. */
   private preparationError(ctx: QueryContext, error: unknown): Error {
      const { sourceName, queryName, query } = ctx.request;
      // Re-throw BadRequestError as-is
      if (error instanceof BadRequestError) {
         return error;
      }
      // Re-throw AccessDeniedError as-is (403), e.g. from the `#(filter)`
      // binding check inside this block.
      if (error instanceof AccessDeniedError) {
         return error;
      }
      // Source filter validation errors are client errors (400)
      if (error instanceof FilterValidationError) {
         return new BadRequestError(error.message);
      }
      // Re-throw MalloyError as-is (maps to 400)
      if (error instanceof MalloyError) {
         return error;
      }
      // For other query parsing errors, wrap as BadRequestError
      const errorMessage =
         error instanceof Error ? error.message : String(error);
      logger.warn("Query parsing error", {
         code: errorCodeOf(error),
         packageName: this.host.packageName,
         modelPath: this.host.modelPath,
         // Its length, never its text: a caller's query carries literals,
         // and the access log leaves query text out at `info`.
         queryLength: query?.length,
         queryName,
         sourceName,
      });
      return new BadRequestError(`Invalid query: ${errorMessage}`);
   }

   // ---- Stage 3: route --------------------------------------------------

   /**
    * Routing eligibility is decided BEFORE routing (see
    * `queryEntryPointHasRowLevelGate`): a leg that cannot keep a gate is
    * vetoed by it, and one that keeps the contracts grafts and proves the gate
    * on its own compile.
    */
   private async route(
      ctx: QueryContext,
      prepared: Prepared,
      pinned: Pinned,
      admitted: Admitted,
      servedCopy: ServedCopyServe,
   ): Promise<Answer> {
      const runnable = prepared.liveRunnable;
      const legs = this.host.legs(pinned, servedCopy);
      const route = await routeQuery(
         variantsOf(
            legs,
            {
               queryString: prepared.queryString,
               givens: prepared.surfaceGivens,
               authorRunnable: runnable,
               kept: this.host.factsFor(runnable),
               siblingModelDef: this.host.siblingModelDef,
            },
            pinned,
            { modelPath: this.host.modelPath },
         ),
         async () => {
            const { governor } = this.host;
            const { bypassAuthorize } = ctx.privileges;
            const mayAnswer = await this.host.storedMayAnswer(
               runnable,
               bypassAuthorize === true,
               pinned.snapshot,
            );
            if (!mayAnswer) return true;
            // Cheap short-circuit for gate-free models: see
            // `anyAuthorizeNoteIn`.
            if (bypassAuthorize || !governor.hasAnyAuthorizeNote()) {
               return false;
            }
            const veto = await governor.rowLevelGateVeto(
               runnable,
               admitted.callerRegion,
            );
            // Only an entry-point gate can be grafted on a routed compile
            // (the served copy); a caller join's gate, or one the walk
            // could not decide, keeps every routed shape away.
            return veto === "none"
               ? false
               : veto === "entry_point"
                 ? "entry_point"
                 : true;
         },
         // A simulated query's route is to tables that do not exist: no
         // route metric counts it (nor, below, its considered legs).
         { recordMetrics: false, timed: ctx.mode !== "simulated" },
      );
      return answerOf(route);
   }

   /**
    * Author text routed over `pinned` and compiled, never run: the SQL of
    * the leg that answers it, as a query runs it but with no default row
    * limit, and the stored tables that answer reads, by content
    * address. When no leg answers, why each was skipped. A build that reads
    * stored tables in a query's place (an extract over a stored source)
    * builds from this SQL. It is live's SQL only where such a table does not
    * hold a field as live gives it ({@link liveBuildRead}).
    */
   async compileStoredRoute(
      queryString: string,
      pinned: Pinned,
      legs: readonly Leg[],
   ): Promise<
      | {
           sql: string;
           connectionName: string | undefined;
           columns: string[];
           reads: ReadonlySet<string>;
           compiled: Awaited<ReturnType<typeof compiledQueryOf>>;
           /** The SQL is live's: a stored table holds a field that the query reads as live does not give it. */
           isLive?: true;
           /** With `isLive`: {@link legsSkipped}, for the log. */
           skipped?: string[];
        }
      | {
           notAnswered: string;
           /** Set when governance refused it: never retried. */
           code?: typeof EXTRACT_GATE_REFUSAL;
        }
   > {
      this.assertCompiled();
      const materializer = this.host.modelMaterializer();
      if (!materializer) return { notAnswered: "its model did not compile" };
      await this.host.ensureSharedQueryModel(materializer);
      // Author text, as the extract's declaration wrote it.
      const authorRunnable = materializer.loadQuery(queryString);
      const route = await routeQuery(
         variantsOf(
            legs,
            {
               queryString,
               givens: undefined,
               authorRunnable,
               kept: this.host.factsFor(authorRunnable),
               siblingModelDef: this.host.siblingModelDef,
            },
            pinned,
            { modelPath: this.host.modelPath },
         ),
         // No leg is vetoed here: governBuild below refuses a gated query
         // whichever leg answers (the extract scan refused it first, as
         // extract-caller-dependent, at load).
         async () => false,
         { recordMetrics: false, timed: false },
      );
      const answer = answerOf(route);
      if (
         answer.leg === "live" &&
         answer.considered.some((c) => c.differsFromLive)
      ) {
         const read = await this.liveBuildRead(authorRunnable);
         return "isLive" in read
            ? { ...read, skipped: legsSkipped(answer.considered) }
            : read;
      }
      if (answer.leg === "live") {
         const skipped = answer.considered
            .filter((c) => c.reason !== "not_applicable")
            .map((c) => `${c.kind}: ${c.code ?? c.reason ?? "skipped"}`);
         return {
            notAnswered:
               skipped.length > 0
                  ? `no stored table answers its query (${skipped.join("; ")})`
                  : "no stored table answers its query",
         };
      }
      // Filed in plan order, as a build upstream's compile always is: the
      // build checks the tables it read against the ones it must read
      // (storedAnswerProblem), and a key in conflict filed to neither would
      // refuse a build that reads its own upstream's table.
      const routed = routedRead(
         answer,
         pinned,
         this.host.withoutPreaggregateEntries(pinnedManifest(pinned)),
         "plan-order",
      );
      // Policy over data (K-1): a build has no caller, so governance fails
      // closed on anything caller-dependent, on the leg's own compile and
      // on live's.
      let governed: BuildRunnable<QueryMaterializer>;
      try {
         governed = await this.host.governor.governBuild({
            runnable: answer.answer.runnable,
            live: authorRunnable,
         });
      } catch (error) {
         if (error instanceof BuildQueryCallerDependentError) {
            return { notAnswered: error.message, code: EXTRACT_GATE_REFUSAL };
         }
         throw error;
      }
      const read = new Set<string>();
      // As the run stage compiles it, with no default row limit.
      const compiled = await buildPrepared(governed, {
         buildManifest: recordingManifest(routed.effectiveBuildManifest, read),
         ...(answer.answer.virtualMap
            ? { virtualMap: answer.answer.virtualMap }
            : {}),
         defaultRowLimit: undefined,
      });
      const reads = new Set<string>([
         ...readAddresses(routed, read),
         ...(answer.answer.tablesRead ?? []).map((b) => b.virtualHandle),
      ]);
      return {
         sql: compiled.sql,
         connectionName: compiled.connectionName,
         columns: compiled.resultExplore.allFields.map((f) => f.name),
         reads,
         compiled: await compiledQueryOf(answer.answer.runnable),
      };
   }

   /**
    * What a build reads where a stored table does not hold a field as `live` gives it: that
    * query's own SQL, over its origin alone, with each condition that it has.
    */
   private async liveBuildRead(live: QueryMaterializer) {
      let governed: BuildRunnable<QueryMaterializer>;
      try {
         governed = await this.host.governor.governBuild({
            runnable: live,
            live,
         });
      } catch (error) {
         if (error instanceof BuildQueryCallerDependentError) {
            return {
               notAnswered: error.message,
               code: EXTRACT_GATE_REFUSAL,
            } as const;
         }
         throw error;
      }
      const compiled = await buildPrepared(governed, {
         buildManifest: { entries: {}, strict: false },
         defaultRowLimit: undefined,
      });
      return {
         sql: compiled.sql,
         connectionName: compiled.connectionName,
         columns: compiled.resultExplore.allFields.map((f) => f.name),
         reads: new Set<string>(),
         compiled: await compiledQueryOf(live),
         isLive: true as const,
      };
   }

   /**
    * The SQL a query would run when a stored table answers it, prepared and
    * never run, or undefined when it answers live: pinned, admitted,
    * prepared, routed and governed exactly as {@link run} does, so a table
    * past its window or not bound previews live as it runs live. Its `sql` is
    * undefined when the SQL cannot be made or shown ({@link shownSQL}). `/compile`'s
    * `includeSql` reads it, whose own compile cannot substitute a table the
    * served copy reads. Uses the caller's surface, as set around it.
    */
   async routedSql(
      audit: QueryAudit,
      request: QueryRequest,
      privileges: QueryPrivileges,
   ): Promise<{ sql: string | undefined } | undefined> {
      this.assertCompiled();
      if (!this.host.modelMaterializer() || !this.host.modelDef()) {
         return undefined;
      }
      const servedCopy = this.host.servedCopy();
      const pinned = this.pin();
      return withPinnedExtracts(pinned, async () => {
         const startTime = performance.now();
         const admission: AdmissionContext = {
            audit,
            request,
            privileges,
            startTime,
            mode: simulationActive() ? "simulated" : pinned.snapshot.mode,
         };
         const admitted = await this.admit(admission);
         const ctx: QueryContext = Object.assign(admission, {
            target: queryTargetOf(request),
         });
         let prepared: Prepared;
         let answer: Answer;
         try {
            prepared = await this.prepare(ctx);
            answer = await this.route(
               ctx,
               prepared,
               pinned,
               admitted,
               servedCopy,
            );
         } catch (error) {
            throw this.preparationError(ctx, error);
         }
         if (answer.leg === "live") return undefined;
         const governed = await this.govern(ctx, admitted, prepared, answer);
         const refusal = await this.permitRefusal(
            answer.answer.runnable,
            request,
            { runs: false, pinned, live: prepared.liveRunnable, privileges },
         );
         if (refusal) throw refusal;
         const routed = routedRead(
            answer,
            pinned,
            this.host.withoutPreaggregateEntries(pinnedManifest(pinned)),
         );
         try {
            return {
               sql: await preparedSQL(
                  governed.runnable,
                  {
                     givens: prepared.surfaceGivens,
                     buildManifest: routed.effectiveBuildManifest,
                     ...(answer.answer.virtualMap
                        ? { virtualMap: answer.answer.virtualMap }
                        : {}),
                  },
                  this.shown,
               ),
            };
         } catch (error) {
            if (isRuntimeGivenError(error)) throw error;
            logger.warn("The SQL of a stored answer could not be made", {
               modelPath: this.host.modelPath,
               code: errorCodeOf(error),
            });
            return { sql: undefined };
         }
      });
   }

   private extractTargets(): readonly ExtractQueryTarget[] {
      return this.host.extractQueryTargets?.() ?? [];
   }

   private readonly shown = (of: { sql: string; connectionName: string }) =>
      shownSQL(of, this.extractTargets());

   // ---- Stage 4: govern -------------------------------------------------

   /**
    * The AUTHORITATIVE governance, on the compiled run target (the early
    * checks cannot resolve named-query, multi-statement or caller-declared
    * forms): the compiled boundary backstop (404) for a "deferred"
    * admission (see assertQueryBoundaryEarly), then every gate (403), the
    * row-level graft, the bind guards and the ceiling. MUST run
    * unconditionally and its runnable MUST replace the routed one: for a
    * row-level gate the replacement IS the enforcement.
    *
    * Never guarded by a gate presence check, which can miss inherited gates.
    * The recompile stays restricted, as the original compile was.
    */
   private async govern(
      ctx: QueryContext,
      admitted: Admitted,
      prepared: Prepared,
      answer: Answer,
   ): Promise<Governed> {
      const { sourceName, query, givens } = ctx.request;
      const { bypassAuthorize } = ctx.privileges;
      const { liveRunnable, queryString } = prepared;
      const runnable =
         answer.leg === "live" ? liveRunnable : answer.answer.runnable;
      await this.settleCompileError(ctx, admitted, prepared, answer);

      // Counted off the compile in hand, but refused only after every gate, so
      // the count cannot reveal whether a hidden or locked source exists.
      const runCount =
         ctx.target.kind === "adhoc"
            ? await runStatementCount(runnable)
            : undefined;

      const governor = this.host.governor;
      const compiledSource =
         await governor.resolveAuthorizeSourceFromRunnable(runnable);
      const governRequest = governRequestOf({
         givens,
         ceiling: {
            audit: ctx.audit,
            source: () => compiledSource ?? sourceName,
            // Read on the compile that answers: the served copy is the
            // author's text with its classifications kept (the load's checks
            // decline a copy that does not keep them).
            ...(answer.leg === "served"
               ? { answeredBy: "served_copy" as const }
               : {}),
         },
         // The served copy is the author's text, gates included, as are a
         // persisted view's and a `#(rollup)` rollup's variants: a
         // row-level gate is grafted and proven on its own compile, so the
         // routed answer keeps it (R3), and an answer let past an entry-point
         // gate is re-proven there. Any other routed shape carries no
         // annotations and is never reached past a row-level gate (the
         // router's veto).
         graft: {
            recompile: (mm: ModelMaterializer) =>
               mm.loadRestrictedQuery(queryString),
            graftScope:
               answer.leg === "live" ? undefined : answer.answer.graftScope,
         },
         query: {
            bypassAuthorize,
            boundary:
               admitted.boundary === "deferred"
                  ? { compiledSource, query }
                  : undefined,
            callerRegion: admitted.callerRegion,
            // The caller's OWN text, not the synthesized/injected `queryString`.
            callerQueryText: query,
            routedPastEntryPointGate:
               answer.leg !== "live" && answer.pastEntryPointGate,
            // A rollup's variant writes again the given-reading terms its
            // build left out: re-proven on it.
            reprovesGivenTerms: answer.leg === "rollup",
         },
      });
      let governedQuery: Awaited<ReturnType<QueryGovernor["govern"]>>;
      try {
         governedQuery = await governor.govern(
            governRequest,
            // The LIVE compile keeps the caller's joins; a routed one does not.
            { runnable, live: liveRunnable },
         );
      } catch (err) {
         // Governance vetoed the stored answer the router chose: the
         // router's own count of that leg, since report() never runs. A
         // simulated query's route counts nothing, as below.
         if (
            err instanceof AccessDeniedError &&
            answer.leg !== "live" &&
            ctx.mode !== "simulated"
         ) {
            recordRouteDenied(answer.leg);
         }
         throw err;
      }
      const { runnable: governed, decision } = governedQuery;
      if (runCount !== undefined && runCount > 1) {
         queryExecutionHistogram().record(
            performance.now() - ctx.startTime,
            this.queryMetricAttributes({
               environment: ctx.request.queryMetadataInput?.environment,
               status: "error",
               servedFrom: servedFromOf(answer),
               mode: ctx.mode,
            }),
         );
         // An unsupplied row-level gate given denies at prepare; the count must
         // not answer first.
         throw (
            governor.unboundGateDenial(
               governed,
               givens,
               compiledSource ?? sourceName ?? "unknown",
               decision.grafts.flatMap((graft) => graft.givenNames),
            ) ?? multipleRunStatementsError(runCount)
         );
      }
      // After the gate, so a denied caller gets its 403 rather than a 400 about
      // a value; before prepare, which is where Malloy would parse it.
      this.host.assertFilterGivens(givens);
      // No post-hoc gate check is possible on a serve-shape runnable (it
      // carries no annotations): its correctness rests entirely on
      // `queryEntryPointHasRowLevelGate`. The
      // served copy, a persisted view and a `#(rollup)` rollup are the
      // exceptions (R3): each keeps the author's gates on the run target's
      // own `sourceID`, and `govern()` above grafted and proved them on its
      // own compile.
      return {
         runnable: governed,
         live: liveRunnable,
         request: governRequest,
         decision,
         compiledSource,
      };
   }

   /**
    * Caller text that does not compile is settled here, before the compiled
    * backstop turns an unresolved target into a bare 404. Every pre-compile
    * gate has already run, so when every source the text names is queryable
    * the caller gets the compiler's problems as a 400; otherwise the 404
    * (except a grammar-only failure naming nothing in an ungated model, see
    * parseFailureNamesNothing). An unbound given is left to the run path,
    * which answers opaquely when a gate reads it. Skipped when routed (same
    * text, a second compile).
    */
   private async settleCompileError(
      ctx: QueryContext,
      admitted: Admitted,
      prepared: Prepared,
      answer: Answer,
   ): Promise<void> {
      const { target } = ctx;
      if (target.kind === "adhoc" && answer.leg === "live") {
         const settled = await settledCompileError(
            prepared.liveRunnable,
            target.query,
            admitted.boundary,
            (text, compileError) =>
               this.host.unqueryableTextRefusal(text, compileError),
         );
         if (!settled) return;
         if (settled.offSurface) throw settled.refusal;
         queryExecutionHistogram().record(
            performance.now() - ctx.startTime,
            this.queryMetricAttributes({
               environment: ctx.request.queryMetadataInput?.environment,
               status: "error",
               servedFrom: servedFromOf(answer),
               mode: ctx.mode,
            }),
         );
         throw settled.refusal;
      }
   }

   /**
    * An index query (`queryClass: index`) the router sent live, on a source
    * that declares a stored table of its own with none ready, is refused
    * (409 `INDEX_SOURCE_UNBUILT`) rather than run against the warehouse: an
    * index query reads every distinct value of the source, a full scan of
    * a large table (`index_query_guard.ts`).
    *
    * AFTER govern, so curation's and the boundary's 404s, every gate's 403
    * and the inherited-filter guard decide first, exactly as for any other
    * query: a caller who may not query the source never learns it has a
    * table. The governed runnable is then prepared, which runs no SQL, so a
    * gate given the caller did not supply denies here as the run would
    * (`failQuery`), not after the refusal.
    *
    * Not refused (answered as before): a stored answer (a); a source with
    * no declaration of its own, or any other class (d). HELD (b): a ready
    * table IS bound and the served copy declined it (a gate it cannot keep,
    * a column left out, past its freshness window), or a stored run failed
    * and degraded to live; each is still answered live, pinned by
    * `index_source_unbuilt.component.spec.ts`.
    */
   private async refuseUnbuiltIndexSource(
      ctx: QueryContext,
      args: {
         pinned: Pinned;
         prepared: Prepared;
         answer: Answer;
         governed: Governed;
         servedCopy: ServedCopyServe;
      },
   ): Promise<void> {
      const { request } = ctx;
      if (request.queryMetadataInput?.queryClass !== "index") return;
      const { prepared, answer, governed } = args;
      // A simulated table does not exist: under simulation every table is
      // unbuilt, so an index query is refused as it would be with nothing
      // bound, whether or not it routes to one.
      const simulated = ctx.mode === "simulated";
      if (answer.leg !== "live" && !simulated) return;
      const catalog = this.host
         .servingHost(args.servedCopy)
         .materializedTables();
      const unbuilt = await unbuiltIndexSource({
         runnable: prepared.liveRunnable,
         modelDef: this.host.modelDef(),
         pinned: simulated ? pinNothing(args.pinned.asOf) : args.pinned,
         plan: catalog && {
            plannedEntityId: (id) => catalog.planned.get(id)?.sourceEntityId,
            refused: (id) => catalog.refused?.has(id) ?? false,
         },
      });
      if (!unbuilt) return;
      try {
         // Binds the givens, a grafted gate's among them; no SQL runs. A
         // routed runnable (a simulated table's) reads its tables through
         // the answer's map and the pinned manifest.
         await preparedSQL(
            governed.runnable,
            {
               givens: prepared.surfaceGivens,
               buildManifest:
                  answer.leg === "live"
                     ? EMPTY_BUILD_MANIFEST
                     : (pinnedManifest(args.pinned) ?? EMPTY_BUILD_MANIFEST),
               ...(answer.leg !== "live" && answer.answer.virtualMap
                  ? { virtualMap: answer.answer.virtualMap }
                  : {}),
            },
            this.shown,
         );
      } catch (error) {
         this.failQuery(ctx, governed, answer, error);
      }
      queryExecutionHistogram().record(
         performance.now() - ctx.startTime,
         this.queryMetricAttributes({
            environment: request.queryMetadataInput?.environment,
            status: "rejected",
         }),
      );
      logger.info(
         "Index query refused: its source's stored table is not ready",
         {
            packageName: this.host.packageName,
            modelPath: this.host.modelPath,
            source: unbuilt.sourceName,
            unbuiltReason: unbuilt.unbuiltReason,
         },
      );
      const named = this.nameForCaller(
         unbuilt.sourceName,
         undefined,
         ctx.privileges,
      );
      if (
         unbuilt.unbuiltReason === "awaiting_build" &&
         args.pinned.snapshot.manifestUnread
      ) {
         throw new PackageManifestUnavailableError(named);
      }
      throw new IndexSourceUnbuiltError(named, unbuilt.unbuiltReason);
   }

   // ---- Stage 5: run ----------------------------------------------------

   /**
    * Run the governed runnable with what the answer names: a run on a
    * virtual map (the served copy, a `storage=` view or rollup) takes no
    * manifest; a database rollup reads the full pinned one, a database
    * persisted view the one without rollups, and the live compile an empty
    * one. Prepare runs INSIDE the run's try/catch, so a given-binding throw
    * at prepare gets the same error mapping as run instead of escaping as a
    * 500.
    */
   private async execute(
      ctx: QueryContext,
      args: {
         pinned: Pinned;
         viewManifest: BuildManifest | undefined;
         admitted: Admitted;
         prepared: Prepared;
         answer: Answer;
         governed: Governed;
      },
   ): Promise<Ran> {
      const { abortSignal, queryMetadataInput } = ctx.request;
      const { prepared, governed, admitted } = args;
      let answer = args.answer;
      const routed = routedRead(answer, args.pinned, args.viewManifest);
      const maxRows = getMaxQueryRows();
      const maxBytes = getMaxResponseBytes();
      let executionTime = 0;
      let run: PreparedRun;
      let tableSql: string | undefined;
      // The manifest entries the run that answers reads (recordingManifest).
      const runRead = new Set<string>();
      // Prepare yields the connection name, so its metadata layer resolves
      // before the statement is issued.
      const runOptions = {
         abortSignal,
         maxRows,
         usage: statementUsage(queryMetadataInput, this.host.packageName),
         shown: this.shown,
         queryMetadata: (connectionName: string | undefined) =>
            this.host.resolveQueryMetadata(
               queryMetadataInput,
               connectionName,
               // The gate's run-target answer (compiled, else surface), so
               // a `queryName` or derived query is tagged with the source
               // it actually reads.
               governed.compiledSource ?? admitted.earlySource,
            ),
      };
      // A simulated table does not exist: the routed SQL never runs.
      if (answer.leg !== "live" && ctx.mode === "simulated") {
         return this.answerSimulated(ctx, {
            pinned: args.pinned,
            governed,
            prepared,
            answer,
            read: routed,
            runOptions,
            maxRows,
            maxBytes,
         });
      }
      try {
         // Passed whether or not the query routes. A served answer reads this
         // model's given surface, and the givens MUST be passed: a stored
         // source's re-emitted `where:` may read one, and dropping it would
         // read the table unfiltered (every caller's rows).
         run = await prepareAndRun(
            governed.runnable,
            {
               givens: prepared.surfaceGivens,
               buildManifest: recordingManifest(
                  routed.effectiveBuildManifest,
                  runRead,
               ),
               virtualMap:
                  answer.leg === "live" ? undefined : answer.answer.virtualMap,
            },
            runOptions,
         );
         // AFTER run(), so it includes the warehouse round trip.
         executionTime = performance.now() - ctx.startTime;
         if (answer.leg !== "live") tableSql = run.sql;
         answer = answeredWith(answer, readAddresses(routed, runRead));
         // A connection edit while it ran unbound a table it read: the
         // statement may have run on the connection as edited, so its rows
         // are never the answer.
         if (unboundSincePin(answer, args.pinned)) {
            run.usage?.emit();
            throw new Error(
               "A connection edit unbound a stored table while a query read it",
            );
         }
      } catch (error) {
         // `freshnessFallback=live` marks the tier as an optimisation, not a
         // dependency, so a store failing UNDER a routed query degrades to
         // live. Deliberately narrow:
         //  - only when the query read a stored table (a virtual map, or a
         //    database rollup through the build manifest);
         //  - only per `bindingsAllowDegradeToLive` over the bindings that
         //    produced THIS shape (a sibling source must not decide);
         //  - or for DECIMAL arithmetic past 38 digits, whatever the policy
         //    (`isStoredDecimalArithmeticError`): the table is right;
         //  - or for a destination catalog the worker lost, whatever the
         //    policy (`isDestinationCatalogUnavailableError`);
         //  - never for a client error (bad given) or an abort;
         //  - the retry re-supplies the REAL givens, or the live source could
         //    serve unfiltered rows.
         const failed = answer;
         // A stored table that no longer holds what the query reads: fail it
         // closed, and have its package read and bind its tables again
         // (the drift handler's failed-read trigger).
         if (answer.leg !== "live" && isStoredSchemaError(error)) {
            this.host.reportIncompatible(storedTablesOf(answer));
         }
         const stoodFor = await this.bindingsStoodFor(
            ctx,
            failed,
            prepared.liveRunnable,
            args.pinned,
         );
         const refinement = await this.refusedOverBase(
            ctx,
            failed,
            prepared,
            args.pinned,
         );
         const refusesLive =
            refinement !== undefined ||
            this.answerRefusesLive(failed, args.pinned, stoodFor);
         const unbound = unboundSincePin(failed, args.pinned);
         if (
            unbound &&
            refusesLive &&
            failed.leg !== "live" &&
            !abortSignal?.aborted
         ) {
            const sourceName =
               failed.answer.tablesRead?.[0]?.sourceName ??
               governed.compiledSource ??
               ctx.request.sourceName;
            const live = prepared.liveRunnable;
            if (lostSincePin(failed, args.pinned)) {
               throw new StoredTableUnavailableError(
                  await this.nameOfTable(ctx, { sourceName }, live),
               );
            }
            throw await this.unservedError(
               ctx,
               { sourceName, code: "load-table-withdrawn" },
               live,
               args.pinned,
            );
         }
         if (
            refinement &&
            !abortSignal?.aborted &&
            isStoredTableGone(failed, error, args.pinned)
         ) {
            // The caller is not told what the engine said, so its table is logged.
            logger.warn("A stored table was gone when a query read it", {
               code: errorCodeOf(error),
               packageName: this.host.packageName,
               modelPath: this.host.modelPath,
               table: missingTableName(error)?.join("."),
            });
            const { liveRunnable } = prepared;
            throw new StoredTableUnavailableError(
               await this.nameOfTable(ctx, refinement, liveRunnable),
            );
         }
         if (
            !canDegradeToLive(failed, error, {
               hasLiveRunnable: !!prepared.liveRunnable,
               aborted: !!abortSignal?.aborted,
               refusesLive,
               unbound,
               stoodFor,
            })
         ) {
            this.failQuery(ctx, governed, answer, error);
         }
         logger.warn(
            isStoredDecimalArithmeticError(error)
               ? "Storage-served query's DECIMAL arithmetic exceeded 38 digits; falling back to live"
               : isDestinationCatalogUnavailableError(error)
                 ? "Storage-served query found its destination catalog unavailable; falling back to live"
                 : unbound
                   ? "A connection edit unbound a stored table while a query read it; falling back to live"
                   : "Storage-served query failed at run time; falling back to live (freshnessFallback=live)",
            {
               modelPath: this.host.modelPath,
               code: isDestinationCatalogUnavailableError(error)
                  ? DUCKLAKE_CATALOG_UNAVAILABLE
                  : errorCodeOf(error),
            },
         );
         // From here the query is the live retry: a retry failure's error
         // metric reads `live_fallback`, not a storage error the tier never
         // answered.
         answer = liveFallbackAnswer(failed);
         // Re-resolved per connection: the first bag was for the STORAGE
         // connection. The correlation id rides in the input, so it is kept.
         const retried = await this.retryLive(
            ctx,
            governed,
            prepared,
            answer,
            runOptions,
            args.pinned,
         );
         run = retried.run;
         // NOT a storage hit: servedFromOf reads `live_fallback`.
         answer = answeredWith(answer, retried.read);
         executionTime = performance.now() - ctx.startTime;
      }
      if (answer.leg !== "live" && !answer.runFailed) {
         try {
            await roundStoredAnswerAsLive(run.result, prepared.liveRunnable, {
               runnable: governed.runnable,
               bindings: answer.answer.shapeBindings,
            });
         } catch (error) {
            // The statement ran: its record goes out, without a response.
            run.usage?.emit();
            throw error;
         }
      }
      return {
         run,
         answer,
         executionTime,
         maxRows,
         maxBytes,
         ...(answer.leg !== "live"
            ? { measuredOn: answer.runFailed ? "live" : "table" }
            : {}),
         ...(answer.leg !== "live" && !answer.runFailed && tableSql
            ? { tableSql }
            : {}),
      };
   }

   /**
    * A query routed to a simulated table (simulated materialization): the
    * table was never created, so the routed SQL is prepared, never run, for
    * the path report's `tableSql` and for which tables it reads, and the
    * rows come from {@link retryLive}, re-governed on the author's scope as
    * live is. Not a failure: no drift report, no warning, no failure metric,
    * and the answer stays the routed one, so `servedFrom` and the path
    * report name the table that would have answered, with `measuredOn:
    * live`. The rows are live rows, so they are not rounded as a stored
    * answer's are.
    */
   private async answerSimulated(
      ctx: QueryContext,
      args: {
         pinned: Pinned;
         governed: Governed;
         prepared: Prepared;
         answer: Exclude<Answer, { leg: "live" }>;
         read: RoutedRead;
         runOptions: Parameters<typeof prepareAndRun>[2];
         maxRows: number;
         maxBytes: number;
      },
   ): Promise<Ran> {
      const { governed, prepared, read } = args;
      const runRead = new Set<string>();
      let tableSql: string | undefined;
      try {
         tableSql = await preparedSQL(
            governed.runnable,
            {
               givens: prepared.surfaceGivens,
               buildManifest: recordingManifest(
                  read.effectiveBuildManifest,
                  runRead,
               ),
               virtualMap: args.answer.answer.virtualMap,
            },
            this.shown,
         );
      } catch (error) {
         // The rows come from live either way, governed there.
         logger.debug("A simulated table's SQL could not be prepared", {
            modelPath: this.host.modelPath,
            code: errorCodeOf(error),
         });
      }
      const answer = answeredWith(args.answer, readAddresses(read, runRead));
      const retried = await this.retryLive(
         ctx,
         governed,
         prepared,
         answer,
         args.runOptions,
         args.pinned,
      );
      return {
         run: retried.run,
         answer,
         executionTime: performance.now() - ctx.startTime,
         maxRows: args.maxRows,
         maxBytes: args.maxBytes,
         measuredOn: "live",
         ...(tableSql ? { tableSql } : {}),
      };
   }

   /**
    * The live retry of a stored run that failed. The retry runs the LIVE
    * compile, which the governed runnable is not, so it is governed in its
    * own right here: the same bind, on the runnable that will execute. A
    * gated entry point reaches here only through the served copy (R3), whose
    * answer's graft scope is the served copy's: the retry grafts on the
    * author's own scope, or the graft would recompile against the stored
    * table that just failed. Outside the retry's try, so a denial answers
    * 403, not a mapped run error.
    */
   private async retryLive(
      ctx: QueryContext,
      governed: Governed,
      prepared: Prepared,
      answer: Answer,
      runOptions: Parameters<typeof prepareAndRun>[2],
      /** The request's pinned tables, whose refusing ones past their bound hold. */
      pinned: Pinned,
   ): Promise<{ run: PreparedRun; read: ReadonlySet<string> }> {
      const governRequest = governed.request;
      const { runnable: governedLive } = await this.host.governor.govern(
         {
            ...governRequest,
            graftScope: undefined,
            routedPastEntryPointGate: false,
            boundary: undefined,
            // Checked on live already, unless the served copy answered:
            // then the retry, which runs live, is held to live's ceiling.
            ceiling: governRequest.ceiling?.answeredBy
               ? { ...governRequest.ceiling, answeredBy: undefined }
               : undefined,
            bypassAlreadyNoted: true,
         },
         { runnable: prepared.liveRunnable, live: prepared.liveRunnable },
      );
      // The stored answer was exempt from a refused upstream and from a
      // refusing table past its bound it did not read; the live retry is
      // not (docs/inputs.md, §5), as the primary live path is not. After the
      // access rules, so a denied caller hears of neither.
      await this.assertNotRefused(
         ctx,
         prepared,
         LIVE_ANSWER,
         pinned,
         ctx.mode === "simulated",
      );
      const retryRead = new Set<string>();
      try {
         // A fresh prepare re-derives the row cap from the live shape (a
         // failure at storage prepare would leave it 0, an EMPTY answer).
         // The empty manifest: this runs on the author's model.
         const run = await prepareAndRun(
            governedLive,
            {
               givens: prepared.surfaceGivens,
               // The retry is the run that answers: record its reads alone.
               buildManifest: recordingManifest(
                  EMPTY_BUILD_MANIFEST,
                  retryRead,
               ),
            },
            runOptions,
         );
         return { run, read: retryRead };
      } catch (retryError) {
         this.failQuery(ctx, governed, answer, retryError);
      }
   }

   /**
    * Both the original failure and a failure OF THE RETRY end here, so a
    * retry failure still gets the error metric and mapping.
    */
   private failQuery(
      ctx: QueryContext,
      governed: Governed,
      answer: Answer,
      err: unknown,
   ): never {
      const { sourceName, queryName, query, givens, queryMetadataInput } =
         ctx.request;
      // A column or table the version reads is gone at the warehouse, or a
      // column's type changed: check its inputs again, so the source is
      // refused rather than failing query by query (docs/inputs.md, §4, "At
      // query time"). Read from the driver's own error, before it is mapped
      // to a 400.
      if (!isPublisherError(err) && startsInputRecheck(err)) {
         this.host.onWarehouseRejection?.(() =>
            compiledFormsOf(governed.runnable, governed.live),
         );
      }
      const errorEndTime = performance.now();
      const errorExecutionTime = errorEndTime - ctx.startTime;
      queryExecutionHistogram().record(
         errorExecutionTime,
         this.queryMetricAttributes({
            environment: queryMetadataInput?.environment,
            status: "error",
            servedFrom: servedFromOf(answer),
            mode: ctx.mode,
         }),
      );

      // Ahead of the `MalloyError` rethrow; see unboundGateGivenDenial.
      const gateDenial = this.unboundGateGivenDenial(
         err,
         governed.runnable,
         givens,
         governed.compiledSource ?? sourceName ?? "unknown",
      );
      if (gateDenial) throw gateDenial;

      return mapRunError(err, {
         packageName: this.host.packageName,
         modelPath: this.host.modelPath,
         failurePrefix: "Query execution failed",
         subject: governed.compiledSource ?? sourceName ?? undefined,
         readsStoredData:
            servedFromOf(answer, readExtractSoFar()) !== undefined,
         passThrough: [],
         logFailure: () =>
            logger.error("Query execution error", {
               code: errorCodeOf(err),
               table: missingTableName(err)?.join("."),
               packageName: this.host.packageName,
               modelPath: this.host.modelPath,
               // Its length, never its text (see "Query parsing error").
               queryLength: query?.length,
               queryName,
               sourceName,
            }),
      });
   }

   // ---- Stage 6: report -------------------------------------------------

   /**
    * The caps, the metrics, the access record and the path report, all read
    * off the one answer.
    */
   private async report(
      ctx: QueryContext,
      args: {
         pinned: Pinned;
         prepared: Prepared;
         governed: Governed;
         ran: Ran;
         servedCopy: ServedCopyServe;
      },
   ): Promise<ModelQueryResults> {
      const { audit, request, privileges, target } = ctx;
      const { sourceName, givens, queryMetadataInput } = request;
      // A named view on a source; a model-level named query has no source.
      const view = target.kind === "view" ? target.queryName : undefined;
      // A view target's call re-rooted on its copy is recorded and counted
      // as the caller made it, `source` and `view`, never as the copy.
      const called =
         ctx.viewCall && "view" in ctx.viewCall ? ctx.viewCall : undefined;
      const { prepared, governed, ran } = args;
      const { answer, executionTime } = ran;
      const {
         result: queryResults,
         rowLimit,
         rowLimitSource,
         queryMetadata: appliedQueryMetadata,
      } = ran.run;
      const decision = governed.decision;

      // A gate that matched nothing is a normal 200 with zero rows,
      // indistinguishable from an empty source, so record it.
      if (decision.grafts.length > 0 && queryResults.totalRows === 0) {
         const first = decision.grafts[0];
         recordRowLevelGateDecision(
            "empty_after_filter",
            first?.callerJoinPath ? "caller_join" : "entry_point",
         );
      }
      // Row cap checked before wrapping (an overflow is maxRows+1 rows, and the
      // wrap builds a larger object graph); then ONE serialization of the shape
      // the caller asked for, measured against the byte cap and returned so
      // nothing stringifies it again. The byte check is best-effort (a clean
      // 413), not OOM prevention; the row cap is. Known gap: MCP's own
      // envelope (mcp/query_envelope.ts) re-stringifies the compact rows
      // unguarded.
      // A wrap failure is mapped as a run failure is (error metric, status);
      // a cap's 413 keeps its own answer.
      // A call of an extract's view or named query target answers with its
      // outputs' result metadata as live gives it.
      restoreTargetOutputMetadata(
         queryResults,
         this.extractTargets(),
         ctx.viewCall && "live" in ctx.viewCall
            ? await ctx.viewCall.live
            : undefined,
      );
      const readExtracts = (ran.extractReads?.length ?? 0) > 0;
      const servedFrom = servedFromOf(answer, readExtracts);
      let serializedWithinCaps: ReturnType<typeof serializeWithinCaps>;
      try {
         serializedWithinCaps = serializeWithinCaps(queryResults, {
            sql: ran.run.sql,
            maxRows: ran.maxRows,
            maxBytes: ran.maxBytes,
            source: "model_query",
            compact: (request.responseShape ?? "full") === "compact",
            timezones: request.columnTimezones
               ? {
                    stored:
                       servedFrom !== undefined &&
                       servedFrom !== "live_fallback",
                 }
               : undefined,
         });
      } catch (err) {
         if (err instanceof PayloadTooLargeError) throw err;
         return this.failQuery(ctx, governed, answer, err);
      }
      const {
         wrapped: wrappedResult,
         serialized: serializedResult,
         timezones,
      } = serializedWithinCaps;
      // Emitted with this size just before report() returns, once nothing left
      // can fail the answer; runQuery's finally covers every earlier throw.
      const servedBytes = responseBytes(serializedResult);
      const metricAttributes = this.queryMetricAttributes({
         environment: queryMetadataInput?.environment,
         status: "success",
         connection: queryResults.connectionName,
         servedFrom,
         mode: ctx.mode,
      });
      queryExecutionHistogram().record(executionTime, metricAttributes);
      // The query's span (`publisher.query`, model.ts) under the same names.
      trace.getActiveSpan()?.setAttributes(
         querySpanAttributes({
            servedFrom,
            mode: ctx.mode,
            measuredOn: ran.measuredOn,
         }),
      );
      // Only when reported, so the counter is absent rather than a false zero.
      const queryCostBytes = queryResults.runStats?.queryCostBytes;
      if (queryCostBytes !== undefined) {
         queryScannedBytesCounter().add(queryCostBytes, metricAttributes);
      }
      // Never fails the query: an unreadable prepared query yields a record
      // with no fields, and a thrown summary yields none.
      try {
         audit.summary = await summarizeQueryAccess({
            // The live runnable carries the author's annotations the summary reads.
            runnable: prepared.liveRunnable,
            modelDef: this.host.modelDef(),
            enforced: decision.enforced,
            apiSources: this.host.sources(),
            modelGivens: this.host.givens(),
            source: called?.source ?? governed.compiledSource ?? sourceName,
            givens,
            bypassAuthorize: privileges.bypassAuthorize,
            grafts: decision.grafts,
            rowCount: queryResults.totalRows,
            ...(called ? { view: called.view } : view ? { view } : {}),
         });
      } catch (err) {
         logger.debug("Access summary unavailable", {
            modelPath: this.host.modelPath,
            code: errorCodeOf(err),
         });
      }
      // Counted once the run answered, so a variant whose run failed and fell
      // back live counts as skipped (`run_failed`), not used.
      if (ctx.mode !== "simulated") {
         recordVariantRouting(
            answer.considered,
            answer.leg !== "live" && answer.runFailed,
            readExtracts,
         );
      }
      const path = await queryPathFor(
         this.host.servingHost(args.servedCopy),
         answer,
         {
            // The author's own compile: its names, and no grafted gate filter.
            runnable: prepared.liveRunnable,
            sourceName: governed.compiledSource ?? sourceName,
            viewName: view,
            pinned: args.pinned,
            requestText: prepared.queryString,
            includeHidden: !!privileges.includeHiddenFilesAndSources,
            ...(this.host.persistedViewsEnabled()
               ? { queryString: prepared.queryString }
               : {}),
         },
      );
      if (path) path.servedBy = this.servedByWithMode(path.servedBy, ctx, ran);
      if (path) {
         path.servedBy = servedByExtracts(
            path.servedBy,
            ran.extractReads,
            ctx.mode,
         );
      }
      audit.servedFrom = servedFrom ?? null;
      if (servedFrom && ctx.mode === "simulated") audit.mode = "simulated";
      audit.executionTimeMs = Math.round(executionTime);
      if (queryCostBytes !== undefined) audit.scannedBytes = queryCostBytes;
      const recordedPath = path ? accessPathOf(path) : undefined;
      if (recordedPath) audit.path = recordedPath;
      // No report at all (it could not be assembled), as against a report
      // that says live with nothing considered, which records no `path`.
      if (!path) audit.pathUnavailable = true;
      // Only a run that read an extract ran on a storage destination's
      // sessions, whose read log is on.
      if (ran.run.storageRead && readExtracts) {
         audit.storageRead = ran.run.storageRead;
      }
      ran.run.usage?.emit(servedBytes);
      return {
         result: wrappedResult,
         serializedResult,
         compactResult: queryResults.data.value,
         timezones,
         modelInfo: this.host.modelInfo()!,
         dataStyles: this.host.dataStyles(),
         // The cap pushed into the SQL, so a caller can tell a complete result
         // from one silently cut at DEFAULT_QUERY_ROW_LIMIT.
         rowLimit,
         // The author's own limit, or the silent default (only the latter
         // suggests rows were left behind).
         rowLimitSource,
         // From the bag actually attached, not the one supplied.
         queryCorrelationId: appliedQueryMetadata?.query_id ?? null,
         // Per-query attribution the aggregate histogram cannot give;
         // `servedFrom` is the only way to tell a storage answer from a live one.
         servedFrom: servedFrom ?? null,
         inputsCheckedAt: ctx.inputsCheckedAt?.toISOString(),
         ...(path ? { path } : {}),
         executionTimeMs: Math.round(executionTime),
         // Null is "not reported", not zero.
         queryCostBytes: queryCostBytes ?? null,
      };
   }

   /**
    * `servedBy` with how the table that answered came to be (`mode`), what
    * the answer was measured on, and the SQL that reads the table: absent
    * for a live answer.
    */
   private servedByWithMode(
      servedBy: ApiQueryPath["servedBy"],
      ctx: QueryContext,
      ran: Ran,
   ): ApiQueryPath["servedBy"] {
      if (servedBy.kind === "live") return servedBy;
      const mode = ctx.mode;
      return {
         ...servedBy,
         ...(mode ? { mode } : {}),
         ...(ran.measuredOn ? { measuredOn: ran.measuredOn } : {}),
         ...(ran.tableSql ? { tableSql: ran.tableSql } : {}),
      };
   }

   /**
    * The query histogram's labels. No query or view name and no source name:
    * they are author-chosen, so they would carry tenant names into shared
    * metrics and grow a series per name; the query's span carries them.
    */
   private queryMetricAttributes(
      args: QueryMetricArgs,
   ): Record<string, string | number | undefined> {
      return queryMetricAttributes(this.host, args);
   }

   /**
    * The opaque 403 for a run that failed binding its givens, when a gate
    * grafted onto `runnable` reads a given the caller did not supply, else
    * undefined. Bad givens surface as Malloy `runtime-given-*` errors, mapped
    * to a 400 (the prefix is a pinned coupling to Malloy's error codes, read
    * in governance/givens.ts). But a grafted gate's givens bind in the same
    * prepare, before any SQL runs, and Malloy's message names the missing
    * one, which `docs/authorize.md` promises a denied caller never sees.
    */
   private unboundGateGivenDenial(
      err: unknown,
      runnable: CallerRunnable,
      givens: Record<string, unknown> | undefined,
      label: string,
   ): AccessDeniedError | undefined {
      if (!isGivenBindingFailure(err)) return undefined;
      const governor = this.host.governor;
      const denial = governor.unboundGateDenial(
         runnable,
         givens,
         label,
         governor.authorizeReferencedGivenNames,
      );
      if (denial) {
         logger.debug("Gate given unbound; denying opaquely", {
            packageName: this.host.packageName,
            modelPath: this.host.modelPath,
            code: errorCodeOf(err),
         });
      }
      return denial;
   }
}

/** The pinned build manifest, or undefined when nothing database is bound. */
function pinnedManifest(pinned: Pinned): BuildManifest | undefined {
   return pinned.hasEntries ? pinned.compilerManifest : undefined;
}

/** The serve-time extract refusal `error` is, if it is one. */
function extractRefusalReasonOf(
   error: unknown,
): ExtractRefusalReason | undefined {
   // An extract with no table here answers `load-table-unbuilt`; one past
   // its bound, `load-table-expired`; one refused at load, its refusal's own
   // code.
   if (error instanceof SourceRefusedError && error.extract) {
      if (error.finding.code === "load-table-unbuilt") return "awaiting_build";
      if (error.finding.code === "load-table-expired") return "expired";
      return "refused";
   }
   if (error instanceof ExtractRefinementRefusedError) return "refinement";
   if (error instanceof ExtractTimezoneRefusedError) return "timezone";
   if (error instanceof StoredTableUnavailableError && error.extract) {
      return "awaiting_build";
   }
   if (error instanceof ExtractCatalogUnreadableError) {
      return "catalog_unreadable";
   }
   if (error instanceof PackageManifestUnavailableError) {
      return "manifest_unread";
   }
   return undefined;
}

/**
 * What a routed answer's run reads over `pinned`: the manifest it runs with
 * (its leg's, {@link runManifestOf}; `withoutRollups` for a view or query
 * leg), as Malloy reads it, each entry also under its compiler key and the
 * answer's own table under its key over any sibling's. A stored answer's
 * table that Malloy files under a key not its address is read under that
 * key, as the leg compiled it; a run that failed reads none. The live
 * compile reads no table at all: an explicit empty manifest, since with none
 * Malloy falls back to the manifest the model's runtime was reloaded with,
 * which no freshness window filters and no path report names.
 */
/**
 * The decline codes a rollup, view or query leg gives when it covers the
 * query but has no table to read: none built, or past its freshness bound.
 */
const COVERING_DECLINES = new Set([
   "rollup_stale",
   "view_stale",
   "query_stale",
   "rollup_not_built",
   "view_not_built",
   "query_not_built",
]);

/** Whether a table that `pinned` serves answers for a source, by its `sourceID`. */
function answeredBy(pinned: Pinned): (sourceID: string) => boolean {
   return (id) =>
      pinned.snapshot.bindings.some(
         (b) => b.sourceIDs?.includes(id) && pinned.serves(b),
      );
}

/** The stored tables of `snapshot`, by connection and handle. */
function storedHandles({ bindings }: Pinned["snapshot"]) {
   const stored = new Map<string, Map<string, string>>();
   for (const { connectionName, virtualHandle, tablePath } of bindings) {
      const there = stored.get(connectionName) ?? new Map<string, string>();
      stored.set(connectionName, there.set(virtualHandle, tablePath));
   }
   return stored;
}

/** See `QueryReads.fromTables`: of the compiled sources that an answer `reached`. */
function fromTablesIn(reached: readonly unknown[], { snapshot }: Pinned) {
   const stored = storedHandles(snapshot);
   return (sourceID: string): boolean | undefined => {
      const held = reached.filter(
         (source) => (source as { sourceID?: unknown }).sourceID === sourceID,
      );
      if (held.length === 0) return undefined;
      return held.every((_sourceDef) =>
         sourceReads({ _sourceDef }, stored)?.every(
            ({ handle }) => handle !== undefined,
         ),
      );
   };
}

/**
 * Whether `runnable`, over the served copy, reads a table beside the stored ones; also
 * when that cannot be told (author SQL).
 */
async function scansWarehouse(
   runnable: QueryMaterializer,
   { snapshot }: Pinned,
): Promise<boolean> {
   const { structRef, compositeResolvedSourceDef, pipeline, modelDef } =
      await readPreparedQuery(runnable);
   const stored = storedHandles(snapshot);
   const reads = queryTableReads(
      compositeResolvedSourceDef ?? resolveStructRefSource(structRef, modelDef),
      pipeline,
      stored,
   );
   return !reads || reads.some(({ handle }) => handle === undefined);
}

/**
 * A rollup, persisted view or persisted query that covers `answer`'s query
 * (its leg declined only for want of a table it may read: `*_not_built` or
 * `*_stale`, naming the table) and whose fallback refuses live, with whether
 * it was never built, or undefined.
 */
function refusingCoveringTable(
   answer: {
      considered: readonly Pick<
         Answer["considered"][number],
         "code" | "tableIds" | "members"
      >[];
   },
   store: Pinned["store"],
): (TableRefusal & UnnamedTable) | undefined {
   for (const c of answer.considered) {
      const declines = [
         ...(c.code !== undefined
            ? [{ code: c.code, tableIds: c.tableIds }]
            : []),
         ...Object.entries(c.members ?? {}).map(([name, m]) => ({
            code: m.code,
            tableIds: m.tableIds,
            name,
         })),
      ];
      for (const d of declines) {
         if (!COVERING_DECLINES.has(d.code)) continue;
         for (const id of d.tableIds ?? []) {
            const refusal = store.refusalAt(id);
            if (refusal) {
               return {
                  ...refusal,
                  sourceName:
                     refusal.sourceName ?? ("name" in d ? d.name : undefined),
                  address: id,
                  storedQuery: d.code.startsWith("query_"),
               };
            }
         }
      }
   }
   return undefined;
}

/**
 * Why a source that must not be answered live is refused when its table is good and
 * no model reads it: for `reason`, where the model over it did not compile.
 */
function unreadTableWhy(
   reason: ServedCopyProblemReason | undefined,
   unread: UnreadTable | undefined,
): string {
   const never =
      "Its freshness.fallback is refuse, so it does not answer live while nothing reads its table, and ";
   if (unread === "form_unread") {
      return `${never}the model that reads it could not be read this time. The next query tries again.`;
   }
   return reason === undefined
      ? `${never}no source of this file reads its table. Import the stored source into this file too.`
      : `${never}its text over its table does not compile or reads something else (${reason}). Neither a retry nor a rebuild repairs that. The package's served-copy-not-served warning says what to change.`;
}

/**
 * How a routed run's manifest files compiler keys: `pinned` never across
 * a key the pin resolves in conflict (a serving run); `plan-order` as every compile and build
 * upstream always has, the first in plan order filling a shared key (a
 * build compiled over stored tables, whose read set its build checks).
 */
type KeyFiling = "pinned" | "plan-order";

function routedRead(
   answer: Answer,
   pinned: Pinned,
   withoutRollups: BuildManifest | undefined,
   filing: KeyFiling = "pinned",
): RoutedRead {
   const runManifest = runManifestOf(answer, {
      pinned: pinnedManifest(pinned),
      withoutRollups,
      live: EMPTY_BUILD_MANIFEST,
   });
   const keyed =
      answer.leg !== "live" && !answer.runFailed
         ? answer.answer.keyedTable
         : undefined;
   const keyedTable =
      keyed && runManifest?.entries[keyed.tableId] ? keyed : undefined;
   const keys = pinned.snapshot.compilerKeys;
   return {
      runManifest,
      keyedTable,
      readsOf:
         filing === "pinned"
            ? (read, m) => pinned.store.readsOf(read, m)
            : (read, m) => readsUnderCompilerKeys(read, m, keys),
      // The relation map delivered through the filed manifest: each entry
      // under the key Malloy files it under (never across a conflict, for
      // a serving run), and the answer's own table under its key.
      effectiveBuildManifest: manifestUnderCompilerKey(
         filing === "pinned"
            ? pinned.store.file(runManifest)
            : underCompilerKeys(runManifest, keys),
         keyedTable,
      ),
   };
}

/** The table addresses a routed run read, from the entries it recorded. */
function readAddresses(read: RoutedRead, recorded: ReadonlySet<string>) {
   return read.readsOf(
      readsByAddress(recorded, read.keyedTable),
      read.runManifest,
   );
}

/**
 * How ad-hoc caller `query`, compiled as `runnable`, is answered when it does
 * not compile: the boundary's 404 when the boundary deferred and a source the
 * text names is not queryable (`offSurface`), otherwise the compiler's
 * problems as a 400. Undefined when it compiles, or when the failure is an
 * unbound given, which the run path answers. The query route's settling
 * (`ModelServing.settleCompileError`), shared with the load-time `.malloynb`
 * cell check (`Model.consoleCellRefusal`) so the two cannot settle apart.
 */
export async function settledCompileError(
   runnable: { getPreparedQuery(): Promise<unknown> },
   query: string,
   boundary: "cleared" | "deferred",
   unqueryableTextRefusal: (
      query: string,
      compileError: MalloyError,
   ) => Error | undefined,
): Promise<
   | { refusal: Error; compileError: MalloyError; offSurface: boolean }
   | undefined
> {
   const compileError = await compileErrorOf(runnable);
   if (!compileError || isGivenBindingFailure(compileError)) return undefined;
   const unqueryable =
      boundary === "deferred"
         ? unqueryableTextRefusal(query, compileError)
         : undefined;
   return unqueryable
      ? { refusal: unqueryable, compileError, offSurface: true }
      : {
           refusal: queryCompileError(compileError, query),
           compileError,
           offSurface: false,
        };
}

/**
 * Before any compile: caller text may not declare an authorize gate (it
 * would override the author's). Names are also quoted below; checking them
 * too is defence in depth.
 */
function assertNoCallerAnnotations(request: QueryRequest): void {
   const { query, sourceName, queryName } = request;
   for (const [field, callerText] of [
      ["query", query],
      ["source_name", sourceName],
      ["query_name", queryName],
   ] as const satisfies readonly (readonly [
      AuthorizeGuardField,
      string | undefined,
   ])[]) {
      if (!callerText) continue;
      try {
         // A name is interpolated mid-line, so it is never lexed as text of its own.
         if (field === "query") assertNoCallerAuthorizeAnnotation(callerText);
         else assertNoAuthorizeTagLike(callerText);
      } catch (err) {
         // The only signal a rejection emits: the stage's catch skips the
         // query histogram for a BadRequestError.
         recordAuthorizeGuardRejection(field);
         throw err;
      }
   }
   if (query) assertNoCallerClassificationAnnotation(query);
}

/** The usage hook for a statement, when its caller says which connections are metered. */
function statementUsage(
   input: ModelQueryMetadataInput | undefined,
   packageName: string,
): StatementUsageHook | undefined {
   if (!input?.meteredSource || !input.environment) return undefined;
   return {
      source: input.meteredSource,
      environment: input.environment,
      package: packageName,
   };
}

/**
 * The one request `govern()` judges: the caller's givens, the ceiling over the audit, and how a graft
 * recompiles on the scope it lands on; a query adds its boundary,
 * its caller's text and region, and whether it was routed past a gate.
 */
function governRequestOf(r: {
   givens: GovernRequest["givens"];
   ceiling: NonNullable<GovernRequest["ceiling"]>;
   graft: Pick<GovernRequest, "recompile" | "graftScope">;
   query?: Pick<
      GovernRequest,
      | "bypassAuthorize"
      | "boundary"
      | "callerRegion"
      | "callerQueryText"
      | "routedPastEntryPointGate"
      | "reprovesGivenTerms"
   >;
}): GovernRequest {
   return {
      givens: r.givens,
      ...r.query,
      // Last, so nothing a query passes can replace how the graft recompiles.
      ...r.graft,
      ceiling: r.ceiling,
   };
}

/**
 * A stored answer's values written as live writes them, when the query's
 * live dialect is Postgres: its big integers rounded as live rounds them
 * (`liveRoundsBigIntegersAsPostgres`), and the float4 values a `storage=`
 * table holds written as live's JSON stage writes a float4
 * (`liveWritesFloat4AsPostgres`). A live compile that cannot say its dialect
 * leaves the answer as it ran, and so does a served compile whose IR cannot
 * be read.
 */
async function roundStoredAnswerAsLive(
   result: PreparedRun["result"],
   liveRunnable: QueryMaterializer,
   served: {
      runnable: Pick<QueryMaterializer, "getPreparedQuery">;
      bindings: readonly Binding[];
   },
): Promise<void> {
   let dialect: string;
   try {
      dialect = (await liveRunnable.getPreparedQuery()).dialect;
   } catch {
      return;
   }
   if (liveRoundsBigIntegersAsPostgres(dialect)) {
      roundBigIntegersAsLive(result as unknown as ResultRows);
   }
   if (!liveWritesFloat4AsPostgres(dialect)) return;
   const float4 = float4ColumnsByHandle(served.bindings);
   if (float4.size === 0) return;
   let shape: Float4Shape;
   try {
      const view = await readPreparedQuery(served.runnable);
      const live = await readPreparedQuery(liveRunnable);
      shape = float4OutputShape(
         {
            query: view.query,
            root: resolveStructRef(view.structRef, view.modelDef),
            liveQuery: live.query,
         },
         float4,
      );
   } catch {
      return;
   }
   roundFloat4AsLive(result as unknown as Float4ResultRows, shape);
}

/**
 * Whether `error` is one Publisher raised itself (a refusal, a 404, a bad
 * request, a compile error), not the warehouse's: never a reason to
 * re-check.
 */
function isPublisherError(error: unknown): boolean {
   return (
      error instanceof SourceRefusedError ||
      error instanceof ModelCompilationError ||
      error instanceof BadRequestError ||
      error instanceof AccessDeniedError ||
      error instanceof MalloyError
   );
}

/**
 * The compiled query and model of `prepared`'s live runnable: what the
 * query-time checks walk (an extract's refinement and timezone reads, the
 * refusal provider's reach).
 *
 * MALLOY-GAP(unfiled): the prepared query's compiled form is internal; a
 * public read of a query's struct and its model would replace this.
 */
async function compiledQueryOf(
   runnable: Parameters<typeof readPreparedQuery>[0],
): Promise<{ query: unknown; modelDef: ModelDef | undefined }> {
   // The one reader of a prepared query's compiled form (model/ir).
   const compiled = await readPreparedQuery(runnable);
   return { query: compiled.query, modelDef: compiled.modelDef };
}

/** What `runnable` reads, beside what the query reads over the author's own model. */
async function compiledFormsOf(
   runnable: Parameters<typeof compiledQueryOf>[0],
   live: Parameters<typeof compiledQueryOf>[0],
): Promise<CompiledQuery & { givens: unknown }> {
   const formOf = async (one: Parameters<typeof compiledQueryOf>[0]) => {
      const { query, modelDef } = await compiledQueryOf(one);
      const contents = modelDef?.contents as
         | Record<string, unknown>
         | undefined;
      return { query, contents, givens: modelDef?.givens };
   };
   const form = await formOf(runnable);
   return live === runnable ? form : { ...form, asWritten: await formOf(live) };
}

/** Every stored table a routed answer reads, by address. */
function storedTablesOf(answer: Exclude<Answer, { leg: "live" }>): string[] {
   return [
      ...new Set([
         ...(answer.answer.tablesRead ?? []).map((b) => b.virtualHandle),
         ...answer.databaseRead,
         // Every other table the answer is judged to read: a database
         // rollup's own, which `databaseRead` records only after a run that
         // succeeded, and one the served copy reaches only through a join.
         ...judgedTableIdsOf(answer.answer),
      ]),
   ];
}

/** Every stored table `answer`, or its run that failed, reads, by address. */
function everyTableOf(answer: Exclude<Answer, { leg: "live" }>): string[] {
   // A view's or keyed table's id is in `databaseRead` only after a run that
   // succeeded, and this is asked of one that failed too.
   const { viewTable, keyedTable } = answer.answer;
   const own = [viewTable, keyedTable].flatMap((t) =>
      t?.tableId === undefined ? [] : [t.tableId],
   );
   return [...storedTablesOf(answer), ...own];
}

/** Whether `error` is that a stored table that `answer` reads is not there. */
function isStoredTableGone(
   answer: Answer,
   error: unknown,
   { snapshot }: Pinned,
): boolean {
   const missing = missingTableName(error)?.map((part) => part.toLowerCase());
   if (answer.leg === "live" || !missing) return false;
   const read = new Set(everyTableOf(answer));
   const tables = [
      ...snapshot.bindings.flatMap((b) =>
         read.has(b.virtualHandle) ? [b.tablePath] : [],
      ),
      ...[...read].flatMap((id) => snapshot.entries[id]?.tableName ?? []),
   ];
   return tables.some((table) => {
      const path = table.replace(/["`]/g, "").toLowerCase().split(/[.:]/);
      // Each may leave out the database or the schema.
      const given = Math.min(path.length, missing.length);
      return path.slice(-given).join(".") === missing.slice(-given).join(".");
   });
}

/** Whether a table `answer` reads is lost since the pin. */
function lostSincePin(answer: Answer, { snapshot }: Pinned): boolean {
   return (
      answer.leg !== "live" &&
      everyTableOf(answer).some((address) => snapshot.lost?.(address))
   );
}

/** Whether a connection edit since the pin unbound a table `answer` reads. */
function unboundSincePin(answer: Answer, pinned: Pinned): boolean {
   if (answer.leg === "live") return false;
   return (
      pinned.snapshot.unboundSince?.(everyTableOf(answer)) === true ||
      lostSincePin(answer, pinned)
   );
}

/**
 * A rollup answer's own stored table ids, as its leg names them for the
 * gate (`gateTablesRead`): its `freshness.fallback` governs a store failure
 * as its base's does, and a missing one is failed closed. None for any other
 * answer.
 */
function rollupTableIdsOf(routed: {
   rollupMember?: string;
   gateTablesRead?: readonly object[];
}): string[] {
   return routed.rollupMember === undefined ? [] : judgedTableIdsOf(routed);
}

/** The ids of the tables in `gateTablesRead`. */
function judgedTableIdsOf(routed: {
   gateTablesRead?: readonly object[];
}): string[] {
   return (routed.gateTablesRead ?? []).flatMap((t) => {
      // The leg's table read carries the table's id as its handle.
      const id = (t as { virtualHandle?: unknown }).virtualHandle;
      return typeof id === "string" ? [id] : [];
   });
}
