// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { gitHubTreeRef } from "../package_sources/github_url";
import type { LastCompile, ReadOutcome } from "../../storage/DatabaseInterface";
import type { FetchedManifest } from "../materialization";
import { rawTableFacts } from "./raw_table_facts";
import { readableManifestLocation } from "../package_sources/https_fetch";
import {
   recordInputCheckDuration,
   recordInputCheckIncomplete,
} from "../inputs/inputs_metrics";
import { inputKey } from "../model/ir/column_reads";
import {
   awaitsCheck,
   coverVerdict,
   ownRefusalOf,
   type InputCheckState,
} from "../inputs/verdict";
import { settings } from "../../settings";
import {
   bindingRecordPassedOver,
   contractAbsent,
   contractUnreadable,
   storedTableWidened,
   tableEntryMissing,
   finishFinding,
   modelRefused,
   incompleteInputCount,
   inputTypeUnchecked,
   nothingServable,
   inputCheckMode,
   type CheckRead,
   type FindingDraft,
   type LoadFinding,
} from "../inputs/binding_check";
import { contractAnswers, contractConfig } from "../inputs/contract_config";
import {
   contractIdentity,
   ownVerdictOf,
   verdictMap,
} from "../inputs/check_state";
import {
   heldForFirstCheck,
   refusedToBuilds,
   withHeld,
} from "../inputs/duckdb_release_reads";
import type { LoadInputsResult } from "./load/protocol";
import {
   runBindingCheck,
   type BindingCheckResult,
} from "./load/run_binding_check";
import {
   refusalFindingFor,
   refusalOf,
   refusedSourcesOf,
   refusedToModels,
   verdictsOf,
   type InputVerdict,
} from "../inputs/refusal";
import {
   contractForms,
   inferredContractsOf,
   inputRowsOf,
   readingsThroughContract,
   skippedInputsText,
   tablesLackingNativeTypes,
   unreadOnly,
   UPSTREAM_TYPES_UNREAD,
   upstreamTypesUnreadMessage,
   withNativeTypes,
   withReadingsNow,
   withUpstreamReadings,
   type ContractForms,
   type PackageLoadInputs,
   type InferredContractWire,
   type InputName,
   type InputRowWire,
   type VersionContract,
} from "../inputs/contract";
import { trackBackgroundWork } from "../core/background_work";
import {
   commitLoad,
   enterLoadPhase,
   logLoadFailure,
   noteLoadFailure,
   packageLoadSignal,
   throwIfLoadAborted,
   waitUnlessAborted,
   withPackageLoadDeadline,
} from "../sessions/package_load_deadline";
import type { ExtractReaderStoredSource } from "../materialization/domain/plan_input";
import { namesExtractAddress } from "../materialization/domain/extract_generation";
import {
   ALL_PEERS,
   type DigestPeers,
   digestSharedConnections,
   inheritDigestConnections,
   recordDigestConnections,
} from "../connections/connection_digest_peers";
import type {
   BoundTables,
   OriginDescribe,
   StoredEntriesOnly,
} from "../materialization";
import {
   ExtractBinder,
   extractBinderOf,
   type ExtractEnvironment,
   type OriginCheck,
} from "../extracts/extract_binding";
import {
   plannedExtractGenerationBound,
   type ExtractManifestEntry,
} from "../materialization/domain/extract_resolution";
import { describeExtractColumns } from "../extracts/describe_extract";
import { extractRefinedLines } from "../extracts/extract_query_checks";
import type {
   BoundTableContract,
   StoredAddressPort,
} from "../materialization/domain/plan_input";
import {
   quotedIdentifier,
   quotedPath,
   stringLiteral,
} from "../core/malloy_text";
import { INCREMENTAL_NO_MERGE_KEY_CODE } from "../materialization/plan/incremental_policy";
import { PACKAGE_SANDBOX_CONNECTION } from "../connections/connection_config";
import {
   catalogConnection,
   connectionAsConfigured,
   inheritConnectionConfigs,
   isExtractBound,
   managedSchemas,
   managedSchemasOf,
   publisherSchemasOf,
   extractScopeOf,
   recordConnectionsAsConfigured,
   recordConnectionType,
} from "../connections/connection_type";
import { UnknownConnectionKeys } from "../address/stored_identity";
import { storedAddressPortOf } from "./stored_address_port";
import type { VersionFiles } from "../versions/package_content_hash";
import { droppedEntryWarnings } from "../versions/version_file_hashes";
import {
   readLiveUpstreamTypes,
   readTargetContainers,
   readUpstreamSchemas,
   reportRefusedLoadPlan,
   withNameProblems,
   withheldKeysOf,
   addressMoved,
   connectionMismatch,
   connectionsByAddress,
   withoutWithheldKeys,
   unfinalizedPostgresSQL,
} from "../materialization";
import type { PlannedReads } from "../materialization/domain/compiled_build_plan";
import {
   type UpstreamSchemaReadings,
   type UpstreamTable,
   upstreamTableKey,
   type UpstreamTypes,
} from "../materialization/domain/upstream_schemas";
import {
   type TargetContainer,
   targetContainerKey,
   type TargetContainerReadings,
} from "../materialization/domain/target_containers";
import * as fs from "fs/promises";
import { realpathSync } from "fs";
import * as path from "path";
import { fileURLToPath, pathToFileURL } from "url";

import "@malloydata/db-duckdb/native";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { findingSeverity } from "../core/annotations/annotation_reader";
import {
   Connection,
   ConnectionRuntime,
   EmptyURLReader,
   FixedConnectionMap,
   MalloyConfig,
   MalloyError,
   Model as MalloyModel,
   SourceDef,
   type ModelDef,
   type TableSourceDef,
} from "@malloydata/malloy";
import { lazyHistogram, withSpan } from "../../telemetry";
import {
   type EntitiesModelFile,
   type EntitiesQueryRoute,
   entitiesFindingCode,
   extractPackageEntities,
   type ModelEntitiesPlan,
} from "../entities/extract";
import type { SourceAddress } from "../entities/internal_types";
import { toApiEntities } from "../entities/to_api";
import { indexedDimensionsOf } from "../entities/index_reach_record";
import type {
   IndexedDimension,
   WorkerIndexReach,
} from "../materialization/domain/index_upstreams";
import { isUnconditionalDenyAuthorize } from "../governance/access_gates";
import { splitSourcePath } from "../entities/explore_walk";
import { components } from "../../api";
import {
   adoptOutcomeExtracts,
   getPackageLoadPool,
   type LoadPackageOutcome,
} from "./load/package_load_pool";
import type { LoadPackageRequest } from "./load/protocol";
import { modelReadKeys } from "./load/job_files";
import type { StaleCompileError } from "./package_lifecycle";
import { queryBoundaryActive } from "../core/package_manifest";
import { findingWording } from "../../finding_wording";
import {
   DEFAULT_PACKAGE_RETRIEVAL,
   type PackageRetrievalSettings,
} from "./package_retrieval_settings";
import {
   API_PREFIX,
   GIVENS_DOCS_URL,
   INDEX_MODEL_NAME,
   MODEL_FILE_SUFFIX,
   NOTEBOOK_FILE_SUFFIX,
   PACKAGE_MANIFEST_NAME,
} from "../../constants";
import {
   BadRequestError,
   BuildPlanRefreshingError,
   DatabaseBusyError,
   isDuckDBRefusal,
   type LoadRefusal,
   ModelCompilationError,
   ModelRefusedError,
   VersionLoadRefusedError,
   PackageManifestError,
   PackageNotFoundError,
   ServiceUnavailableError,
   ConnectionSetupCrashedError,
   DuckDBInstanceReplacingError,
   DuckDBInstanceUnrecoverableError,
   SkillSetsUnavailableError,
   SourceRefusedError,
   type SkillSetNotFoundReason,
   type WorkflowNotFoundReason,
} from "../../errors";
import { applyExtensionSessionSettings } from "../duckdb/duckdb_session_setup";
import {
   notePackageSandboxBuilt,
   withPackageSandboxUse,
} from "../duckdb/package_sandbox_use";
import type { AuthorSqlInventory } from "../model/author_sql_inventory";
import {
   authorSqlRefusals,
   type AuthorSqlWarning,
   duckDBInstanceId,
   sandboxedDuckDBOptions,
} from "../duckdb/duckdb_lockdown";
import {
   closeMalloyConfig,
   retireEvictedDuckDBConnection,
   invalidatedInstanceOf,
   isDuckDBConnectionClosed,
   ownDuckDBConnection,
} from "../duckdb/duckdb_hard_close";
import { fatalErrorType, watchDuckDBKillers } from "../../duckdb_fatal";
import {
   logSetupCrash,
   mustEvictDuckDBConnection,
   withDuckDBIsolationScope,
} from "../duckdb/duckdb_instance_sharing";
import { formatDuration, logger } from "../../logger";
import { errorCodeOf } from "../../error_code";
import {
   decidedAgainst,
   withheldFrom,
   withholdsCopy,
} from "../extracts/extract_stored_upstreams";
import { ExtractStatusCache } from "../extracts/extract_status_cache";
import type { PlannedExtract } from "../materialization/domain/extract_generation";
import {
   recordReportDiscovery,
   recordReportDiscoveryDuration,
   summarizeReportDiscovery,
   type ReportDiscoveryDuring,
   type ReportFileStatus,
} from "../reports/report_metrics";
import {
   recordManifestBindDegraded,
   recordSourceDeclined,
} from "../../materialization_metrics";
import {
   LOAD_DURATION_BUCKETS_MS,
   recordEntitiesFindings,
   recordIndexUpstreamsUnknown,
   recordPackageLoadPhaseDurations,
   recordPackageLoadPhases,
   type PackageLoadStatus,
} from "../../package_load_metrics";
import {
   assertSafeEnvironmentPath,
   safeJoinUnderRoot,
} from "../../path_safety";
import {
   advertisedSkills,
   BUNDLED_SKILL_NAMES,
   NO_DEFAULT_SKILLS,
   readSkillSetFile,
   skillSetChars,
   skillSetFilePath,
   skillSetSummary,
   skillSetView,
   type DefaultSkills,
} from "../skills/package_skills";
import {
   adoptWorkflows,
   DEFAULT_SKILL_SET,
   emptyWorkflows,
   SKILL_SET_NOT_SERVED,
   WORKFLOW_NOT_SERVED,
   type ServedWorkflows,
} from "../skills/package_workflows";
import { mintServedRevision } from "../core/package_revision";
import {
   BuildManifest,
   BuildPlan,
   FreshnessManifest,
   ManifestEntry,
   entryDestination,
} from "../materialization/domain/types";
import type { KeptTable } from "../materialization/domain/types";
import type {
   IncrementalCheckFinding,
   UnprovenGeneration,
} from "../materialization/domain/incremental";
import { underCompilerKeys } from "../materialization/domain/binding";
import {
   confinedPackagePath,
   errMessage,
   listPackageTree,
   readPackageURL,
   recordCompiledTexts,
} from "../../utils";
import { packageResource } from "../core/api_resource";
import type {
   DatabaseSourceEligibility,
   PersistNameProblem,
} from "../materialization/domain/package_plan";
import {
   PackageMaterialization,
   type PackageMaterializationView,
   toTableNameManifest,
} from "../materialization/package_materialization";
import {
   materializationConfigWarnings,
   type QueryMetadataDeclaration,
} from "../materialization/plan/materialization_config_validation";
import type { QueryMetadata } from "../connections/query_metadata";
import { createEventLoopYielder } from "../core/event_loop_yield";
import { CELLS_UNREADABLE } from "../reports/notebook";
import {
   deprecatedFormatWarnings,
   recordDeprecatedFormatUsage,
} from "../deprecated/lints";
import { duckDBOldSqlWarnings } from "../model/duckdb_old_sql";
import {
   isPublisherTableName,
   PHYSICAL_TABLE_READ_BY_NAME,
   physicalTableReadMessage,
} from "../model/physical_table_reads";
import { filterNoteWarnings } from "./filter_note_warnings";
import {
   arrayQueryJoinRefusal,
   arrayQueryJoins,
   governsAccess,
   noteGovernsAccess,
} from "../model/ir/array_query";
import {
   carriesCeilingLeaks,
   classificationLeaks,
   classificationWarnings,
   prepareCeilingQueries,
   type PreparedCeilingQueries,
} from "./classification_report";
import {
   classificationSummary,
   type ApiClassificationSummary,
} from "./classification_summary";
import {
   isTruncatedWalkFinding,
   JOIN_BYPASS,
   joinBypasses,
} from "./join_bypass";
import {
   recordDeprecatedManifestKeys,
   recordSkillsDirNotRead,
   SKILLS_DIR_NOT_READ,
} from "../deprecated/manifest_keys";
import {
   isMalloynbPath,
   listMalloynbCellFindings,
   MALLOYNB_CELL_CHECK_FAILED,
   MALLOYNB_CELL_REFUSED,
   MALLOYNB_CELLS_LISTED,
} from "../deprecated/malloynb";
import {
   EXPLORES_IMPORTER,
   exploresSurfaceFiles,
   exploresSurfaceFix,
   reportListedInExploresMessage,
} from "../deprecated/explores";
import {
   lintNotebookText,
   reportedByDashboardLint,
} from "../reports/notebook_lint";
import {
   buildReportManifest,
   dropGridTileLayoutFindings,
   factsReportTag,
   lintReport,
   lintDrillTargets,
   lintGivenTags,
   lintSelfDrills,
   lintUndiscoveredReport,
   queryTiles,
   tileTarget,
   type ServedReportManifest,
   type ReportModelFacts,
} from "../reports/report_manifest";
import {
   isReportEligiblePath,
   isRootIndexPath,
   readReportTagOfText,
   reportName,
   type ReportLayout,
   type ReportTag,
} from "../reports/report";
import {
   duckdbTablePathLiteral,
   TablePath,
   UnquotableIdentifierError,
} from "../core/quoting";
import { refuseTransientlyUnread } from "../../transient_database_errors";
import { redactSecrets } from "../../redaction";
import { Model, RENDER_TAG_CHECK_FAILED_CODE, RENDER_TAG_CODE } from "./model";
import {
   callerVisibleText,
   rewriteErrorMessage,
   withPackageRelativeErrors,
} from "../../package_relative_text";
import {
   PackageModelPolicy,
   type OffSurfaceContext,
   type QueryBoundaryPolicy,
} from "../model/model_policy";
import { persistNameProblems } from "../materialization/plan/persist_annotation_validation";
import {
   applyLoadGates,
   assertOutcomeStagesAvailable,
   assertServingIdentityShipped,
   loadOutcomeOrThrow,
   refuseAuthorSql,
   refuseInvalidAnnotations,
   warnInvalidExplores,
   type LoadGatedPackage,
} from "./package_load_gates";
import {
   compileFailureOf,
   failedCompile,
   findingLines,
   holdsFailedRead,
} from "../core/last_compile";
import { plansProxiesAsHost } from "../core/simulation";
import {
   inheritSessionCapConnections,
   sessionCapFindingsOf,
} from "../sessions/cap_findings";
import { sha256Hex } from "../address/digest";

type ApiDatabase = components["schemas"]["Database"];
type ApiModel = components["schemas"]["Model"];
type ApiReport = components["schemas"]["Report"];
type ApiReportManifest = components["schemas"]["ReportManifest"];
type ApiReportCells = components["schemas"]["ReportCells"];

/** One report discovery found and serves, keyed by its path. */
interface ServedReport {
   /** Package-relative path: the report's identity. */
   path: string;
   /** The basename, a display label. */
   name: string;
   layout: ReportLayout;
   /** Tiles, or name and layout plus `error` if it failed to compile; absent on a `.malloynb`. */
   manifest?: ServedReportManifest & { error?: string };
   /** A `.malloy` report's compiled text ("" when unreadable); absent on a `.malloynb`. */
   text?: string;
}
/**
 * What discovery found one file to be, for a file that carries an artifact
 * tag (`docs/reports-design.md` §1):
 *
 * - `served`: a report the package serves (`report`).
 * - `tileless`: a grid report whose `tiles=` is missing or empty, not served
 *   until it has one.
 * - `invalid`: a model-level tag that makes no report: it does not parse, or
 *   it sets the removed `kind=`.
 * - `dropped`: a report that could not be read.
 *
 * Every status but `served` is explained by the lint. A `.malloy` of any
 * status is still the builder's to save (see {@link Package.isWritableReport}).
 * The type is {@link ReportFileStatus}, which the discovery metrics label by.
 */

interface ReportFile {
   status: ReportFileStatus;
   /** The basename, a display label. */
   name: string;
   /** The compiled facts, when the file has them; what the lint reads. */
   facts?: ReportModelFacts;
   /** Set when `status` is `served`. */
   report?: ServedReport;
}

/** What one discovery pass found; kept so the lint can re-run without re-discovering. */
interface ReportDiscovery {
   /** Every file that carries an artifact tag, and every `.malloynb`, by path. */
   files: Map<string, ReportFile>;
   /** Every compiled model's facts, for the package-wide drill and given lints. */
   allFacts: Map<string, ReportModelFacts>;
   /** Root `index.malloy` files (any letter case) whose artifact tag is ignored. */
   taggedIndexPaths: string[];
   /** Linear reports whose cells the reader refused. */
   readerWarnings: ReportWarning[];
}

export type ApiPackage = components["schemas"]["Package"];
type ApiPackageServingState = components["schemas"]["PackageServingState"];
type ApiModelEntities = components["schemas"]["ModelEntities"];
type ApiPackageWarning = NonNullable<ApiPackage["warnings"]>[number];

/** The code of an extract that reads a table its version's contract does not hold. */
const EXTRACT_UNCHECKED = "load-extract-unchecked";

/** A GitHub `/tree/<ref>` location served from another ref (#2225). */
export const LOCATION_REF_NOT_FOUND = "location-ref-not-found";

/** A report finding: a package warning that always names its code. */
type ReportWarning = ApiPackageWarning & { code: string };

/** A file a reload could not recompile and kept serving from its last good model. */
interface KeptModel {
   modelPath: string;
   /** The recompile's error, package-relative. */
   error: string;
   /** The sources the kept model declares, sorted. */
   sources: string[];
}

/** The package's warning code for a {@link KeptModel}. */
export const MODEL_RECOMPILE_FAILED = "model-recompile-failed";

/**
 * The package's warning code for a build plan a run found moved that could
 * not be derived again ({@link Package.replanWhereDefinitionChanged}).
 */
export const PLAN_REDERIVE_FAILED = "materialization-plan-rederive-failed";

/** The code of the finding for a build plan that could not be derived. */
const BUILD_PLAN_UNAVAILABLE_CODE = "build-plan-unavailable";

/** The code of the finding for a build plan that left out refused model files. */
const BUILD_PLAN_INCOMPLETE_CODE = "build-plan-incomplete";

/**
 * How long after a failed {@link Package.replanWhereDefinitionChanged} the
 * same addresses wait before they are re-derived again, doubling with each
 * failure in a row up to {@link DEFINITION_REPLAN_BACKOFF_CAP_MS}: each try
 * refetches every schema the package reads.
 */
export const DEFINITION_REPLAN_BACKOFF_MS = 30_000;
const DEFINITION_REPLAN_BACKOFF_CAP_MS = 30 * 60_000;

/**
 * The `model-recompile-failed` warning for `kept`, naming its sources.
 */
function recompileFailedWarning(kept: KeptModel): ApiPackageWarning {
   return {
      code: MODEL_RECOMPILE_FAILED,
      model: kept.modelPath,
      reason: "compile_failed",
      message:
         `${kept.modelPath} did not recompile, so its sources ` +
         `(${kept.sources.join(", ") || "none"}) are served from the model ` +
         `it last compiled: ${kept.error}`,
      severity: "warn",
   };
}
type ApiServeVerdict = components["schemas"]["ServeVerdict"];

interface ClassificationMemo {
   forModels: Map<string, Model>;
   listing: string;
   summary?: { value: ApiClassificationSummary | undefined };
   warnings?: ApiPackageWarning[];
   joinBypass?: string[];
   duckDBOldSql?: ApiPackageWarning[];
}
type ApiWorkflow = components["schemas"]["Workflow"];
type ApiWorkflowSummary = components["schemas"]["WorkflowSummary"];
type ApiSkillSet = components["schemas"]["SkillSet"];
type ApiSkillSetSummary = components["schemas"]["SkillSetSummary"];
type ApiSkillSetFileRead = components["schemas"]["SkillSetFileRead"];
type ApiServedSource = components["schemas"]["ServedSource"];

type ApiColumn = components["schemas"]["Column"];
type ApiTableDescription = components["schemas"]["TableDescription"];
// A thunk resolves environment connections against the config generation
// active at lookup time, not the one current when the package loaded.
type PackageConnectionInput =
   | MalloyConfig
   | Map<string, Connection>
   | (() => MalloyConfig);

/**
 * The failure `status` label shared by the load-duration histogram and the
 * per-phase load metrics, so both slice failures identically.
 */
export function packageLoadFailureStatus(error: unknown): PackageLoadStatus {
   if (error instanceof ModelCompilationError || error instanceof MalloyError) {
      return "compilation_error";
   }
   if (
      error instanceof BadRequestError ||
      error instanceof PackageManifestError
   ) {
      return "policy_rejected";
   }
   if (error instanceof DatabaseBusyError) {
      return "database_busy";
   }
   // Before the 503 below: a replacement is one too, but no pool is short.
   if (isDuckDBRefusal(error)) {
      return error instanceof DuckDBInstanceUnrecoverableError
         ? "connection_unrecoverable"
         : "connection_replacing";
   }
   if (error instanceof ServiceUnavailableError) {
      return "pool_unavailable";
   }
   return "error";
}

/**
 * The fields a package response computes rather than stores: the warnings,
 * a reload's receipt, a dry run's verdicts, and the serving, binding, build
 * plan and secure-givens fields 0.27.0 removed from the response, which a
 * client of an older server may still send back. Never stored, so a caller
 * that round-trips a response (a version load, a manifest rebind) cannot
 * freeze them: the next read computes them again.
 */
const COMPUTED_PACKAGE_FIELDS: readonly string[] = [
   "manifestBindingStatus",
   "manifestEntryCount",
   "boundManifestUri",
   "boundManifestDigest",
   "servedRevision",
   "sourceContentSha",
   "contentHash",
   "serveVerdicts",
   "buildPlan",
   "secureGivens",
   "exploresWarnings",
   "warnings",
];

/** Why a join-bypass finding is a warning and not a refusal (docs/authorize.md, "Gates are edge controls"). */
const JOIN_BYPASS_NOTE =
   "Each gate governs only the source a query enters through, so exposing these rows to every " +
   "caller this entry admits is the author's choice, and a compliance review flags it; " +
   "otherwise apply the fix above.";

/**
 * A package's in-memory DuckDB sandbox. Caller SQL and model text reach it, so
 * it runs under Malloy's sandboxed policy: no network, its filesystem confined
 * to the package directory (duckdb_lockdown.ts). Takes the options Malloy's
 * `duckdb` factory is given (duckdb_connection_parity.spec.ts).
 */
export function buildPackageSandbox(packagePath: string): DuckDBConnection {
   return new DuckDBConnection({
      name: "duckdb",
      databasePath: ":memory:",
      ...sandboxedDuckDBOptions(packagePath),
   });
}

/**
 * How long a {@link Package.replanIfContainersAppeared} check is reused: a
 * host's manifest poll or plan read costs one catalog read per window.
 */
const CONTAINER_RECHECK_MS = 10_000;

/** The longest a query or a run waits for a version's first input check. */
const FIRST_CHECK_WAIT_MS = 5_000;

/**
 * `work`, or past `ms` a rejection with `timedOut()`; `work` carries on
 * either way.
 */
function boundedWait<T>(
   work: Promise<T>,
   ms: number,
   timedOut: () => Error,
): Promise<T> {
   let timer: ReturnType<typeof setTimeout> | undefined;
   return Promise.race([
      work,
      new Promise<never>((_, reject) => {
         timer = setTimeout(() => reject(timedOut()), ms);
      }),
   ]).finally(() => clearTimeout(timer));
}

/**
 * Malloy's problem codes for a failure to read what a model reads, rather
 * than a fault in its text: a table's or a `.sql()` source's schema that
 * could not be fetched, and a connection that could not be found. Malloy
 * gives every failed `.sql()` schema read `invalid-sql-source`, a refused
 * login and SQL that is wrong in itself alike, so both are here.
 */
const READ_FAILURE_CODES = new Set([
   "failed-to-fetch-table-schema",
   "failed-to-fetch-sql-source-schema",
   "invalid-sql-source",
   "invalid-connection-for-table-source",
   "invalid-connection-for-sql-source",
]);

/**
 * Whether a model's compile error is one of the package's text: Malloy
 * diagnostics, no error among them a failure to read a table, a `.sql()`
 * source or a connection ({@link READ_FAILURE_CODES}). An error with no
 * diagnostics (a connection lookup or transport failure the compile threw)
 * is not.
 */
function compileOfText(error: { malloyProblems?: unknown[] }): boolean {
   const problems = error.malloyProblems ?? [];
   return (
      problems.length > 0 &&
      !problems.some((p) => {
         const problem = p as { code?: unknown; severity?: unknown };
         return (
            problem.severity !== "warn" &&
            problem.severity !== "debug" &&
            typeof problem.code === "string" &&
            READ_FAILURE_CODES.has(problem.code)
         );
      })
   );
}

/** A recompile in place that failed, of a package with a published surface: it names and quotes no file. */
const RECOMPILE_FAILED =
   "A model file no longer compiles against the tables it reads now, so its sources are served from the model it last compiled. loadErrors in the server's status has the error.";

/**
 * How a recompile in place ended: a file that failed keeps its last good
 * model. Undefined when a file failed with an error that says nothing of the
 * package, as a load records nothing of one.
 */
function recompileResult(outcome: LoadPackageOutcome, hasSurface: boolean) {
   const errors = outcome.models.flatMap((m) => m.compilationError ?? []);
   if (errors.length === 0) {
      return { result: "succeeded" as const, finishedAt: new Date() };
   }
   const failures = errors.map((error) =>
      compileFailureOf(Model.deserializeCompilationError(error)),
   );
   const failure =
      failures.find((f) => f?.result === "unread") ??
      failures.find((f) => f !== undefined);
   return failure?.result === "failed" && hasSurface
      ? failedCompile(RECOMPILE_FAILED)
      : failure;
}

/** `file` with every symlink on its path resolved, as far as it exists. */
function canonicalPath(file: string): string {
   const resolved = path.resolve(file);
   try {
      return realpathSync(resolved);
   } catch {
      const parent = path.dirname(resolved);
      return parent === resolved
         ? resolved
         : path.join(canonicalPath(parent), path.basename(resolved));
   }
}

/**
 * The file, package-relative, that a model's compile problems lie in when
 * it is not the model itself (`modelPath`, package-relative): what it
 * imports that did not compile. Undefined when every located problem is the
 * model's own. Both sides are compared as canonical paths, so a package
 * reached through a symlink (`/var` and `/private/var` on macOS) never
 * reads a file's own error as its import's.
 */
export function importedFileOf(
   problems: readonly unknown[],
   packagePath: string,
   modelPath: string,
): string | undefined {
   const root = canonicalPath(packagePath);
   const own = canonicalPath(path.join(root, modelPath));
   for (const p of problems) {
      const url = (p as { at?: { url?: unknown } })?.at?.url;
      if (typeof url !== "string") continue;
      let file: string;
      try {
         file = canonicalPath(fileURLToPath(url));
      } catch {
         continue;
      }
      if (file === own) continue;
      return path.relative(root, file).split(path.sep).join("/");
   }
   return undefined;
}

/** The handle keys of the inputs a check read, as {@link verdictsOf} takes them. */
function checkedInputsOf(
   checked: readonly { connectionName: string; handle: string }[] | undefined,
): ReadonlySet<string> | undefined {
   return checked
      ? new Set(checked.map((c) => inputKey(c.connectionName, c.handle)))
      : undefined;
}

/**
 * Whether a load checks its version's inputs before it answers: one held to a
 * contract, unless the version was accepted before (`check: later`). Such a
 * load still does when it adds the native types its contract lacks, since a
 * table that changed adds none.
 */
function checksOnLoad(inputs: PackageLoadInputs | undefined): boolean {
   if (!inputs?.contract) return false;
   return (
      inputs.check !== "later" ||
      (inputs.completes === true &&
         tablesLackingNativeTypes(inputs.contract).some(
            (t) => !namesExtractAddress(t.table),
         ))
   );
}

/** What {@link Package.readInputCheck} read. */
export interface InputCheck {
   /** The reads it was made for, by identity. */
   reads: readonly CheckRead[];
   /** Absent for a version with no contract. */
   inputs?: BindingCheckResult;
   /** Absent when no extract was described; `unread` when describing them failed. */
   extracts?: OriginCheck | "unread";
   /** When it started, a `performance.now()` instant. */
   started: number;
}

/** A reload's extract tier, as {@link BindingLifecycle.bindCompiled} takes it. */
function extractsOf(options: ReloadAllModelsOptions): {
   extracts?: Record<string, ManifestEntry>;
} {
   return options.extracts !== undefined ? { extracts: options.extracts } : {};
}

interface ReloadAllModelsOptions {
   ifChanged?: boolean;
   /**
    * The extract tier to bind with the database tier, in the same commit:
    * both move or neither ({@link BindingLifecycle.bindCompiled}). Absent,
    * the extract tier is left as it is.
    */
   extracts?: Record<string, ManifestEntry>;
   /** Told when the recompile is done and the bind's commit begins. */
   onCommit?: () => void;
   /**
    * A manifest bind over a binding that serves: a table at an address
    * served from a stored table now whose read failed on a transient
    * database error stops the reload before it changes anything
    * (TransientTableReadError), so the tables bound before keep
    * serving instead of answering live.
    */
   refuseTransientlyUnread?: ReadonlySet<string>;
}

/**
 * What the environment knows of one copy's binding while the binding is split
 * per copy (docs/design/server-domain.md §1.5): mutable fields of the copy,
 * written by the environment under the version slot's lock, that live and die
 * with it. They replace the environment's side tables keyed by the copy, and
 * move to the VersionSlot's Binding with SD-P6.
 */
export interface CopyBindingFacts {
   /**
    * The manifest it last bound, as fetched: what a refused bind's restore
    * binds again (restoreBinding), since the URI may hold another build by
    * then.
    */
   boundManifest?: { uri: string; manifest: FetchedManifest };
   /**
    * The signature of what it last bound from the store, so a settle
    * rebinds only when the store moved since (settleSharedBindings).
    */
   storeBindingRead?: string;
   /** A loaded version already settled once it became findable. */
   settled: boolean;
   /**
    * It loaded unchecked because the contract store could not be read: it is
    * re-checked on the timer, as a missing table's refusal is, until a load
    * reads the store.
    */
   storeUnread: boolean;
}

export class Package implements LoadGatedPackage {
   /** See {@link CopyBindingFacts}. */
   readonly bindingFacts: CopyBindingFacts = {
      settled: false,
      storeUnread: false,
   };
   private readonly environmentName: string;
   private packageName: string;
   private packageMetadata: ApiPackage;
   private databases: ApiDatabase[];
   private models: Map<string, Model> = new Map();
   /**
    * The policy every model in {@link models} was constructed with (each holds
    * `modelPolicy.forModel(path)`): curation, query boundary, sibling
    * resolution and freshness. Replaced together with `models` on a reload.
    */
   private modelPolicy: PackageModelPolicy;
   /**
    * The classification walks over the `models` map and the listing metadata
    * they were computed for: `explores` and `queryableSources` are all
    * `applyQueryBoundaryToModels` reads, so a PATCH that changes neither keeps it.
    */
   private classificationMemo: ClassificationMemo | undefined;
   /**
    * What every `.malloy` model declares, in the form an indexer reads
    * (`Package.entities`). Computed once at load from the models as they
    * compiled then, before any manifest is bound, and frozen; a reload that
    * rebinds models does not change it.
    */
   private entities: readonly ApiModelEntities[] | undefined;
   /**
    * The compiled files whose entities the last {@link computeEntities}
    * planned on the main thread rather than taking the load worker's plan.
    */
   private entitiesPlannedHere: readonly string[] = [];
   /**
    * The fingerprinted `#(index)` dimensions of {@link entities}, with the
    * build IDs each fingerprint compile recorded, for the build plan's
    * `indexes` ({@link recordIndexUpstreams}); and the ms those recordings
    * took, wherever the entities were planned.
    */
   private indexedDimensions: IndexedDimension[] = [];
   private indexReachMs = 0;
   private packagePath: string;
   private malloyConfig: MalloyConfig;
   /**
    * Loaded by a dry run, to check and discard: its load records no
    * per-package or deprecated-usage metrics. See {@link Package.create}.
    */
   private dryRun = false;
   /**
    * This load is an explicit refresh (a reload, a publish): it reads its
    * upstream tables' column types from their catalogs again rather than
    * keep this process's readings (readUpstreamSchemas).
    */
   private refreshesUpstreamSchemas = false;
   /** What this load captured of the version's input contracts (docs/inputs.md). */
   private inputs: LoadInputsResult | undefined;
   /** Whether this load captured {@link inputs}' contract, rather than being handed it. */
   private capturedContract = false;
   /** Whether this load read readings the contract it was handed lacked ({@link completeInputContract}). */
   private completedContract = false;
   /** Whether a check's findings hold here: this copy's own, or the last one's it started from. */
   private inputsChecked = false;
   /** The inputs this copy's last check read, by handle key; undefined when it did not say. */
   private checkedInputs: ReadonlySet<string> | undefined;
   /** The `.sql()` inputs a check has ever read here under this contract, by handle key. */
   private inputsRead: ReadonlySet<string> = new Set();
   /**
    * What the serving models read of each input: what a check reads. A new
    * array each time the models are replaced, so a check started before is
    * told from one of the models served now.
    */
   private inputReads: readonly CheckRead[] = [];
   /** See {@link LoadInputsResult.uncheckedExtracts}: this load's. */
   private uncheckedExtracts: readonly string[] = [];
   /** What is reported of the version's inputs: {@link standingFindings}, then {@link checkFindings}. */
   private inputFindings: LoadFinding[] = [];
   /** What the load itself found (a refused model file, a contract it could not read), which no check re-reads. */
   private standingFindings: LoadFinding[] = [];
   /** What the last check found. */
   private checkFindings: LoadFinding[] = [];
   /** When the last check ended; undefined before the first. */
   private inputsCheckedAt: string | undefined;
   /** Whether a check has read what the models installed now are bound to. */
   private inputsCheckedNow = false;
   /** Settled when the check {@link firstInputCheck} waits for ends; undefined while nobody waits. */
   private inputCheckEnded: PromiseWithResolvers<true> | undefined;
   /** The last check failed, or could not describe the extracts. */
   private inputCheckFailed = false;
   /**
    * The `load-contract-unreadable` finding for the inputs of a handed
    * contract this release could not decode, which compile live: kept
    * across a manifest bind, whose check covers only the rest
    * (docs/inputs.md, §2).
    */
   private skippedInputsFinding: LoadFinding | undefined;
   /** The tables whose types this load's own contract lacks ({@link completeInputContract}). */
   private upstreamTypesUnread: readonly UpstreamTable[] = [];
   /** The `contractLocation` this load read its contract from, if any. */
   private loadedContractLocation: string | undefined;
   /** What a query the warehouse rejects calls, to check this version's inputs again. */
   private inputRecheck: (() => void) | undefined;
   /** Told when a bind installed new models, whose inputs are then checked. */
   private inputReadsReplaced: (() => void) | undefined;
   /**
    * Each input's binding (docs/inputs.md, §3): bound, or refused by its
    * binding check, by {@link inputKey}. Undefined when nothing is refused
    * here: a version with no contract, a capture, or observe mode.
    */
   private inputVerdicts: Map<string, InputVerdict> | undefined;
   /** The phase this copy's findings carry: `query` for a query's re-check. */
   private findingPhase: "load" | "query" = "load";
   /**
    * The package's materialization state: build plan, eligibility, bound
    * manifest, serve routing and persistence-policy findings.
    */
   private readonly mz = new PackageMaterialization({
      packageName: () => this.packageName,
      environmentName: () => this.environmentName,
      versionId: () => this.getVersionId(),
      inputContract: () => this.getInputContract(),
      metadata: () => this.packageMetadata,
      models: () => this.models,
      modelPolicy: () => this.modelPolicy,
      packagePath: () => this.packagePath,
      malloyConfig: () => this.malloyConfig,
      connection: (name) => this.getMalloyConnection(name),
      buildPlanPackage: this,
      publishedSurface: () => this.publishedSurface(),
      extractGenerationBound: (entries, planned) =>
         plannedExtractGenerationBound(
            entries as readonly ExtractManifestEntry[],
            planned,
            Date.now(),
         ),
   });
   /**
    * The package's materialization: its plan, bindings, verdicts and
    * warnings. Callers reach the facade through this one accessor.
    */
   public materialization(): PackageMaterializationView {
      return this.mz;
   }
   // The load path is the only writer of these; the accessors let a spec that
   // isolates a filter set them on the package.
   protected set buildPlan(plan: BuildPlan | null) {
      this.mz.plan.buildPlan = plan;
   }
   protected set databaseSourceEligibility(
      eligibility: DatabaseSourceEligibility | undefined,
   ) {
      this.mz.plan.databaseSourceEligibility = eligibility;
   }
   // Non-fatal render-tag findings across the models; a bad tag does not fail
   // the load, so this is its signal.
   private renderTagWarnings: ApiPackageWarning[] = [];
   /**
    * `model-recompile-failed`: each file the last {@link reloadAllModels}
    * could not recompile and kept serving from its last good model.
    */
   private recompileFailedWarnings: ApiPackageWarning[] = [];
   /**
    * Why this package serves a model kept from before a failed recompile
    * ({@link keepLastGoodModels}), reported as a `stale: true` load error;
    * undefined while every installed model is its files' latest compile.
    */
   private keptModelStaleness: StaleCompileError | undefined;
   /**
    * For each installed model that compiled, the digest of every file it read
    * at that compile, by URL (see {@link compiledFromOf}): what tells a
    * recompile that failed on an unchanged file (a table dropped under it)
    * from one that failed on an author's edit.
    */
   private compiledFrom = new Map<string, ReadonlyMap<string, string>>();
   /**
    * The sha256 of every file and notebook the load read
    * (`LoadPackageOutcome.fileDigests`, `notebookDigests`) when its gates
    * passed: the only text a reload installs a recompile of
    * ({@link readsGatedText}).
    */
   private gatedDigests: Readonly<Record<string, string>> | undefined;
   /**
    * What the models were last compiled against (by {@link reloadAllModels},
    * or by a load given its manifest), so a rebind can skip the compile.
    * `compiledFor` is the part of the entries a compile reads
    * ({@link compileKeyOf}); `bound` the whole entries last bound (freshness
    * and schemas too), undefined while none has been; `quoted` the entries
    * the compile quoted, from `quotedFrom`. Every other part is compared by
    * identity: any other reload, database bind or plan change since makes
    * the next rebind recompile.
    */
   private reloadedFor:
      | {
           compiledFor: string;
           bound: string | undefined;
           quotedFrom: string;
           quoted: FreshnessManifest;
           models: Map<string, Model>;
           database: unknown;
           buildPlan: unknown;
           connectionEdits: number;
        }
      | undefined;
   /** Bumped by each connection edit {@link markBuildPlanStale} records. */
   private connectionEdits = 0;
   /** The last {@link replanIfContainersAppeared} check, reused while recent. */
   private containerRecheck:
      | { at: number; pending: boolean; promise: Promise<boolean> }
      | undefined;
   /**
    * The {@link replanWhereDefinitionChanged} re-derivation in flight, and
    * the addresses the runs that joined it reported.
    */
   private definitionReplan:
      | { promise: Promise<boolean>; joined: Set<string> }
      | undefined;
   /**
    * The last {@link replanWhereDefinitionChanged} that failed: the plan it
    * left in force, the sources the run found moved, and why; the addresses
    * it tried (sorted, space-joined), how many times in a row, and when
    * they may be tried again. Warned of while that plan serves; a
    * derivation that succeeds replaces the plan, which ends the warning.
    */
   private definitionReplanFailure:
      | {
           plan: BuildPlan | null;
           sources: string[];
           error: string;
           addresses: string;
           failures: number;
           retryAt: number;
        }
      | undefined;
   /** The annotations the entities extraction left out, as warnings. */
   private entitiesWarnings: ApiPackageWarning[] = [];
   private reportWarnings: ReportWarning[] = [];
   /** Refused `.malloynb` cells the last lint named only in a summary warning. */
   private malloynbCellsUnlisted = 0;
   /** Linear reports whose cells the reader refused; set with the reports. */
   private readerWarnings: ReportWarning[] = [];
   // Every served report keyed by path, in path order, computed per load (the
   // tag only changes with the models). A grid report that failed to compile
   // stays, carrying its error. Its keys define what is a report for the query
   // boundary; each `text` lets a report's derived sources prove their origin.
   private reports = new Map<string, ServedReport>();
   /** Every file discovery found carrying an artifact tag, with its status. */
   private reportFiles = new Map<string, ReportFile>();
   /**
    * Under an active query boundary, each declaration a listed non-report file
    * exports (keyed by {@link Model.definitionIdentity}), with the first such
    * file by path and the name it exports it under: where the surface serves
    * it. Set with the boundary; empty without one.
    */
   private servedSourceAddresses = new Map<string, SourceAddress>();
   /** The last discovery, which the lint re-runs over. */
   private discovery?: ReportDiscovery;
   /** Manifest deprecations the load tolerated, reported at publish and in `warnings`. */
   private manifestWarnings: string[] = [];
   /**
    * What this package is serving, refreshed on every load. `servedRevision`
    * identifies the load; `sourceContentSha` says whether the served bytes changed.
    */
   private servedRevision: string = mintServedRevision();
   private sourceContentSha: string = "";
   /**
    * The skill sets and workflows the manifest declares, as the load worker
    * walked them, installed with the content sha so an edit to either is
    * covered by the reload receipt by construction.
    */
   private workflows: ServedWorkflows = emptyWorkflows();
   /** The skills the package advertises: its `default` skill set's, read from `workflows.sets`. */
   private packageSkills: DefaultSkills = NO_DEFAULT_SKILLS;
   /** What the load worker found in the manifest that an earlier release read and this one does not. */
   private manifestFindings: ApiPackageWarning[] = [];
   /** The manifest's `retrieval` block (prompt files included), re-read on reload. */
   private retrievalSettings: PackageRetrievalSettings =
      DEFAULT_PACKAGE_RETRIEVAL;
   // OTel's default buckets stop at 10s and would censor the slow tail.
   private static packageLoadHistogram = lazyHistogram(
      "malloy_package_load_duration",
      "Time taken to load a Malloy package",
      { buckets: LOAD_DURATION_BUCKETS_MS },
   );

   /**
    * A config with no connections of its own (a package constructed without
    * one): none of its connections can share a digest, which it records so a
    * bind does not read it as unknown.
    */
   private static bareMalloyConfig(): MalloyConfig {
      const config = new MalloyConfig({ connections: {} });
      recordDigestConnections(config, []);
      return config;
   }

   /** The `#@ persist name=` mistakes the raw text of its models shows. */
   private persistNameProblems: PersistNameProblem[] = [];

   constructor(
      environmentName: string,
      packageName: string,
      packagePath: string,
      packageMetadata: ApiPackage,
      databases: ApiDatabase[],
      models: Map<string, Model>,
      malloyConfig: MalloyConfig = Package.bareMalloyConfig(),
      /**
       * The policy `models` were hydrated with. Omitted only where `models`
       * are not this package's own hydrations (spec doubles, an empty map).
       */
      modelPolicy: PackageModelPolicy = new PackageModelPolicy(),
   ) {
      this.modelPolicy = modelPolicy;
      this.environmentName = environmentName;
      this.packageName = packageName;
      this.packagePath = packagePath;
      this.packageMetadata = Package.storableMetadata(packageMetadata);
      this.databases = databases;
      this.models = models;
      this.malloyConfig = malloyConfig;
      this.applyDiscoveryPolicyToModels();
      this.applyQueryBoundaryToModels();
      this.applySiblingModelResolverToModels();
      this.applyInputRefusalsToModels();
   }

   public getServedRevision(): string {
      return this.servedRevision;
   }

   public getSourceContentSha(): string {
      return this.sourceContentSha;
   }

   /** Throws for an unread walk, since an unread set is not an absent workflow or skill set; a name the manifest never declared is still absent. */
   private readable(
      declares?: { workflow: string } | { skillSet: string },
   ): ServedWorkflows {
      const { unavailable } = this.workflows;
      if (
         unavailable !== undefined &&
         (declares === undefined ||
            ("workflow" in declares
               ? unavailable.declared.includes(declares.workflow)
               : unavailable.declaredSets.includes(declares.skillSet)))
      ) {
         throw this.skillSetsUnavailable(unavailable.reason);
      }
      return this.workflows;
   }

   private skillSetsUnavailable(reason: string): SkillSetsUnavailableError {
      return new SkillSetsUnavailableError(
         `Skill sets and workflows are unavailable for package '${this.packageName}': ${reason}. They are read when the package loads, so this lasts until it reloads.`,
      );
   }

   /** The agent skills this package advertises: its `default` skill set's, with the names that set may serve in place of a bundled skill. None without a `default`, and unavailable only when `default` is declared. */
   public defaultSkills(): DefaultSkills {
      this.readable({ skillSet: DEFAULT_SKILL_SET });
      return this.packageSkills;
   }

   /** The workflows the manifest declares that passed validation, without their text. */
   public listWorkflows(): ApiWorkflowSummary[] {
      return [...this.readable().workflows.values()].map((w) => ({
         name: w.name,
         ...(w.description !== undefined && { description: w.description }),
         skillSetNames: w.sets.map((set) => set.name),
      }));
   }

   /** The skill sets the manifest declares that are served, in name order, without their skills. */
   public listSkillSets(): ApiSkillSetSummary[] {
      return [...this.readable().sets.values()].map(skillSetSummary);
   }

   /** Why `name` is not a served `kind`: the walk's refusal when the manifest declares it or refuses its whole declaration, else that it declares none of that name. `withFix: false` leaves off the undeclared name's "use a name the package lists" clause, for a reply that has no list to point at. Undefined when it is served. */
   private notServed<R extends string>(
      kind: "workflow" | "skillSet",
      name: string,
      withFix: boolean,
      reasons: { served: R; declared: R },
   ): { reason: R; message: string } | undefined {
      // A reload can land between a read and this answer, so an unread walk is said before any name is called absent.
      this.readable(
         kind === "workflow" ? { workflow: name } : { skillSet: name },
      );
      const served =
         kind === "workflow"
            ? this.workflows.workflows.has(name)
            : this.workflows.sets.has(name);
      if (served) return undefined;
      const code =
         kind === "workflow" ? WORKFLOW_NOT_SERVED : SKILL_SET_NOT_SERVED;
      const message =
         this.workflows.declarationRefusal ??
         this.workflows.warnings.find(
            (w) => w.code === code && w.subject === name,
         )?.message;
      return message
         ? { reason: reasons.served, message }
         : {
              reason: reasons.declared,
              message: `No ${kind === "workflow" ? "workflow" : "skill set"} named '${name}' is declared in package '${this.packageName}'.${withFix ? " Fix: use a name the package lists." : ""}`,
           };
   }

   public workflowNotServed(
      name: string,
      withFix = true,
   ): { reason: WorkflowNotFoundReason; message: string } | undefined {
      return this.notServed("workflow", name, withFix, {
         served: "WORKFLOW_NOT_SERVED",
         declared: "WORKFLOW_NOT_DECLARED",
      });
   }

   public skillSetNotServed(
      name: string,
      withFix = true,
   ): { reason: SkillSetNotFoundReason; message: string } | undefined {
      return this.notServed("skillSet", name, withFix, {
         served: "SKILL_SET_NOT_SERVED",
         declared: "SKILL_SET_NOT_DECLARED",
      });
   }

   /** The package-relative paths an edit to which changes what is served: each skill set's folder and each instructions file. */
   public workflowPaths(): readonly string[] {
      return this.workflows.watched;
   }

   /**
    * The package-relative data files whose content this load's extract
    * addresses hash: an edit to one is a package reload, which hashes it
    * again and derives the build plan with it.
    */
   public extractHashedFiles(): readonly string[] {
      return extractBinderOf(this.malloyConfig)?.hashedFiles() ?? [];
   }

   /**
    * Whether `relative`, package-relative, is a data file this load's
    * extracts read by content (hashed, or matched by a pattern they read):
    * a save of one is a package reload in watch mode.
    */
   public extractReadsFile(relative: string): boolean {
      return extractBinderOf(this.malloyConfig)?.readsFile(relative) ?? false;
   }

   private servedSource(definitionSha?: string): ApiServedSource {
      const versionId = this.getVersionId();
      return {
         environment: this.environmentName,
         package: this.packageName,
         // A published version's reply can be fetched again by it after
         // `latest` moves; absent for a package with no versions.
         ...(versionId ? { versionId } : {}),
         sourceContentSha: this.sourceContentSha,
         ...(definitionSha !== undefined && { definitionSha }),
      };
   }

   /**
    * One workflow resolved, pinned to the load and content it was read from:
    * its instructions and every set it lists, each whole and as `getSkillSet`
    * serves it. `summary` swaps each skill file's text for its size; the pin is
    * the same because both are views of one resolved definition. Undefined when
    * the workflow is not served.
    */
   public getWorkflow(
      name: string,
      skills: "full" | "summary" = "full",
   ): ApiWorkflow | undefined {
      const workflow = this.readable({ workflow: name }).workflows.get(name);
      if (!workflow) return undefined;
      return {
         name,
         ...(workflow.description !== undefined && {
            description: workflow.description,
         }),
         instructions: workflow.instructions.text,
         skillSets: workflow.sets.map((set) => skillSetView(set, skills)),
         warnings: workflow.shadowing,
         source: this.servedSource(workflow.definitionSha),
      };
   }

   /** One skill set, whole, pinned to the load it was read from; undefined when it is not served. */
   public getSkillSet(
      name: string,
      skills: "full" | "summary" = "full",
   ): ApiSkillSet | undefined {
      const set = this.readable({ skillSet: name }).sets.get(name);
      if (!set) return undefined;
      return { ...skillSetView(set, skills), source: this.servedSource() };
   }

   /** The JSON characters of the named served sets in each view, summed: what a reply carrying them weighs at least, known without building or measuring them. */
   public skillSetChars(names: readonly string[]): {
      full: number;
      summary: number;
   } {
      const { sets } = this.readable();
      const chars = { full: 0, summary: 0 };
      for (const name of names) {
         const set = sets.get(name);
         if (!set) continue;
         chars.full += skillSetChars(set, "full");
         chars.summary += skillSetChars(set, "summary");
      }
      return chars;
   }

   /** One file of a skill set by its `<skill>/<file>` path, looked up in the set's served files and never joined onto the filesystem; a listed file is matched exactly, then read from disk and re-checked against its listed sha. A binary one answers with a message, not its bytes, and one that changed since load with `changed`. */
   public async getSkillSetFile(
      name: string,
      relativeFilepath: string,
   ): Promise<ApiSkillSetFileRead | { changed: true } | undefined> {
      const set = this.readable({ skillSet: name }).sets.get(name);
      if (!set) return undefined;
      // Taken before the read: a reload that lands during it must not give an old file the new load's identity.
      const source = this.servedSource();
      const relative = skillSetFilePath(relativeFilepath);
      const skillName = relative.split("/")[0]!;
      const skill = set.skills.find((s) => s.dirName === skillName);
      const read = skill && (await readSkillSetFile(skill, relative));
      if (!read) return undefined;
      if ("changed" in read) return read;
      return {
         relative_filepath: relative,
         ...("text" in read
            ? { file_contents: read.text }
            : { message: read.message }),
         digest: set.digest,
         source,
      };
   }

   /**
    * True when the package has a non-empty resolved surface, written or derived
    * from `index.malloy` (so "no `explores` key" does not mean "uncurated").
    * The one test curation, boundary and listing all share.
    */
   private exploresDeclared(): boolean {
      const explores = this.packageMetadata.explores;
      return !!(explores && explores.length > 0);
   }

   /**
    * The "surface widened" notice, set on the reload that lost this package's
    * surface. See {@link noteSurfaceChangeFrom}.
    */
   private surfaceWidenedWarning: string | undefined;
   /** See {@link setFetchedRef}. */
   private locationRefWarning: ApiPackageWarning | undefined;

   /**
    * Warn that this package was curated before the reload and is not now.
    * Losing a surface (deleting or renaming `index.malloy`) is the one curation
    * change nothing else reports: the withheld sources become listed and
    * queryable by name again. (Curation only; `#(authorize)` is unaffected.)
    *
    * `previousSurface` is the resolved `explores` from before the reload. Only
    * a now-`undefined` surface counts: `"explores": []` was asked for and is
    * already warned about. Said once, on the reload that caused it.
    */
   public noteSurfaceChangeFrom(previousSurface: string[] | undefined): void {
      this.surfaceWidenedWarning = undefined;
      if (
         !previousSurface ||
         previousSurface.length === 0 ||
         this.packageMetadata.explores !== undefined
      ) {
         return;
      }
      const message =
         `This package published "${previousSurface.join('", "')}" before the ` +
         `last reload and publishes no surface now, so every model in it is ` +
         `listed and queryable by name again. Fix: if that was not intended, ` +
         `restore ${INDEX_MODEL_NAME} under that exact name.`;
      this.surfaceWidenedWarning = message;
      logger.warn(`Package ${this.packageName} no longer publishes a surface`, {
         packageName: this.packageName,
         detail: message,
      });
   }

   /**
    * True when this package's surface is its `index.malloy`, including a
    * hand-written `explores: ["index.malloy"]` (nothing records a surface's
    * origin), so the remedies it selects are worded for both. Used ONLY to
    * word warnings; it must never gate behavior.
    */
   private surfaceIsIndexModel(): boolean {
      const explores = this.packageMetadata.explores;
      return (
         this.models.has(INDEX_MODEL_NAME) &&
         explores?.length === 1 &&
         explores[0] === INDEX_MODEL_NAME
      );
   }

   /** The declared explore set, or null when discovery is uncurated. */
   private exploreSet(): Set<string> | null {
      const explores = this.packageMetadata.explores;
      return explores && explores.length > 0 ? new Set(explores) : null;
   }

   /** Decide discovery curation (`explores` listing, `export {}` filtering) for every model. */
   private applyDiscoveryPolicyToModels(): void {
      this.modelPolicy.setDiscoveryCuration(this.exploresDeclared());
   }

   /**
    * The sources a caller may query, by the model that publishes them, or
    * undefined when every source is queryable (no surface resolved, or
    * `queryableSources: "all"`). The same files
    * {@link applyQueryBoundaryToModels} admits: the surface's `.malloy` files,
    * not its reports, each with the names its export closure lists.
    */
   private publishedSurface():
      | { modelPath: string; names: string[]; queries: string[] }[]
      | undefined {
      if (this.packageMetadata.queryableSources === "all") return undefined;
      const exploreSet = this.exploreSet();
      if (!this.exploresDeclared() || !exploreSet) return undefined;
      const out: { modelPath: string; names: string[]; queries: string[] }[] =
         [];
      for (const [modelPath, model] of this.models) {
         if (!modelPath.endsWith(MODEL_FILE_SUFFIX)) continue;
         if (!exploreSet.has(modelPath) || this.isServedReport(modelPath)) {
            continue;
         }
         out.push({
            modelPath,
            names: (model.getSources() ?? []).flatMap((source) =>
               source.name ? [source.name] : [],
            ),
            // Named queries are published too (packageCuratedQueries).
            queries: (model.getQueries() ?? []).flatMap((query) =>
               query.name ? [query.name] : [],
            ),
         });
      }
      return out;
   }

   /**
    * Decide each model's query boundary in the model policy, where
    * `Model.runQuery` enforces it (`/compile` is exempt; only
    * `#(authorize)` gates it). Policy: queryable == discoverable. Inert unless
    * the package resolved a surface AND `queryableSources` is "declared" (the
    * default). When active, a model file is an entry point only if it is on
    * the surface.
    */
   private applyQueryBoundaryToModels(): void {
      const exploresDeclared = this.exploresDeclared();
      const exploreSet = this.exploreSet();
      const mode =
         this.packageMetadata.queryableSources === "all" ? "all" : "declared";
      // The PACKAGE-wide surface: the union of every listed model's export
      // closure, so a queryable source stays queryable through a model that
      // imports it (agents often post every query to one model path).
      //
      // Keyed by name to DEFINITION IDENTITIES, never bare names: by name alone,
      // listed A exporting `customers` would admit a different, hidden
      // `customers` that model B resolves. Identity admits only the very
      // declaration a listed model exported.
      // (Requires applyDiscoveryPolicyToModels first, for export curation.)
      let packageCuratedSources:
         | ReadonlyMap<string, ReadonlySet<string>>
         | undefined;
      let packageCuratedQueries:
         | ReadonlyMap<string, ReadonlySet<string>>
         | undefined;
      const servedSourceAddresses = new Map<string, SourceAddress>();
      if (mode === "declared" && exploresDeclared && exploreSet) {
         const sources = new Map<string, Set<string>>();
         const queries = new Map<string, Set<string>>();
         const add = (
            into: Map<string, Set<string>>,
            name: string | undefined,
            identity: string | undefined,
         ): void => {
            // No location ⇒ nothing to prove identity with, so contribute
            // nothing and leave the name to each model's own closure.
            if (!name || !identity) return;
            const existing = into.get(name);
            if (existing) existing.add(identity);
            else into.set(name, new Set([identity]));
         };
         // In path order, so the first file to export a declaration is the
         // one its served address names.
         const byPath = [...this.models].sort(([a], [b]) =>
            a < b ? -1 : a > b ? 1 : 0,
         );
         for (const [modelPath, model] of byPath) {
            // Only .malloy files curate a surface; a listed notebook is invalid
            // and contributes nothing (as in listModels).
            if (!modelPath.endsWith(MODEL_FILE_SUFFIX)) continue;
            if (!exploreSet.has(modelPath)) continue;
            // Nor does a report, even when listed: it reads the surface, it
            // never adds to it.
            if (this.isServedReport(modelPath)) continue;
            for (const source of model.getSources() ?? []) {
               const identity = model.definitionIdentity(source.name);
               add(sources, source.name, identity);
               if (
                  source.name &&
                  identity &&
                  !servedSourceAddresses.has(identity)
               ) {
                  servedSourceAddresses.set(identity, {
                     modelFilePath: modelPath,
                     sourceName: source.name,
                  });
               }
            }
            for (const query of model.getQueries() ?? []) {
               add(queries, query.name, model.definitionIdentity(query.name));
            }
         }
         packageCuratedSources = sources;
         packageCuratedQueries = queries;
      }
      const offSurface: OffSurfaceContext | undefined =
         mode === "declared" && exploresDeclared && exploreSet
            ? {
                 indexModel: this.surfaceIsIndexModel(),
                 files: [...exploreSet].sort(),
              }
            : undefined;
      const boundaries = new Map<string, QueryBoundaryPolicy>();
      for (const modelPath of this.models.keys()) {
         // A `.malloy` report only: a `.malloynb` is a notebook by its format.
         const report = modelPath.endsWith(MODEL_FILE_SUFFIX)
            ? this.reports.get(modelPath)
            : undefined;
         boundaries.set(modelPath, {
            mode,
            exploresDeclared,
            // A discovered report is always an entry point: it is always
            // listed, and the model marks it as admitting nothing of its own.
            isQueryEntryPoint: exploreSet
               ? exploreSet.has(modelPath) || report !== undefined
               : true,
            packageCuratedSources,
            packageCuratedQueries,
            offSurface,
            // The model serves a grid report's tiles and a linear report's
            // cells; both read the surface and add nothing to it.
            layout: report?.layout,
            derivationText: report?.text,
         });
      }
      this.modelPolicy.setQueryBoundaries(boundaries);
      this.servedSourceAddresses = servedSourceAddresses;
   }

   /**
    * Give each Model a lookup from a `file://` URL to a sibling model's own
    * `ModelDef` (see `SiblingModelDefResolver` in `../governance/filter_binding_guard` for
    * why). Rebuilt whenever `this.models` is replaced, so it never resolves
    * against a stale set.
    */
   /** Each model reads this copy's input verdicts as a query runs (docs/inputs.md, §5). */
   private applyInputRefusalsToModels(): void {
      for (const model of this.models.values()) {
         // A model built outside a load (a spec's double) may not take them.
         model.setInputRefusals?.(
            () =>
               this.inputVerdicts &&
               refusedToModels(this.inputVerdicts, this.inputReads),
         );
         model.setInputRecheck?.(() => {
            if (this.rechecksOnWarehouseRejection()) this.inputRecheck?.();
         });
      }
   }

   private applySiblingModelResolverToModels(): void {
      const byUrl = new Map<string, Model>();
      for (const [modelPath, model] of this.models) {
         byUrl.set(
            pathToFileURL(path.join(this.packagePath, modelPath)).toString(),
            model,
         );
      }
      this.modelPolicy.setSiblingModelDefResolver(
         (url: string): ModelDef | undefined => byUrl.get(url)?.getModelDef(),
      );
   }

   static async create(
      environmentName: string,
      packageName: string,
      packagePath: string,
      environmentMalloyConfig: PackageConnectionInput,
      /**
       * Delete `packagePath` if the load fails. Only for a caller that created
       * the directory (a staged install); for any existing directory, deleting
       * on a transient compile error would destroy the source.
       */
      cleanupDirectoryOnFailure: boolean = false,
      /**
       * `dryRun`: load to check, never to serve (`POST …/packages?dryRun=true`).
       * The load is the same; it records no load metrics, deprecated-usage or
       * entities-findings counts, and logs a failure as the caller's answer
       * rather than as an error, since nothing served is affected.
       */
      options: {
         dryRun?: boolean;
         /**
          * The published version this load is, which names its tables per
          * version under `scope: "version"`: set before the load is judged, so
          * the collision check keys the names the version's runs write.
          */
         versionId?: string;
         /**
          * The database entries of the manifest the package is about to be
          * bound to, read while it compiles: its models are hydrated over
          * them, so the bind that follows (`reloadAllModels` with
          * `ifChanged`) binds without compiling the package a second time.
          * Undefined, or a read that fails, loads it as with none; nothing is
          * bound until that bind.
          */
         database?: Promise<FreshnessManifest | undefined>;
         /**
          * An explicit refresh (a reload, a publish): every table and SQL
          * schema the package reads is fetched again rather than read from
          * the schema caches, which keep it after.
          */
         refreshSchemas?: boolean;
         /**
          * The environment's storage destinations, which a package that
          * declares `#(extract)` binds its targets in. Absent, nothing is
          * bound, and a reader of a target reads the managed connection.
          */
         extracts?: ExtractEnvironment;
         /**
          * The version's input contract (docs/inputs.md, §2): the stored one
          * to load with, or whether to capture one. Absent, a published
          * version's load captures one.
          */
         inputs?: PackageLoadInputs;
      } = {},
   ): Promise<Package> {
      return withSpan(
         "publisher.package.load",
         {
            "malloy.environment": environmentName,
            "malloy.package": packageName,
            "publisher.package.dry_run": options.dryRun === true,
         },
         () =>
            // Under the load's deadline: the caller's, or one of its own
            // for a load no entry bounds (a version restored from its row).
            withPackageLoadDeadline(packageName, () =>
               // A failed load's message names the package's files
               // package-relative, whichever path loaded it.
               withPackageRelativeErrors(packagePath, () =>
                  Package.load(
                     environmentName,
                     packageName,
                     packagePath,
                     environmentMalloyConfig,
                     cleanupDirectoryOnFailure,
                     options.dryRun === true,
                     options.versionId,
                     options.database,
                     options.refreshSchemas === true,
                     options.extracts,
                     options.inputs,
                  ),
               ),
            ),
      );
   }

   private static async load(
      environmentName: string,
      packageName: string,
      packagePath: string,
      environmentMalloyConfig: PackageConnectionInput,
      cleanupDirectoryOnFailure: boolean,
      dryRun: boolean,
      versionId?: string,
      database?: Promise<FreshnessManifest | undefined>,
      refreshSchemas: boolean = false,
      extracts?: ExtractEnvironment,
      inputs?: PackageLoadInputs,
   ): Promise<Package> {
      assertSafeEnvironmentPath(packagePath);
      const startTime = performance.now();
      enterLoadPhase("reading the package manifest");
      await Package.validatePackageManifestExistsOrThrowError(packagePath);
      const manifestValidationTime = performance.now();
      logger.info("Package manifest validation completed", {
         packageName,
         duration: formatDuration(manifestValidationTime - startTime),
      });

      // Declared outside the try, so a failed load can release it below.
      let malloyConfig: MalloyConfig | undefined;
      try {
         // Built on the main thread: it owns the native connection handles
         // that serve queries, which cannot cross the isolate boundary. The
         // worker proxies non-duckdb lookups back through it during compile.
         malloyConfig = Package.buildPackageMalloyConfig(
            packagePath,
            typeof environmentMalloyConfig === "function"
               ? environmentMalloyConfig
               : () => Package.toMalloyConfig(environmentMalloyConfig),
            extracts
               ? {
                    packageName,
                    environment: withVersionExtracts(extracts, inputs),
                 }
               : undefined,
         );

         // Read before the compile: what the served copy was loaded from.
         const inventory = await Package.treeInventory(packagePath);
         // Everything the load runs on the package's own sandbox (the data-file
         // probe, an extract's DESCRIBE and collation reads) is its upkeep,
         // never a query (package_sandbox_use.ts).
         const config = malloyConfig;
         const loaded = await withPackageSandboxUse({ upkeep: true }, () =>
            Package.loadViaWorker(
               environmentName,
               packageName,
               packagePath,
               config,
               startTime,
               manifestValidationTime,
               dryRun,
               versionId,
               database,
               refreshSchemas,
               inputs,
            ),
         );
         loaded.treeInventoryAtLoad = inventory;
         return loaded;
      } catch (error) {
         // Before the cleanup's awaits: a deadline passing during them must
         // not replace this load's own error with a timeout.
         noteLoadFailure(error);
         // No caller ever holds a package whose load failed, so its own
         // connections (the package DuckDB the load opened) close here; the
         // environment's connections are not the package's and stay open.
         if (malloyConfig) {
            await closeMalloyConfig(malloyConfig).catch((shutdownError) => {
               logger.warn(
                  `Failed to close the connections of package ${packageName} after a failed load`,
                  { error: errMessage(shutdownError) },
               );
            });
         }
         Package.reportFailedLoad(packageName, error, startTime, dryRun);
         if (cleanupDirectoryOnFailure) {
            await Package.removeFailedPackageDirectory(packagePath);
         } else {
            logger.info(
               `Preserving existing package directory after failed load: ${packagePath}`,
            );
         }
         throw error;
      }
   }

   /** Log a failed load, and count it unless it was a dry run. */
   private static reportFailedLoad(
      packageName: string,
      error: unknown,
      startTime: number,
      dryRun: boolean,
   ): void {
      if (dryRun) {
         logger.info(`Dry-run load of package ${packageName} failed`, {
            packageName,
            dryRun: true,
            error: errMessage(error),
         });
         return;
      }
      logLoadFailure(`Error loading package ${packageName}`, {
         error: errMessage(error),
      });
      this.packageLoadHistogram().record(performance.now() - startTime, {
         "malloy.package": packageName,
         status: packageLoadFailureStatus(error),
      });
   }

   /**
    * Remove a staged package directory whose load failed: one the caller
    * created, never a package's own folder or a watched source directory
    * (see `cleanupDirectoryOnFailure`). Never throws.
    */
   private static async removeFailedPackageDirectory(
      packagePath: string,
   ): Promise<void> {
      try {
         await fs.rm(packagePath, { recursive: true, force: true });
         logger.info(`Cleaned up failed package directory: ${packagePath}`);
      } catch (cleanupError) {
         logger.warn(`Failed to clean up package directory ${packagePath}`, {
            error: cleanupError,
         });
      }
   }

   /** The package's API metadata as the worker read it from publisher.json. */
   private static packageConfigFromOutcome(
      environmentName: string,
      packageName: string,
      outcome: LoadPackageOutcome,
   ): ApiPackage {
      return {
         name: outcome.packageMetadata.name,
         description: outcome.packageMetadata.description,
         location: outcome.packageMetadata.location,
         resource: packageResource(environmentName, packageName),
         explores: outcome.packageMetadata.explores,
         queryableSources: outcome.packageMetadata.queryableSources,
         manifestLocation: outcome.packageMetadata.manifestLocation ?? null,
         // Never null on a loaded package: the control plane reads an absent
         // object as "metadata unavailable" and a present one as authoritative,
         // so null could be misread as a schedule removal.
         materialization: outcome.packageMetadata.materialization ?? {
            schedule: null,
            freshness: null,
         },
         // The canonical home for the tags, mirrored in `materialization` for
         // as long as that deprecated home is supported.
         queryMetadata:
            outcome.packageMetadata.materialization?.queryMetadata ?? null,
         scope: outcome.packageMetadata.scope ?? "package",
      };
   }

   /**
    * Refuse each model file of an accepted version's load that did not
    * compile, where no previous model keeps serving (docs/inputs.md, §5,
    * decided item 27): its placeholder in `models` answers 409
    * `MODEL_REFUSED` with the finding, `load-import-refused` when what failed
    * is a file it imports (a problem located in another file), and the rest
    * of the version serves. A failed curation file (`index.malloy`, or a
    * file `explores` names) refuses the version whole: 422
    * `VERSION_LOAD_REFUSED`, `load-curation-refused`. Returns the findings.
    */
   private static refuseFailedModels(
      outcome: LoadPackageOutcome,
      models: Map<string, Model>,
      packageConfig: ApiPackage,
      packagePath: string,
      modelPolicy: PackageModelPolicy,
      where: { environment: string; package: string; versionId?: string },
      detectedAt: Date,
   ): LoadFinding[] {
      const curation = new Set(
         (packageConfig.explores ?? []).map((e) => e.toLowerCase()),
      );
      curation.add(INDEX_MODEL_NAME);
      // Only a compile error of the package's text refuses a file. A failure
      // to read what it reads (a schema fetch that timed out, a connection
      // that dropped or could not be found, an error with no compile
      // diagnostics at all) fails the load as before, so the next load
      // tries again rather than serving a cached refusal.
      for (const sm of outcome.models) {
         if (!sm.compilationError || compileOfText(sm.compilationError)) {
            continue;
         }
         const error =
            models.get(sm.modelPath)?.getCompilationError() ??
            Model.deserializeCompilationError(sm.compilationError);
         logger.error("Model compilation failed", {
            packageName: where.package,
            modelPath: sm.modelPath,
            error: error.message,
         });
         throw error;
      }
      const findings: LoadFinding[] = [];
      const curationFindings: LoadFinding[] = [];
      for (const sm of outcome.models) {
         if (!sm.compilationError) continue;
         const placeholder = models.get(sm.modelPath);
         const compileMessage =
            placeholder?.getCompilationError()?.message ??
            sm.compilationError.message;
         const imported = importedFileOf(
            sm.compilationError.malloyProblems ?? [],
            packagePath,
            sm.modelPath,
         );
         const isCuration = curation.has(sm.modelPath.toLowerCase());
         const finding = finishFinding(
            modelRefused(
               sm.modelPath,
               compileMessage,
               isCuration
                  ? { code: "load-curation-refused" }
                  : imported !== undefined
                    ? { code: "load-import-refused", imported }
                    : { code: "load-model-refused" },
            ),
            where,
            detectedAt,
         );
         if (isCuration) {
            curationFindings.push(finding);
            continue;
         }
         findings.push(finding);
         models.set(
            sm.modelPath,
            Model.fromCompilationError(
               where.package,
               sm.modelPath,
               sm.modelType,
               new ModelRefusedError(sm.modelPath, finding),
               { policy: modelPolicy.forModel(sm.modelPath) },
            ),
         );
      }
      if (curationFindings.length > 0) {
         logger.warn("A published version's curation file did not compile", {
            packageName: where.package,
            versionId: where.versionId,
         });
         throw new VersionLoadRefusedError(curationFindings);
      }
      if (findings.length > 0) {
         logger.warn("A published version's model files are refused", {
            packageName: where.package,
            versionId: where.versionId,
            refused: findings.map((f) => f.location?.sourceName),
            codes: [...new Set(findings.map((f) => f.code))],
         });
      }
      return findings;
   }

   /**
    * Turn the worker's compiled models into live `Model`s and validate their
    * render tags (here, because the renderer is too heavy for the worker). A
    * bad tag never fails the load; its findings become non-fatal `warnings`.
    * Shared by load, reload and package-scope compile so their findings cannot
    * drift. Touches no package state.
    *
    * `onCompileError`: a load ("throw") fails on the first failed model; a
    * reload ("placeholder") keeps it as `Model.fromCompilationError` so one bad
    * file does not cost the others. `afterHydrate` runs per model before it is
    * added. `ctx.compile` skips the per-model failure log, since the compile
    * response reports those and an iterating agent would flood the log.
    */
   private static async hydrateWorkerModels(
      outcome: LoadPackageOutcome,
      ctx: {
         packageName: string;
         packagePath: string;
         malloyConfig: MalloyConfig;
         buildManifest?: BuildManifest["entries"];
         compile?: boolean;
         /** The what-if text, so a failed model's placeholder carries the edit, not the saved file. */
         replacement?: LoadPackageRequest["replacement"];
         /** The policy each hydrated model is constructed with (`forModel(path)`). */
         modelPolicy: PackageModelPolicy;
      },
      onCompileError: "throw" | "placeholder",
      afterHydrate?: (
         sm: LoadPackageOutcome["models"][number],
      ) => Promise<void>,
   ): Promise<{
      models: Map<string, Model>;
      renderTagWarnings: ApiPackageWarning[];
      /** Wall-clock ms in hydration and in render-tag validation, summed over models. */
      timings: { hydrateMs: number; renderValidationMs: number };
   }> {
      const { packageName, packagePath, malloyConfig, buildManifest } = ctx;
      const models = new Map<string, Model>();
      const renderTagWarnings: ApiPackageWarning[] = [];
      const timings = { hydrateMs: 0, renderValidationMs: 0 };
      // A model's compile error is read by every caller of the package (a
      // query's 424, get_context, the package's warnings): it names the
      // package's files package-relative and no other server path, whether
      // it is thrown or kept on a placeholder.
      const callerVisible = (err: Error): Error => {
         rewriteErrorMessage(err, (message) =>
            callerVisibleText(message, packagePath),
         );
         return err;
      };
      const placeholder = (
         sm: LoadPackageOutcome["models"][number],
         err: Error,
      ): Model =>
         Model.fromCompilationError(
            packageName,
            sm.modelPath,
            sm.modelType,
            callerVisible(err),
            {
               policy: ctx.modelPolicy.forModel(sm.modelPath),
               sourceText:
                  sm.modelPath === ctx.replacement?.modelPath
                     ? ctx.replacement.source
                     : undefined,
            },
         );
      // Hydration and validation run on the main thread, one model after
      // another; let other requests in between models.
      const yielder = createEventLoopYielder();
      for (const sm of outcome.models) {
         await yielder.maybeYield();
         if (sm.compilationError) {
            const err = callerVisible(
               Model.deserializeCompilationError(sm.compilationError),
            );
            if (onCompileError === "throw") {
               logger.error("Model compilation failed", {
                  packageName,
                  modelPath: sm.modelPath,
                  error: err.message,
               });
               // Package.create's catch records the metric and cleans up.
               throw err;
            }
            if (!ctx.compile) {
               logger.warn("Model compilation failed during reload", {
                  packageName,
                  modelPath: sm.modelPath,
                  error: err.message,
               });
            }
            models.set(sm.modelPath, placeholder(sm, err));
            continue;
         }
         let model: Model;
         const hydrateStart = performance.now();
         try {
            model = Model.fromSerialized(
               packageName,
               packagePath,
               malloyConfig,
               sm,
               {
                  policy: ctx.modelPolicy.forModel(sm.modelPath),
                  buildManifest,
                  skipAuthorizeWarningLog: ctx.compile,
               },
            );
         } catch (hydrateErr) {
            // A load and reload fail here. A compile keeps going so one model
            // costs only its own findings, reported as an error because the
            // reload it previews would fail.
            if (!ctx.compile) throw hydrateErr;
            logger.warn("Model hydration failed during compile", {
               packageName,
               modelPath: sm.modelPath,
               error: errMessage(hydrateErr),
            });
            renderTagWarnings.push({
               model: sm.modelPath,
               message:
                  `The load-time checks could not read this model ` +
                  `(${errMessage(hydrateErr)}), so its render-tag and dashboard findings ` +
                  `are unknown rather than clean.`,
               severity: "error",
               code: RENDER_TAG_CHECK_FAILED_CODE,
            });
            models.set(
               sm.modelPath,
               placeholder(
                  sm,
                  hydrateErr instanceof Error
                     ? hydrateErr
                     : new Error(String(hydrateErr)),
               ),
            );
            continue;
         } finally {
            timings.hydrateMs += performance.now() - hydrateStart;
         }
         // The worker walked its own copy of the IR to answer this, so the
         // load gate and the governor never walk a model that governs nothing.
         if (sm.governsAccess !== undefined) {
            noteGovernsAccess(model.getModelDef(), sm.governsAccess);
         }
         let warnings: Awaited<ReturnType<Model["validateRenderTags"]>>;
         const validationStart = performance.now();
         try {
            warnings = await model.validateRenderTags();
         } catch (renderErr) {
            // Defensive: validateRenderTags should not throw. On reload, keep a
            // placeholder rather than abort.
            if (onCompileError === "throw") throw renderErr;
            const err =
               renderErr instanceof Error
                  ? renderErr
                  : new Error(String(renderErr));
            logger.warn(
               `Render-tag validation failed during ${ctx.compile ? "compile" : "reload"}`,
               {
                  packageName,
                  modelPath: sm.modelPath,
                  error: err.message,
               },
            );
            if (ctx.compile) {
               renderTagWarnings.push({
                  model: sm.modelPath,
                  message:
                     `The render-tag check did not finish for this model, so ` +
                     `its render-tag findings are unknown rather than clean.`,
                  severity: "warn",
                  code: RENDER_TAG_CHECK_FAILED_CODE,
               });
            }
            models.set(sm.modelPath, placeholder(sm, err));
            continue;
         } finally {
            timings.renderValidationMs += performance.now() - validationStart;
         }
         for (const w of warnings) {
            renderTagWarnings.push({
               model: sm.modelPath,
               // Spelled out, not spread: a spread escapes excess-property
               // checks, so an api-doc.yaml rename would go unnoticed.
               subject: w.subject,
               message: w.message,
               severity: w.severity,
               code: RENDER_TAG_CODE,
            });
         }
         const afterHydrateStart = performance.now();
         await afterHydrate?.(sm);
         timings.hydrateMs += performance.now() - afterHydrateStart;
         models.set(sm.modelPath, model);
      }
      return { models, renderTagWarnings, timings };
   }

   /**
    * Every model's compile errors in the package at `packagePath`, compiled
    * as a load compiles it but without stopping at the first model that
    * fails, for check mode's report on a package that did not load. Serves
    * nothing and keeps nothing: the package's own DuckDB is closed before
    * this returns. Each model's `problems` are Malloy's (with `at.url` and a
    * zero-based `at.range`), or one `{severity, message}` when the compiler
    * gave none. Throws what the worker throws for a package it cannot read
    * at all, such as an unusable `publisher.json`.
    */
   public static async compileErrorsOf(
      environmentName: string,
      packageName: string,
      packagePath: string,
      getEnvironmentMalloyConfig: () => MalloyConfig,
      /**
       * The environment's destinations, so a reader of an extract compiles
       * against its binding, as the load does: without them every package
       * with an extract would fail to compile here, and a reader of a target
       * would compile against the managed connection's own table.
       */
      extracts?: ExtractEnvironment,
   ): Promise<{ modelPath: string; problems: unknown[] }[]> {
      const malloyConfig = Package.buildPackageMalloyConfig(
         packagePath,
         getEnvironmentMalloyConfig,
         extracts ? { packageName, environment: extracts } : undefined,
      );
      try {
         const outcome = await getPackageLoadPool().loadPackage({
            packagePath,
            packageName,
            environmentName,
            malloyConfig,
            defaultConnectionName: "duckdb",
            collectProblems: true,
         });
         return outcome.models.flatMap((model) => {
            const error = model.compilationError;
            if (!error) return [];
            const problems =
               error.malloyProblems && error.malloyProblems.length > 0
                  ? error.malloyProblems
                  : [{ severity: "error", message: error.message }];
            return [{ modelPath: model.modelPath, problems }];
         });
      } finally {
         await closeMalloyConfig(malloyConfig).catch((err: unknown) => {
            logger.debug(
               "A package-scope compile's connections did not close",
               {
                  packageName,
                  code: errorCodeOf(err),
               },
            );
         });
      }
   }

   /**
    * The render-tag, report and DuckDB SQL findings a reload of this outcome
    * would put on `warnings`, for the package-scope compile. Runs the reload's
    * own steps on a throwaway Package, so a what-if never touches the served one.
    *
    * Not covered: notebook findings (the compile reports those), and warnings
    * that need the build plan or a bound manifest, which only a real load has.
    */
   public static async lintWorkerOutcome(
      environmentName: string,
      packageName: string,
      packagePath: string,
      malloyConfig: MalloyConfig,
      outcome: LoadPackageOutcome,
      buildManifest?: BuildManifest["entries"],
      replacement?: LoadPackageRequest["replacement"],
   ): Promise<{
      renderTagWarnings: ApiPackageWarning[];
      reportWarnings: ApiPackageWarning[];
   }> {
      const modelPolicy = new PackageModelPolicy();
      const { models, renderTagWarnings } = await Package.hydrateWorkerModels(
         outcome,
         {
            packageName,
            packagePath,
            malloyConfig,
            buildManifest,
            compile: true,
            replacement,
            modelPolicy,
         },
         "placeholder",
      );
      const pkg = new Package(
         environmentName,
         packageName,
         packagePath,
         Package.packageConfigFromOutcome(
            environmentName,
            packageName,
            outcome,
         ),
         [],
         models,
         malloyConfig,
         modelPolicy,
      );
      try {
         await pkg.discoverReports("compile");
      } catch (err) {
         // A missing list would read as clean; say the findings are unknown.
         logger.warn("Report lint failed during compile", {
            packageName,
            error: errMessage(err),
         });
         return {
            renderTagWarnings: pkg.surfacedRenderTagWarnings(renderTagWarnings),
            reportWarnings: [
               ...pkg.duckDBOldSqlWarnings(),
               {
                  code: "report-lint-incomplete",
                  message:
                     "The report checks did not run, so their findings " +
                     "are unknown rather than clean. Reload the package to " +
                     'see them. The cause is in the server log under "Report ' +
                     'lint failed during compile".',
                  severity: "warn",
               },
            ],
         };
      }
      // The dry run reports what the reload warns about the entities too.
      try {
         await pkg.computeEntities(Package.entityPlansOf(outcome));
      } catch (err) {
         logger.warn("Entities lint failed during compile", {
            packageName,
            error: errMessage(err),
         });
      }
      return {
         renderTagWarnings: pkg.surfacedRenderTagWarnings(renderTagWarnings),
         reportWarnings: [
            ...pkg.reportWarnings,
            ...pkg.entitiesWarnings,
            ...pkg.duckDBOldSqlWarnings(),
         ],
      };
   }

   /**
    * Load the package via the worker pool, which does the CPU-bound manifest
    * read and compiles. Database probes are IO-bound and run on the main thread
    * in parallel. Pool failures become 503s; compile errors keep their 4xx.
    */
   private static async loadViaWorker(
      environmentName: string,
      packageName: string,
      packagePath: string,
      malloyConfig: MalloyConfig,
      startTime: number,
      manifestValidationTime: number,
      dryRun: boolean,
      versionId?: string,
      database?: Promise<FreshnessManifest | undefined>,
      refreshSchemas: boolean = false,
      inputs?: PackageLoadInputs,
   ): Promise<Package> {
      const pool = getPackageLoadPool();
      // A published version captures its contract unless it has one, or its
      // caller says not to (docs/inputs.md, §2).
      const capture =
         versionId !== undefined &&
         inputs?.contract === undefined &&
         inputs?.capture !== false;
      const dispatchTime = performance.now();
      // Wrapped on its own so the 503 mapping never touches readDatabases' errors.
      const workerOutcome = loadOutcomeOrThrow(
         pool.loadPackage({
            upstreamSchemas: readUpstreamSchemas,
            targetContainers: readTargetContainers,
            packagePath,
            packageName,
            environmentName,
            malloyConfig,
            defaultConnectionName: "duckdb",
            computeBuildPlan: true,
            refuseInvalidAnnotations: true,
            withEntities: true,
            readWorkflows: { bundledSkillNames: BUNDLED_SKILL_NAMES },
            ...(versionId !== undefined ? { publishedVersion: true } : {}),
            ...(versionId !== undefined
               ? {
                    version: {
                       versionId,
                       ...(inputs?.versionFiles
                          ? { files: inputs.versionFiles }
                          : {}),
                    },
                 }
               : {}),
            ...(refreshSchemas ? { refreshSchemas: true } : {}),
            // A published version's inferred contract, captured from what
            // this compile reads (docs/inputs.md, §2).
            ...(capture
               ? {
                    inputs: {
                       capture: true,
                       contractLargeColumns: settings.get(
                          "contractLargeColumns",
                       ),
                    },
                 }
               : inputs?.contract
                 ? // Compiled against its stored contract (docs/inputs.md, §8).
                   { inputs: { contract: inputs.contract } }
                 : {}),
            adoptExtracts: true,
         }),
      );
      // The probes stop with the load (their queries take its signal), and
      // when the worker's job fails: nothing waits on them then, and a large
      // file's count would hold the package's DuckDB until it finished.
      const probesStop = new AbortController();
      workerOutcome.catch((error: unknown) => probesStop.abort(error));
      const loadSignal = packageLoadSignal();
      const probeSignal = loadSignal
         ? AbortSignal.any([loadSignal, probesStop.signal])
         : probesStop.signal;
      const [outcome, databases, databaseEntries] = await Promise.all([
         workerOutcome,
         // The load does not wait for a probe that does not stop.
         waitUnlessAborted(
            undefined,
            Package.readDatabases(packagePath, malloyConfig, probeSignal),
            () => undefined,
         ),
         // The bind that follows reports a failed read; this load serves live.
         database?.catch(() => undefined),
      ]);
      // A first load's copy is its binder's only user: what it compiled
      // under serves from now, and a cancelled load discards both.
      adoptOutcomeExtracts(outcome);
      enterLoadPhase("checking the compiled package");
      assertOutcomeStagesAvailable(outcome);
      const failedRead = outcome.models.some((m) =>
         holdsFailedRead(m.compilationError?.malloyProblems),
      );
      if (!failedRead) {
         inputs?.onCompiled?.(outcome.compiledFromContract === true);
      }
      if (outcome.refused) {
         await Package.refuseLoad(
            packageName,
            malloyConfig,
            outcome,
            outcome.refused,
            dryRun,
         );
      }
      assertServingIdentityShipped(outcome);
      const workerDoneTime = performance.now();
      // The worker compiled without them: a build manifest changes the SQL
      // a query generates (through the hydration runtime), never the IR a
      // compile produces, and the build plan describes the canonical build.
      // So hydrating over them serves what a reload against them serves.
      let compiledFor:
         | {
              key: string;
              requested: string;
              quoted: FreshnessManifest;
              declined: Map<string, string>;
           }
         | undefined;
      if (databaseEntries && Object.keys(databaseEntries).length > 0) {
         enterLoadPhase("quoting the bound table names");
         const declined = new Map<string, string>();
         compiledFor = {
            key: Package.compileKeyOf(databaseEntries),
            requested: JSON.stringify(databaseEntries),
            declined,
            quoted: await Package.quoteTableNames(
               packageName,
               (connectionName) =>
                  malloyConfig.connections.lookupConnection(connectionName),
               databaseEntries,
               Package.planConnectionsOf(
                  outcome.buildPlan?.ok
                     ? outcome.buildPlan.packagePlan.plan
                     : null,
               ),
               withheldKeysOf(
                  outcome.buildPlan?.ok
                     ? outcome.buildPlan.packagePlan.addresses
                     : undefined,
               ),
               await digestSharedConnections(malloyConfig),
               declined,
            ),
         };
      }
      // As Malloy reads it: each entry also under its compiler key.
      // Never a key sources on two connections share: Malloy would
      // substitute it for both.
      const buildManifest = compiledFor
         ? underCompilerKeys(
              {
                 entries: withoutWithheldKeys(
                    toTableNameManifest(compiledFor.quoted),
                    withheldKeysOf(
                       outcome.buildPlan?.ok
                          ? outcome.buildPlan.packagePlan.addresses
                          : undefined,
                    ),
                 ),
              },
              outcome.buildPlan?.ok
                 ? outcome.buildPlan.packagePlan.compilerKeys
                 : undefined,
           ).entries
         : undefined;
      logger.info("Package load via worker pool completed", {
         packageName,
         manifestValidationMs: dispatchTime - manifestValidationTime,
         workerDurationMs: outcome.loadDurationMs,
         dispatchOverheadMs:
            workerDoneTime - dispatchTime - outcome.loadDurationMs,
         // Phase split of the worker duration (remainder = setup + extraction).
         compileDurationMs: outcome.timings.compileDurationMs,
         schemaFetchDurationMs: outcome.timings.schemaFetchDurationMs,
         schemaFetchCount: outcome.timings.schemaFetchCount,
         schemaCacheHits: outcome.timings.schemaCacheHits,
         translationsStored: outcome.timings.translationsStored,
         translationsReused: outcome.timings.translationsReused,
         modelCount: outcome.models.length,
         databaseCount: databases.length,
      });

      const packageConfig = Package.packageConfigFromOutcome(
         environmentName,
         packageName,
         outcome,
      );

      // Any model compile failure aborts the load (reload keeps
      // placeholders), but for an accepted version's load with no previous
      // model, which refuses the file instead (docs/inputs.md, §5).
      const refuseFailed = inputs?.refuseFailedModels === true;
      const modelPolicy = new PackageModelPolicy();
      let models: Map<string, Model>;
      let renderTagWarnings: ApiPackageWarning[];
      let hydrationTimings: { hydrateMs: number; renderValidationMs: number };
      const nameProblems: PersistNameProblem[] = [];
      try {
         enterLoadPhase("hydrating the compiled models");
         ({
            models,
            renderTagWarnings,
            timings: hydrationTimings,
         } = await Package.hydrateWorkerModels(
            outcome,
            {
               packageName,
               packagePath,
               malloyConfig,
               modelPolicy,
               buildManifest,
            },
            refuseFailed ? "placeholder" : "throw",
            async (sm) => {
               // An unquoted or unsafe `#@ persist name=`, read from the raw
               // source, the ground truth for quoting; the load gate fails
               // with every one, beside the package's other invalid
               // annotations. `.malloy` only, because `#@ persist` cannot
               // appear in a `.malloynb`; widen this if that changes, to keep
               // the identifier-injection check.
               if (sm.modelPath.endsWith(MODEL_FILE_SUFFIX)) {
                  const modelSource = await readPackageURL(
                     packagePath,
                     pathToFileURL(path.join(packagePath, sm.modelPath)),
                  );
                  nameProblems.push(
                     ...persistNameProblems(modelSource, sm.modelPath),
                  );
               }
            },
         ));
      } catch (err) {
         // Only in-band compile failures reach here; a pool failure has no
         // timings to record.
         if (!dryRun) {
            recordPackageLoadPhases(
               outcome.timings,
               packageLoadFailureStatus(err),
            );
         }
         throw err;
      }

      const detectedAt = new Date();
      const modelRefusals = refuseFailed
         ? Package.refuseFailedModels(
              outcome,
              models,
              packageConfig,
              packagePath,
              modelPolicy,
              { environment: environmentName, package: packageName, versionId },
              detectedAt,
           )
         : [];
      // `malloy_package_load_duration` measures up to here, before discovery.
      const executionTime = performance.now() - startTime;
      const pkg = new Package(
         environmentName,
         packageName,
         packagePath,
         packageConfig,
         databases,
         models,
         malloyConfig,
         modelPolicy,
      );
      pkg.dryRun = dryRun;
      // What its tables' addresses fold for its files, as its load's did.
      pkg.versionFiles = inputs?.versionFiles;
      pkg.compiledFrom = pkg.compiledFromOf(models, outcome.fileDigests);
      pkg.refreshesUpstreamSchemas = refreshSchemas;
      pkg.inputs = inputs?.contract
         ? { contract: inputs.contract }
         : outcome.inputs;
      pkg.inputReads = outcome.inputs?.reads ?? [];
      pkg.uncheckedExtracts = outcome.inputs?.uncheckedExtracts ?? [];
      pkg.capturedContract = outcome.inputs?.contract !== undefined;
      pkg.compile = failedRead
         ? { result: "unread", finishedAt: detectedAt }
         : modelRefusals.length > 0
           ? failedCompile(findingLines(modelRefusals))
           : { result: "succeeded", finishedAt: detectedAt };
      pkg.compiledFromContract = outcome.compiledFromContract === true;
      // The binding check's findings (docs/inputs.md, §4), and each model
      // file the load refused: reported on the load's answer and /status.
      pkg.findingPhase = inputs?.phase ?? "load";
      pkg.standingFindings = [...modelRefusals];
      pkg.checkFindings = (outcome.inputs?.findings ?? []).map((draft) =>
         pkg.finished(draft, detectedAt),
      );
      // A contract that could not be read (docs/inputs.md, decided
      // 2026-12-12): the version compiles live and nothing is checked.
      if (inputs?.uncheckedTypes?.length) {
         // The contract was refused for a declared type the check cannot
         // declare: say which, not only that it is unreadable.
         for (const unchecked of inputs.uncheckedTypes) {
            pkg.standingFindings.push(
               finishFinding(
                  inputTypeUnchecked(unchecked),
                  {
                     environment: environmentName,
                     package: packageName,
                     versionId,
                  },
                  detectedAt,
                  pkg.findingPhase,
               ),
            );
         }
      } else if (inputs?.contractAbsent !== undefined) {
         pkg.standingFindings.push(
            finishFinding(
               contractAbsent(inputs.contractAbsent),
               {
                  environment: environmentName,
                  package: packageName,
                  versionId,
               },
               detectedAt,
               pkg.findingPhase,
            ),
         );
      } else if (inputs?.skippedInputs?.length) {
         // Part of the contract could not be read: those inputs compile
         // live, and the rest are held to it (docs/inputs.md, §2).
         pkg.skippedInputsFinding = finishFinding(
            contractUnreadable(
               skippedInputsText(inputs.skippedInputs),
               inputs.skippedInputs.length,
            ),
            {
               environment: environmentName,
               package: packageName,
               versionId,
            },
            detectedAt,
            pkg.findingPhase,
         );
         pkg.standingFindings.push(pkg.skippedInputsFinding);
      } else if (inputs?.unreadable !== undefined) {
         pkg.standingFindings.push(
            finishFinding(
               contractUnreadable(inputs.unreadable),
               {
                  environment: environmentName,
                  package: packageName,
                  versionId,
               },
               detectedAt,
               pkg.findingPhase,
            ),
         );
      }
      if (checksOnLoad(inputs)) {
         enterLoadPhase("checking the version's inputs");
         const check = await pkg.readInputCheck({ extracts: false });
         pkg.installCheckState(inputs?.lastCheck, inputs?.previousVerdicts);
         pkg.applyInputCheck(check, new Date(), pkg.findingPhase, "load");
      } else {
         pkg.installCheckState(inputs?.lastCheck, inputs?.previousVerdicts);
      }
      if (outcome.inputs?.captureError !== undefined) {
         logger.warn("A published version's input contract was not captured", {
            packageName,
            versionId,
            // A driver's text can carry credentials: redacted, as an
            // operator's log line reads it.
            detail: redactSecrets(outcome.inputs.captureError, "operator"),
         });
      }
      pkg.persistNameProblems = nameProblems;
      let reportTimings: Awaited<ReturnType<Package["discoverReports"]>>;
      let buildPlanMs: Awaited<
         ReturnType<PackageMaterialization["plan"]["load"]>
      >;
      let entitiesMs: number;
      let indexUpstreamsMs: number;
      try {
         enterLoadPhase("discovering reports");
         reportTimings = await pkg.discoverReports("load");
         // After discovery: which findings a tile explains depends on the reports.
         pkg.renderTagWarnings =
            pkg.surfacedRenderTagWarnings(renderTagWarnings);
         pkg.adoptOutcomeMetadata(outcome);
         // Before the gates judge it: a version names its tables per version.
         if (versionId !== undefined) {
            pkg.updateStoredMetadata({ versionId });
         }
         // No manifest is bound yet, so this serves live until a bind.
         pkg.mz.wireServingResolvers();

         enterLoadPhase("applying the build plan");
         buildPlanMs = await pkg.mz.plan.load(outcome.buildPlan);
         await pkg.completeInputContract(inputs?.completes === true);
         // Before any bind, so a database rollup bound later is routed.
         pkg.mz.binding.pushServedCopyContextToModels();
         // The generation each extract's readers read, and its dataAsOf,
         // from the entries a host binds, read per statement
         // (extracts/extract_binding.ts).
         extractBinderOf(malloyConfig)?.setManifestEntries(() =>
            pkg.mz.boundTables().boundExtractEntries(),
         );
         // An extract whose stored upstream the build plan refused is
         // refused alone: its readers answer 409 naming that upstream.
         extractBinderOf(malloyConfig)?.setUpstreamRefusals((target) =>
            pkg.storedUpstreamRefusal(target),
         );
         // What the build plan and `/status` say of each extract.
         enterLoadPhase("reading the package's extracts");
         await pkg.refreshExtracts();
         void pkg.mz.binding.recordStringCapabilitiesAtLoad();

         enterLoadPhase("checking the load gates");
         await applyLoadGates(pkg);
         pkg.gatedDigests = Package.readDigestsOf(outcome);
         enterLoadPhase("computing entities");
         const entitiesStarted = performance.now();
         await pkg.computeEntities(Package.entityPlansOf(outcome));
         entitiesMs = performance.now() - entitiesStarted;
         enterLoadPhase("recording index upstreams");
         indexUpstreamsMs = await pkg.recordIndexUpstreams(outcome.indexReach);
         throwIfLoadAborted();
         pkg.logEmptyDiscoveryWarnings();
         // Compiled against them, bound to none yet (see `database`).
         if (compiledFor) {
            pkg.reloadedFor = pkg.reloadKey(compiledFor.key, undefined, {
               from: compiledFor.requested,
               quoted: compiledFor.quoted,
            });
            pkg.quoteDeclines.set(compiledFor.quoted, compiledFor.declined);
         }
      } catch (err) {
         if (!dryRun) {
            recordPackageLoadPhases(
               outcome.timings,
               packageLoadFailureStatus(err),
            );
         }
         throw err;
      }

      // Recorded only now: a gate, the extraction or a companion compile can
      // still refuse the load above, and Package.create records that failure.
      if (dryRun) {
         logger.info(`Dry-run load of package ${packageName} succeeded`, {
            packageName,
            dryRun: true,
            duration: formatDuration(executionTime),
         });
         return pkg;
      }
      this.packageLoadHistogram().record(executionTime, {
         "malloy.package": packageName,
         status: "success",
      });
      recordPackageLoadPhases(outcome.timings, "success");
      logger.info(`Successfully loaded package ${packageName}`, {
         packageName,
         duration: formatDuration(executionTime),
      });
      recordPackageLoadPhaseDurations({
         worker: workerDoneTime - dispatchTime,
         hydrate: hydrationTimings.hydrateMs,
         render_validation: hydrationTimings.renderValidationMs,
         discovery: reportTimings.discoveryMs,
         lint: reportTimings.lintMs,
         build_plan: buildPlanMs,
         entities: entitiesMs,
         index_upstreams: indexUpstreamsMs,
         total: performance.now() - startTime,
      });
      return pkg;
   }

   /**
    * Fails a load the worker refused (`LoadPackageOutcome.refused`) as the
    * load gates fail it (package_load_gates.ts): its author SQL first, then
    * its invalid annotations. Nothing is hydrated.
    */
   private static async refuseLoad(
      packageName: string,
      malloyConfig: MalloyConfig,
      outcome: LoadPackageOutcome,
      refused: NonNullable<LoadPackageOutcome["refused"]>,
      dryRun: boolean,
   ): Promise<void> {
      reportRefusedLoadPlan(outcome.buildPlan, packageName);
      try {
         refuseAuthorSql(
            packageName,
            await Package.authorSqlRefusalText(
               (connectionName) =>
                  malloyConfig.connections.lookupConnection(connectionName),
               refused.authorSql,
            ),
            [],
         );
         refuseInvalidAnnotations(packageName, refused.gateText);
      } catch (err) {
         if (!dryRun) {
            recordPackageLoadPhases(
               outcome.timings,
               packageLoadFailureStatus(err),
            );
         }
         throw err;
      }
   }

   /**
    * The version's input contract: the one this load captured, or the stored
    * one it was handed; undefined when it has none.
    */
   public getInputContract(): VersionContract | undefined {
      return this.inputs?.contract;
   }

   /**
    * What a publish and its dry run answer about the version's inputs
    * (docs/inputs.md, §2 and §3): `inferredContracts` and `inputs`. Empty
    * when the load captured no contract.
    */
   public inputsAnswer(): {
      inferredContracts?: InferredContractWire[];
      /** Each with the binding check's findings, when this load checked it. */
      inputs?: (InputRowWire & { findings?: LoadFinding[] })[];
      contract?: ContractForms;
   } {
      const contract = this.getInputContract();
      if (!contract) return {};
      const checked = this.inputsChecked;
      return {
         inferredContracts: inferredContractsOf(contract),
         inputs: inputRowsOf(contract).map((row) => {
            const verdict = this.inputVerdicts?.get(
               inputKey(row.connectionName, row.handle),
            );
            const bound: InputRowWire = verdict
               ? {
                    ...row,
                    // Only the runtime binds a handle in this release.
                    reason:
                       verdict.reason === "refused" ||
                       verdict.reason === "healed"
                          ? verdict.reason
                          : "runtime-default",
                    verdict: verdict.verdict,
                 }
               : row;
            if (!checked && !verdict) return bound;
            const own = this.inputFindings.filter(
               (f) =>
                  f.detail?.virtualName === row.handle &&
                  f.detail?.connection === row.connectionName,
            );
            // A refusal a host's binding record set carries its own findings.
            const recorded = (verdict?.findings ?? []).filter(
               (f) => !own.some((o) => o.id === f.id),
            );
            return { ...bound, findings: [...own, ...recorded] };
         }),
         // The load that captured it returns it in both forms, for a host
         // to keep (docs/inputs.md, §2).
         ...(this.capturedContract
            ? { contract: contractForms(contract) }
            : {}),
      };
   }

   /** The binding check's findings at this load (docs/inputs.md, §4); reported only. */
   public getInputFindings(): readonly LoadFinding[] {
      const bound = [
         ...this.storedWidenedFindings(),
         ...this.entryMissingFindings(),
      ];
      return bound.length > 0
         ? [...this.inputFindings, ...bound]
         : this.inputFindings;
   }

   /**
    * When each finding {@link entryMissingFindings} reports was first found
    * on this copy, by its kind and address: its `detectedAt` holds across
    * reads, and the entry goes once the table is bound.
    */
   private entryMissingSince = new Map<string, Date>();

   /**
    * `load-table-entry-missing` for each stored table the build plan holds
    * that a host's bound manifest binds no table for (its serve verdict is
    * `awaiting_build`), or `load-table-entry-declined` when the manifest
    * holds an entry for it the bind declined: its source answers by its
    * `freshness.fallback`, and this is the one place `/status` says so. None
    * while no host's manifest is bound: a standalone server's run store
    * binds what it has built. `detectedAt` holds for this copy; `/status`
    * holds it across copies (`Environment.inputFindingsForStatus`).
    */
   private entryMissingFindings(): LoadFinding[] {
      const state = this.mz.binding.bindingState();
      if (
         state.manifestBindingStatus !== "bound" ||
         state.boundManifestUri === null
      ) {
         this.entryMissingSince.clear();
         return [];
      }
      const sources = this.mz.plan.buildPlan?.sources ?? {};
      // Declined by the bind's admission, or left out by the quoting a bind
      // taken as given was made from.
      const given = this.mz.binding.givenDatabase();
      const declined = new Map([
         // Left out by the manifest's split, before any bind saw them.
         ...this.mz.binding.manifestHeldEntries(),
         ...((given && this.quoteDeclines.get(given)) ?? []),
         ...this.mz.binding.declinedDatabaseEntries(),
      ]);
      const since = new Map<string, Date>();
      const findings: LoadFinding[] = [];
      for (const verdict of this.mz.verdicts.verdicts()) {
         if (
            verdict.tier !== "database" ||
            verdict.verdict !== "awaiting_build"
         )
            continue;
         const planned = sources[verdict.sourceID];
         if (!planned?.sourceEntityId) continue;
         const declineReason = declined.get(planned.sourceEntityId);
         // Missing and declined are two findings, each found at its own time.
         const key = `${declineReason === undefined ? "missing" : "declined"}\u0000${planned.sourceEntityId}`;
         const at = this.entryMissingSince.get(key) ?? new Date();
         since.set(key, at);
         findings.push(
            finishFinding(
               tableEntryMissing({
                  sourceName: verdict.sourceName,
                  sourceEntityId: planned.sourceEntityId,
                  connectionName: planned.connectionName,
                  ...(planned.authorTableName
                     ? { tableName: planned.authorTableName }
                     : {}),
                  ...(declineReason !== undefined ? { declineReason } : {}),
               }),
               {
                  environment: this.environmentName,
                  package: this.packageName,
                  versionId: this.getVersionId(),
               },
               at,
            ),
         );
      }
      this.entryMissingSince = since;
      return findings;
   }

   /**
    * `load-type-field-widened` for each stored table the last bind kept
    * whose columns read now as a lossless widening of what its build
    * recorded (docs/materialization.md): it serves as built, and reports the
    * widening as an input's check does.
    */
   private storedWidenedFindings(): LoadFinding[] {
      const tables = this.mz?.binding.widenedTables() ?? [];
      return tables.map((t) =>
         finishFinding(
            storedTableWidened(t.tableName, t.columns, t.sourceName),
            {
               environment: this.environmentName,
               package: this.packageName,
               versionId: this.getVersionId(),
            },
            new Date(t.detectedAt ?? 0),
            this.findingPhase,
         ),
      );
   }

   /** `draft` as this copy reports it. */
   private finished(draft: FindingDraft, at: Date): LoadFinding {
      return finishFinding(
         draft,
         {
            environment: this.environmentName,
            package: this.packageName,
            versionId: this.getVersionId(),
         },
         at,
         this.findingPhase,
      );
   }

   /**
    * Start from what the version's last check found (docs/inputs.md, §4), so
    * drift it found is refused from the first answer. With none, from
    * `previous`, the verdicts an earlier copy held. An input whose file this
    * server's DuckDB may read otherwise than the contract's did is refused
    * until a check has read it.
    */
   private installCheckState(
      last: InputCheckState | undefined,
      previous: ReadonlyMap<string, InputVerdict> | undefined,
   ): void {
      const contract = this.inputs?.contract;
      const at = new Date(last?.checkedAt ?? Date.now());
      if (contract) {
         previous = withHeld(
            previous,
            heldForFirstCheck(
               contract,
               this.inputReads,
               {
                  environment: this.environmentName,
                  package: this.packageName,
                  versionId: this.getVersionId(),
               },
               new Date(),
            ),
         );
      }
      if (contract && last && last.contract === contractIdentity(contract)) {
         this.checkFindings = last.findings;
         this.checkedInputs = last.checked && new Set(last.checked);
         this.inputsRead = new Set(last.read);
         this.inputsChecked = last.checked !== undefined;
         this.inputsCheckedAt = last.checkedAt;
         this.installInputFindings(
            previous,
            at,
            last.verdicts && verdictMap(last.verdicts),
         );
         return;
      }
      // Nothing checked against this contract: each input keeps the verdict
      // it had, when it had one.
      if (contract && previous) {
         this.inputsChecked = true;
         this.checkedInputs = new Set();
      }
      this.installInputFindings(previous, at);
   }

   /**
    * What the version's inputs, and its extracts' origins unless
    * `extracts` is false, hold now (docs/inputs.md, §4). Compiles no model
    * and changes nothing: {@link applyInputCheck} installs it. Never throws
    * for what it could not read.
    */
   public async readInputCheck(
      options: { extracts?: boolean } = {},
   ): Promise<InputCheck> {
      const reads = this.inputReads;
      const contract = this.inputs?.contract;
      const binder = extractBinderOf(this.malloyConfig);
      const started = performance.now();
      const [inputs, extracts] = await withPackageSandboxUse(
         { upkeep: true },
         () =>
            Promise.all([
               contract
                  ? runBindingCheck({
                       packageName: this.packageName,
                       contract,
                       reads,
                       connections: this.malloyConfig.connections,
                       nativeTypes: (tables) =>
                          this.readUpstreamSchemasNow(tables),
                       ...(binder
                          ? {
                               extractTarget: async (name, path) => {
                                  const schema =
                                     await binder.boundGenerationSchema(
                                        name,
                                        path,
                                     );
                                  return schema && { schema };
                               },
                            }
                          : {}),
                       contractLargeColumns: settings.get(
                          "contractLargeColumns",
                       ),
                       readBefore: this.inputsRead,
                       deadline:
                          started + settings.get("packageLoad.jobTimeoutMs"),
                    })
                  : undefined,
               options.extracts === false
                  ? undefined
                  : // Apart from the tables, whose results stand without it.
                    binder?.describeOrigins().catch((error: unknown) => {
                       logger.warn("A version's extracts were not described", {
                          packageName: this.packageName,
                          versionId: this.getVersionId(),
                          code: errorCodeOf(error),
                       });
                       return "unread" as const;
                    }),
            ]),
      );
      return { reads, inputs, extracts, started };
   }

   /**
    * Install what `check` found, in one step: its findings replace the last
    * check's and its verdicts follow them, and an input it did not finish
    * keeps the verdict it had. False, and nothing is installed, when the
    * models it read for are no longer the ones served.
    */
   public applyInputCheck(
      check: InputCheck,
      at: Date,
      phase: "load" | "query",
      trigger: "load" | "recheck",
   ): boolean {
      if (check.reads !== this.inputReads) return false;
      this.findingPhase = phase;
      this.inputsCheckedNow = true;
      this.endInputCheckWait();
      // Each extract keeps what an earlier check found of it.
      this.inputCheckFailed = check.extracts === "unread";
      if (check.extracts && check.extracts !== "unread") {
         extractBinderOf(this.malloyConfig)?.holdOriginFindings(check.extracts);
      }
      this.inputsCheckedAt = at.toISOString();
      if (check.inputs) {
         this.checkFindings = check.inputs.findings.map((draft) =>
            this.finished(draft, at),
         );
         this.checkedInputs = checkedInputsOf(check.inputs.checked);
         this.inputsRead = new Set([
            ...this.inputsRead,
            ...check.inputs.checked
               .filter((c) => c.read)
               .map((c) => inputKey(c.connectionName, c.handle)),
         ]);
         this.inputsChecked = true;
         this.installInputFindings(undefined, at);
         recordInputCheckDuration(
            trigger,
            (performance.now() - check.started) / 1000,
         );
         recordInputCheckIncomplete(incompleteInputCount(this.checkFindings));
      }
      // An `info` finding (a column the table gained) is no mismatch.
      const mismatches = this.checkFindings.filter(
         (f) => f.severity !== "info",
      );
      if (mismatches.length > 0) {
         logger.warn("A published version's inputs do not match its contract", {
            packageName: this.packageName,
            versionId: this.getVersionId(),
            mode: inputCheckMode(),
            codes: [...new Set(mismatches.map((f) => f.code))],
         });
      }
      // Its first line, redacted: `/status` and the 409 never carry it.
      for (const f of mismatches) {
         if (f.code !== "load-sql-refused") continue;
         logger.warn("DuckDB refuses the SQL of a published version's source", {
            packageName: this.packageName,
            versionId: this.getVersionId(),
            sourceName: f.location?.sourceName,
            why: f.why.split("\n")[0],
         });
      }
      return true;
   }

   /**
    * What this copy's last check found, for the store to keep and the next
    * load to start from; undefined before the first check. Never a refusal
    * only a host's binding record set.
    */
   public inputCheckState(): InputCheckState | undefined {
      if (this.inputsCheckedAt === undefined) return undefined;
      const contract = this.inputs?.contract;
      return {
         checkedAt: this.inputsCheckedAt,
         findings: this.checkFindings,
         extracts:
            extractBinderOf(this.malloyConfig)?.originFindingsByAddress() ?? {},
         ...(contract && this.inputsChecked
            ? {
                 contract: contractIdentity(contract),
                 checked: [
                    ...(this.checkedInputs ??
                       contract.inputs.map((i) =>
                          inputKey(i.connectionName, i.handle),
                       )),
                 ],
                 ...(this.inputsRead.size
                    ? { read: [...this.inputsRead] }
                    : {}),
              }
            : {}),
         ...(this.inputVerdicts
            ? { verdicts: [...this.inputVerdicts.values()].map(ownVerdictOf) }
            : {}),
      };
   }

   /**
    * Wait for the check this copy's load started, when an input is refused
    * only until it ends: true once it has. False when none is, when it has
    * ended already, or when `signal`, `limitMs` or
    * {@link FIRST_CHECK_WAIT_MS} comes first. Every caller shares one check.
    */
   public async firstInputCheck(
      signal: AbortSignal | undefined,
      limitMs = Infinity,
   ): Promise<boolean> {
      if (
         this.inputsCheckedNow ||
         this.inputCheckFailed ||
         signal?.aborted ||
         limitMs <= 0 ||
         !this.holdsAnInput()
      ) {
         return false;
      }
      this.inputCheckEnded ??= Promise.withResolvers<true>();
      const stopped = Promise.withResolvers<false>();
      const stop = () => stopped.resolve(false);
      const timer = setTimeout(stop, Math.min(FIRST_CHECK_WAIT_MS, limitMs));
      signal?.addEventListener("abort", stop, { once: true });
      try {
         return await Promise.race([
            this.inputCheckEnded.promise,
            stopped.promise,
         ]);
      } finally {
         clearTimeout(timer);
         signal?.removeEventListener("abort", stop);
      }
   }

   /** Whether an input is refused only until a check reads it; a host's refusal over it hides none. */
   private holdsAnInput(): boolean {
      return [...(this.inputVerdicts?.values() ?? [])].some((verdict) => {
         const own = ownRefusalOf(verdict);
         return own !== undefined && awaitsCheck(own);
      });
   }

   /** Let go whoever waits in {@link firstInputCheck}. */
   private endInputCheckWait(): void {
      this.inputCheckEnded?.resolve(true);
      this.inputCheckEnded = undefined;
   }

   /** Whether a check has read what this copy's models, and its extracts, are bound to, so none need start. */
   public inputsAreChecked(): boolean {
      return (
         this.inputsCheckedNow &&
         extractBinderOf(this.malloyConfig)?.originsUnchecked() !== true
      );
   }

   /** The connections a check of this copy reads. */
   public checkedConnections(): ReadonlySet<string> {
      return new Set([
         ...this.inputReads.map((r) => r.connectionName),
         ...(extractBinderOf(this.malloyConfig)?.originConnections() ?? []),
      ]);
   }

   /**
    * Whether checking this copy again needs it loaded again first: it
    * compiled some of its inputs live, or with a model file refused or an
    * extract's origin unread, which no check of its inputs settles.
    */
   public checkNeedsLoad(): boolean {
      return (
         !this.inputs?.contract ||
         this.leftContractInputsOut() ||
         this.upstreamTypesUnread.length > 0 ||
         this.refusedModelPaths().size > 0 ||
         extractBinderOf(this.malloyConfig)?.shapesUndecided() === true
      );
   }

   /** A check of this copy failed: it is unfinished until one installs. */
   public noteInputCheckFailed(): void {
      this.inputCheckFailed = true;
      this.endInputCheckWait();
   }

   /** Whether the last check could not read all it checks: it is run again until it does. */
   public inputCheckUnfinished(): boolean {
      return (
         this.inputCheckFailed ||
         this.checkFindings.some((f) => f.code === "load-check-incomplete") ||
         extractBinderOf(this.malloyConfig)?.originsUnread() === true
      );
   }

   /**
    * Report the load's findings and the last check's, and set each input's
    * verdict from them (docs/inputs.md, §3): under enforce, an input whose
    * check fails is refused, and its sources with it. Under observe nothing
    * is refused. `previous` is the verdicts an earlier copy held, which an
    * input not finished keeps; `held`, verdicts already reached, taken as
    * they are.
    */
   private installInputFindings(
      previous: ReadonlyMap<string, InputVerdict> | undefined,
      at: Date,
      held?: ReadonlyMap<string, InputVerdict>,
   ): void {
      this.inputFindings = [...this.standingFindings, ...this.checkFindings];
      const contract = this.inputs?.contract;
      if (!contract || !this.inputsChecked || inputCheckMode() !== "enforce") {
         this.inputVerdicts = undefined;
         this.noteNothingServable(at);
         return;
      }
      this.inputVerdicts = held
         ? new Map(held)
         : verdictsOf(
              contract,
              this.checkFindings,
              previous ?? this.inputVerdicts,
              at,
              this.checkedInputs,
           );
      // A refusal a check that did not finish carried over keeps the
      // finding that explains it, which `degraded` names by id.
      const reported = new Set(this.inputFindings.map((f) => f.id));
      for (const verdict of this.inputVerdicts.values()) {
         if (verdict.verdict !== "refused") continue;
         for (const finding of verdict.findings) {
            if (reported.has(finding.id)) continue;
            reported.add(finding.id);
            this.inputFindings.push(finding);
         }
      }
      const refused = [...this.inputVerdicts.values()].filter(
         (v) => v.verdict === "refused",
      );
      this.noteNothingServable(at);
      if (refused.length > 0) {
         logger.warn(
            "A published version refuses the sources of inputs that fail their check",
            {
               packageName: this.packageName,
               versionId: this.getVersionId(),
               refusedInputs: refused.length,
               codes: [
                  ...new Set(
                     refused.flatMap((v) => v.findings.map((f) => f.code)),
                  ),
               ],
            },
         );
      }
   }

   /**
    * Report `load-binding-record-passed-over` for a placement's or bind's
    * binding record this copy could not apply, having no input contract
    * (docs/inputs.md, §3): one finding, the latest record's, in place of any
    * earlier one.
    */
   public notePassedOverRecord(generation: number, at: Date): void {
      this.inputFindings = [
         ...this.inputFindings.filter(
            (f) => f.code !== "load-binding-record-passed-over",
         ),
         finishFinding(
            bindingRecordPassedOver(generation),
            {
               environment: this.environmentName,
               package: this.packageName,
               versionId: this.getVersionId(),
            },
            at,
            this.findingPhase,
         ),
      ];
   }

   /**
    * Apply the verdicts a host's binding record sets (docs/inputs.md, §3,
    * I13): a flag per handle, with no reload and no recompile; handles it
    * does not name keep theirs. Under observe nothing is refused, so nothing
    * is applied. Returns whether anything was applied.
    */
   public applyRecordedVerdicts(
      recorded: ReadonlyMap<string, InputVerdict>,
      at: Date,
   ): boolean {
      const contract = this.inputs?.contract;
      if (!contract || inputCheckMode() !== "enforce") return false;
      // A new map: the copy this one replaced, and a re-check under way,
      // hold the old one.
      const next = new Map(
         this.inputVerdicts ?? verdictsOf(contract, [], undefined, at),
      );
      for (const [key, verdict] of recorded) {
         // A host's record of a handle no check here has read yet says how
         // another DuckDB read it: the handle waits for its check.
         // One it set over a refusal it now lifts leaves that hold.
         const now = next.get(key);
         const own = now && ownRefusalOf(now);
         if (verdict.verdict === "bound" && own && awaitsCheck(own)) {
            next.set(key, own);
            continue;
         }
         next.set(key, coverVerdict(verdict, next.get(key)));
      }
      this.inputVerdicts = next;
      this.noteNothingServable(at, "load");
      return true;
   }

   /**
    * `load-nothing-servable` (Appendix A), in place of any earlier one, when
    * something is refused (an input, or a model file an accepted version's
    * load refused) and every part is: the version stays loaded, serving
    * nothing. `phase` defaults to this copy's finding phase.
    */
   private noteNothingServable(
      at: Date,
      phase: "load" | "query" = this.findingPhase,
   ): void {
      this.inputFindings = this.inputFindings.filter(
         (f) => f.code !== "load-nothing-servable",
      );
      if (
         (this.refusedInputCount() > 0 || this.refusedModelPaths().size > 0) &&
         this.servesNothing()
      ) {
         this.inputFindings.push(
            finishFinding(
               nothingServable(),
               {
                  environment: this.environmentName,
                  package: this.packageName,
                  versionId: this.getVersionId(),
               },
               at,
               phase,
            ),
         );
      }
   }

   /** The model files an accepted version's load refused (`MODEL_REFUSED`). */
   public refusedModelPaths(): ReadonlySet<string> {
      const refused = new Set<string>();
      for (const [modelPath, model] of this.models) {
         if (model.getCompilationError() instanceof ModelRefusedError) {
            refused.add(modelPath);
         }
      }
      return refused;
   }

   /**
    * Whether every source and named query of this copy's models is refused:
    * by its input, or with its model file. A copy whose every model file
    * that compiled declares none serves nothing once a file is refused.
    */
   private servesNothing(): boolean {
      let total = 0;
      for (const model of this.models.values()) {
         const contents = model.getModelDef()?.contents as
            | Record<string, { type?: unknown }>
            | undefined;
         for (const entry of Object.values(contents ?? {})) {
            // A `given:` declaration serves no query.
            if (
               entry &&
               typeof entry === "object" &&
               entry.type !== "function" &&
               entry.type !== "given"
            ) {
               total++;
            }
         }
      }
      if (total === 0) return this.refusedModelPaths().size > 0;
      return this.refusedSources().length >= total;
   }

   /** Each input's verdict (docs/inputs.md, §3), by handle key; undefined when nothing is refused here. */
   public getInputVerdicts(): ReadonlyMap<string, InputVerdict> | undefined {
      return this.inputVerdicts;
   }

   /** The handles of this copy bound to the refusal provider. */
   public refusedInputCount(): number {
      let n = 0;
      for (const v of this.inputVerdicts?.values() ?? []) {
         if (v.verdict === "refused") n++;
      }
      return n;
   }

   /**
    * Each source of this copy's models refused because an input it reads is
    * refused, as `/status` reports a degraded version: by model and source,
    * with the code that refused it.
    */
   public refusedSources(): {
      modelPath: string;
      sourceName: string;
      code: string;
      findingId: string;
   }[] {
      if (!this.inputVerdicts) return [];
      const verdicts = refusedToModels(this.inputVerdicts, this.inputReads);
      const out: {
         modelPath: string;
         sourceName: string;
         code: string;
         findingId: string;
      }[] = [];
      for (const [modelPath, model] of this.models) {
         const contents = model.getModelDef()?.contents as
            | Record<string, unknown>
            | undefined;
         if (!contents) continue;
         for (const [sourceName, verdict] of refusedSourcesOf(
            contents,
            verdicts,
         )) {
            // A source that reads the refused input itself reports that
            // input's finding; one refused only through a source it depends
            // on reports load-dependency-refused (Appendix A).
            const own = verdict.findings.find(
               (f) => f.location?.sourceName === sourceName,
            );
            const finding = own ?? verdict.findings[0];
            if (!finding) continue;
            out.push({
               modelPath,
               sourceName,
               code: own ? finding.code : "load-dependency-refused",
               findingId: finding.id,
            });
         }
      }
      return out;
   }

   /**
    * This copy as `/status` `degraded` reports it (docs/inputs.md, §6), or
    * undefined when nothing is refused: each refused source a caller may
    * query, by name, with its code and finding id; a refused source off the
    * published surface only counted, so `/status` names nothing a curated
    * package hides.
    */
   public degradedForStatus():
      | {
           refused: { source: string; code: string; findingId: string }[];
           hiddenRefused: number;
           refusedInputs: number;
        }
      | undefined {
      const refusedInputs = this.refusedInputCount();
      if (refusedInputs === 0) return undefined;
      const surface = this.publishedSurface();
      const visible = surface
         ? new Map(
              surface.map((s) => [
                 s.modelPath,
                 new Set([...s.names, ...s.queries]),
              ]),
           )
         : undefined;
      const refused: { source: string; code: string; findingId: string }[] = [];
      let hiddenRefused = 0;
      for (const r of this.refusedSources()) {
         if (visible && !visible.get(r.modelPath)?.has(r.sourceName)) {
            hiddenRefused++;
            continue;
         }
         refused.push({
            source: r.sourceName,
            code: r.code,
            findingId: r.findingId,
         });
      }
      return { refused, hiddenRefused, refusedInputs };
   }

   /**
    * Whether a query the warehouse rejects checks this version's inputs
    * again: a published version with a readable contract, under enforce.
    * A copy that just captured its contract holds no verdicts yet and is
    * eligible; observe mode, a package with no versions and an unreadable
    * contract are not.
    */
   private rechecksOnWarehouseRejection(): boolean {
      return (
         this.getVersionId() !== undefined &&
         this.inputs?.contract !== undefined &&
         inputCheckMode() === "enforce"
      );
   }

   /** What a manifest bind that installed new models calls, to have their inputs checked. */
   public setInputReadsListener(listener: () => void): void {
      this.inputReadsReplaced = listener;
   }

   /** What a query the warehouse rejects calls, to check this version's inputs again. */
   public setInputRecheck(recheck: () => void): void {
      this.inputRecheck = recheck;
      this.applyInputRefusalsToModels();
   }

   /** The `contractLocation` this copy compiled against, if it read one. */
   public getLoadedContractLocation(): string | undefined {
      return this.loadedContractLocation;
   }

   public setLoadedContractLocation(location: string | undefined): void {
      this.loadedContractLocation = location;
   }

   /**
    * Note where this version's files came from: its `location`, and the ref
    * a GitHub clone of it was made at, as the version's row records it
    * (Version.gitRef). A `/tree/<ref>` location whose clone came from another
    * ref, the default branch it fell back to, warns `location-ref-not-found`
    * (#2225). Read from the row, so every load of the version warns, not
    * only the one that cloned it.
    */
   public setFetchedRef(location: string | null, gitRef: string | null): void {
      const named = location === null ? undefined : gitHubTreeRef(location);
      this.locationRefWarning =
         named !== undefined && gitRef !== null && gitRef !== named
            ? {
                 code: LOCATION_REF_NOT_FOUND,
                 message: `"${named}" in this package's location is not a branch or a tag of its repository, so it is served from the repository's default branch (${gitRef}). Name a branch or a tag in the location's /tree/ segment, or remove the segment to serve the default branch.`,
                 severity: "warn",
              }
            : undefined;
   }

   /**
    * Whether this copy was handed a contract with inputs it could not
    * decode, which compile live: such a copy never stands for a contract
    * read whole (docs/inputs.md, §2).
    */
   public leftContractInputsOut(): boolean {
      return this.skippedInputsFinding !== undefined;
   }

   private compile:
      | LastCompile
      | (ReadOutcome & { result: "unread" })
      | undefined;
   private compiledFromContract = false;

   /**
    * How the last compile of this copy ended: `failed` when it refused a
    * model file that does not compile, though the rest serves, and `unread`
    * when one could not read its database.
    */
   public getLastCompile() {
      return this.compile;
   }

   /**
    * Whether this copy's compile says something of its version: every schema
    * it read came from the version's contract, or became it.
    */
   public compiledAgainstContract(): boolean {
      return this.compiledFromContract || this.capturedContract;
   }

   /** Whether this load captured its contract (a strict load), rather than being handed one. */
   public capturedInputContract(): boolean {
      return this.capturedContract;
   }

   /**
    * Whether this load read what the whole contract it was handed lacked (one
    * captured before 0.30.0), which its store then keeps. Never one this
    * release left inputs out of: writing it back would lose them.
    */
   public completedInputContract(): boolean {
      return this.completedContract && !this.leftContractInputsOut();
   }

   /**
    * Add the upstream types the plan in force read to a contract this load
    * captured, or that this server keeps (`completes`), so every later plan of
    * it, a run's included, names the same addresses: never to a host's. What
    * the contract holds already is never changed. A table with native types
    * the capture's catalog read did not get is read again, past any earlier
    * reading of it, unless this load found it changed. Its types are added
    * when that read succeeds and the plan in force read the same; otherwise
    * the contract goes without them, for a later load to add, and the package
    * warns `upstream-types-unread`.
    */
   private async completeInputContract(completes: boolean): Promise<void> {
      const contract = this.inputs?.contract;
      if (!contract || !(completes || this.capturedContract)) return;
      const planned = this.mz.plan.upstreamSchemas;
      const changed = (t: UpstreamTable) =>
         this.inputFindings.some(
            (f) =>
               f.severity !== "info" &&
               f.detail?.virtualName === t.table &&
               f.detail?.connection === t.connectionName,
         );
      // An extract's target has none to read: its binder answers it.
      const readable = (t: UpstreamTable) =>
         !namesExtractAddress(t.table) && !changed(t);
      const lacking = tablesLackingNativeTypes(
         withUpstreamReadings(contract, unreadOnly(planned)),
      ).filter(readable);
      const completed = withNativeTypes(
         withUpstreamReadings(
            contract,
            lacking.length === 0
               ? planned
               : withReadingsNow(
                    planned,
                    lacking,
                    await this.readUpstreamSchemasNow(lacking),
                 ),
         ),
         changed,
      );
      this.upstreamTypesUnread =
         tablesLackingNativeTypes(completed).filter(readable);
      if (completed === contract) return;
      this.inputs = { ...this.inputs, contract: completed };
      this.completedContract = !this.capturedContract;
   }

   /** The published version this package is, or undefined for a package with none. */
   public getVersionId(): string | undefined {
      return this.packageMetadata.versionId ?? undefined;
   }

   /** See `BuildPlanPackage.extractReaderStored`. */
   public async extractReaderStored(): Promise<
      readonly ExtractReaderStoredSource[]
   > {
      return (await extractBinderOf(this.malloyConfig)?.readerStored()) ?? [];
   }

   /**
    * The keys its connections carry that the Connection schema does not
    * define, each logged once while the package lives.
    */
   private readonly unknownConnectionKeys = new UnknownConnectionKeys(
      (message, fields) => logger.warn(message, fields),
   );

   /**
    * See `BuildPlanPackage.storedAddressPort`: its definitions' texts, each
    * connection's stored identity, and its files as a published version's
    * hashes name them.
    */
   public storedAddressPort(
      models?: readonly string[],
   ): Promise<StoredAddressPort> {
      return storedAddressPortOf({
         ...(models ? { models } : {}),
         packagePath: this.packagePath,
         environmentName: this.environmentName,
         packageName: this.packageName,
         versionId: this.getVersionId(),
         ...(this.versionFiles ? { files: this.versionFiles } : {}),
         unknownKeys: this.unknownConnectionKeys,
      });
   }

   /**
    * The file manifest the published version it is was published with
    * (`versions.files`); none for a version published before it was kept,
    * whose sources fold its id.
    */
   private versionFiles: VersionFiles | undefined;

   /** Set the manifest its version was published with. */
   public useVersionFiles(files: VersionFiles | undefined): void {
      this.versionFiles = files;
   }

   /**
    * The version a load of it is, with its file manifest, for the load's
    * text addresses (`LoadPackageRequest.version`); none when unversioned.
    */
   public storedAddressVersion(): {
      version?: { versionId: string; files?: VersionFiles };
   } {
      const versionId = this.getVersionId();
      if (versionId === undefined) return {};
      return {
         version: {
            versionId,
            ...(this.versionFiles ? { files: this.versionFiles } : {}),
         },
      };
   }

   /** See `BuildPlanPackage.plansProxiesAsHost`. */
   public plansProxiesAsHost(): boolean {
      return plansProxiesAsHost({
         publishedVersion: this.getVersionId() !== undefined,
      });
   }

   /** `getPackageMetadata().scope`, without building the rest of the metadata. */
   public getMaterializationScope(): string | null | undefined {
      return this.packageMetadata.scope;
   }

   /**
    * The build manifest the package is configured to bind, as
    * `getPackageMetadata().manifestLocation` reports it, without building the
    * rest of the metadata.
    */
   public getManifestLocation(): string | null | undefined {
      return this.packageMetadata.manifestLocation;
   }

   /** {@link getManifestLocation}, where this server may read it ({@link readableManifestLocation}). */
   public getReadableManifestLocation(): string | null {
      return readableManifestLocation(
         this.getVersionId(),
         this.packageMetadata.manifestLocation,
      );
   }

   public getPackageName(): string {
      return this.packageName;
   }

   /** The host port's `boundTables` (PackageMaterialization.boundTables). */
   public boundTables(): BoundTables {
      return this.mz.boundTables();
   }

   /** The host port's `setUnprovenGenerations`. */
   public setUnprovenGenerations(list: readonly UnprovenGeneration[]): void {
      this.mz.setUnprovenGenerations(list);
   }

   /** The host port's `noteRunOutcome`. */
   public noteRunOutcome(
      built: Iterable<string>,
      failures: Readonly<Record<string, { reason: string }>>,
      skipped?: Readonly<Record<string, string>>,
   ): void {
      this.mz.noteRunOutcome(built, failures, skipped);
   }

   /**
    * The host port's `forgetKeyUniqueness`: a run about to write these
    * tables drops their passed key checks first (see
    * PackageMaterialization.forgetKeyUniqueness).
    */
   public forgetKeyUniqueness(sourceEntityIds: Iterable<string>): void {
      this.mz.binding.forgetKeyUniqueness(sourceEntityIds);
   }

   /** The host port's `boundTableNames`: every database table bound now. */
   public boundTableNames(): string[] {
      const names = new Set<string>();
      for (const entries of [
         this.mz.binding.getBuildManifestEntries(),
         this.mz.boundTables().boundDatabaseEntries(),
      ]) {
         for (const entry of Object.values(entries ?? {})) {
            if (entry.tableName) names.add(entry.tableName);
         }
      }
      return [...names];
   }

   /** The host port's `boundStorageTableNames`. */
   public boundStorageTableNames(destination?: string): string[] {
      return this.mz
         .boundTables()
         .boundExtractEntries()
         .filter(
            (e) =>
               (destination === undefined ||
                  entryDestination(e) === destination) &&
               e.physicalTableName,
         )
         .map((e) => e.physicalTableName!);
   }

   /**
    * The host port's `noteIncrementalCheck`: what a run found of a source's
    * incremental checks (see PackageMaterialization.noteIncrementalCheck).
    */
   public noteIncrementalCheck(
      sourceEntityId: string,
      finding: IncrementalCheckFinding,
   ): void {
      this.mz.noteIncrementalCheck(sourceEntityId, finding);
   }

   /**
    * The host port's `setKeptTables`: the tables the newest auto-run lists as
    * kept after a rename (see PackageMaterialization.setKeptTables).
    */
   public setKeptTables(tables: readonly KeptTable[]): void {
      this.mz.setKeptTables(tables);
   }

   /** The host port's `incompatibleTables` (see BindingLifecycle.incompatibleTables). */
   public incompatibleTables(
      prior?: Readonly<Record<string, ManifestEntry>>,
   ): ReadonlySet<string> {
      return this.mz.binding.incompatibleTables(prior);
   }

   /** The host port's `holdCarriedToContracts` (see BindingLifecycle.holdCarriedToContracts). */
   public holdCarriedToContracts(
      prior: Readonly<Record<string, ManifestEntry>>,
      options?: Parameters<
         PackageMaterialization["binding"]["holdCarriedToContracts"]
      >[1],
   ): ReturnType<PackageMaterialization["binding"]["holdCarriedToContracts"]> {
      return this.mz.binding.holdCarriedToContracts(prior, options);
   }

   /** See {@link BuildEnvironment.reportIncompatible}. */
   public reportIncompatible(handles: readonly string[]): void {
      this.mz.binding.reportIncompatible(handles);
   }

   /** See {@link PackageMaterialization.getBuildPlan}: the one plan, extracts included. */
   public getBuildPlan(): BuildPlan;
   /** Its stored entries alone, for code that must skip extracts; null when none. */
   public getBuildPlan(only: StoredEntriesOnly): BuildPlan | null;
   public getBuildPlan(only?: StoredEntriesOnly): BuildPlan | null {
      return only?.mechanism === "stored"
         ? this.mz.getBuildPlan({ mechanism: "stored" })
         : this.mz.getBuildPlan();
   }

   /**
    * The extracts the package declares (`PlannedExtract`), as its load
    * planned them; while that planning outlasts its bound, a
    * BuildPlanRefreshingError (materialization/extract_plan_state.ts).
    */
   public getExtractPlan(): readonly PlannedExtract[] {
      this.replanUndecided();
      return this.mz.plan.extractPlan;
   }

   /**
    * What an extract over stored tables builds from (docs/extracts.md, "An
    * extract over a stored source"): its query routed over the stored
    * tables `entries` name (the run's own, and those it carries or was
    * handed), the SQL of the leg that answers and the tables it reads; or
    * why none answers. Never the origin's raw rows.
    */
   public async storedReadOf(
      planned: PlannedExtract,
      entries: Record<string, ManifestEntry>,
   ): ReturnType<Model["routeOverStoredTables"]> {
      const model = this.getModel(planned.modelPath);
      if (!model || !planned.queryExpression) {
         return {
            notAnswered: `its query cannot be routed: ${planned.modelPath} serves no model it is declared in`,
         };
      }
      const routed = await model.routeOverStoredTables(
         // malloy-text: the extract's own query, token for token as declared
         `run: ${planned.queryExpression}`,
         await this.mz.snapshotOver(entries),
      );
      // Its rows, as a persisted query's build SQL reads them: Postgres's
      // final stage (one JSON column per row) taken off.
      return "sql" in routed
         ? { ...routed, sql: unfinalizedPostgresSQL(routed.sql) }
         : routed;
   }

   /**
    * Why the plan refuses the extract into `target` whatever generation is
    * bound (`withheldFrom`): for a stored upstream, or because its text does
    * not match what a live query reads. The last plan answers while a later
    * one is made; before the first, the text alone does, and what it cannot
    * clear is undecided.
    */
   public storedUpstreamRefusal(
      target: string,
   ): PlannedExtract["refusal"] | undefined {
      this.replanUndecided();
      const last = this.mz.plan.lastExtractPlan;
      if (last) return withheldFrom(last, target);
      const byText = extractBinderOf(this.malloyConfig)?.planByText();
      if (!byText) return undefined;
      const refusal = this.mz.plan
         .joinedExtracts(byText)
         .find((p) => p.target === target)?.refusal;
      if (!withholdsCopy(refusal)) return undefined;
      if (decidedAgainst(refusal)) return refusal;
      return {
         code: "extract-origin-unreachable",
         message: "its package's extracts are not planned yet",
         undecided: "read",
      };
   }

   /**
    * See {@link MaterializationPackage.buildRefusal}. `verdicts` is what the
    * root's build meets: a stored table's, unless an extract asks.
    */
   public buildRefusal(
      name: string,
      root: unknown,
      modelDef: unknown,
      verdicts = this.inputVerdicts &&
         refusedToModels(this.inputVerdicts, this.inputReads),
   ): SourceRefusedError | undefined {
      const contract = this.inputs?.contract;
      if (!contract || !verdicts) return undefined;
      const refusal = refusalOf(
         root,
         (modelDef as { contents?: Record<string, unknown> } | undefined)
            ?.contents,
         this.refusedToBuilds(verdicts),
      );
      if (!refusal) return undefined;
      const named = refusalFindingFor(refusal.verdict, name);
      return new SourceRefusedError(
         name,
         named?.finding ?? refusal.finding,
         undefined,
         named?.readThrough ?? true,
      );
   }

   /** See {@link MaterializationPackage.extractBuildRefusal}. */
   public extractBuildRefusal(
      planned: PlannedExtract,
   ): SourceRefusedError | undefined {
      const modelDef = this.getModel(planned.modelPath)?.getModelDef();
      const contents = modelDef?.contents;
      const name =
         planned.sourceName ?? planned.runTargetSource ?? planned.queryName;
      return (
         this.buildRefusal(
            name,
            [contents?.[planned.queryName], contents?.[name]],
            modelDef,
            this.inputVerdicts,
         ) ?? this.extractInputRefusal(name, planned)
      );
   }

   /**
    * What `planned`'s own query reads that nothing checks: `unread` when the
    * version's contract lacks a table for no stated reason, or what the query
    * reads is not known; else the first input the contract could not store.
    * An extract it reads is its binder's to check.
    */
   private uncheckedRead({
      inputs,
   }: PlannedExtract): "unread" | InputName | undefined {
      const contract = this.inputs?.contract;
      const keyOf = (i: InputName) => inputKey(i.connectionName, i.handle);
      const held = new Set(contract?.inputs.map(keyOf));
      const lacking = inputs?.filter(
         (key) =>
            !held.has(key) &&
            !namesExtractAddress((JSON.parse(key) as [string, string])[1]),
      );
      if (!lacking) return "unread";
      const unstorable = new Map(
         contract?.unstorable?.map((u) => [keyOf(u), u]),
      );
      return lacking.every((key) => unstorable.has(key))
         ? unstorable.get(lacking[0])
         : "unread";
   }

   /** The refusals of `verdicts` no build may read past, this version's extract targets told apart. */
   private refusedToBuilds(
      verdicts: ReadonlyMap<string, InputVerdict>,
   ): Map<string, InputVerdict> {
      return refusedToBuilds(
         verdicts,
         new Set(
            this.inputReads
               .filter((r) => r.extractTarget)
               .map((r) => inputKey(r.connectionName, r.handle)),
         ),
      );
   }

   /**
    * The refusal of what the extract `name`'s own query reads, which no
    * served model says: the first input no build may read past, or, under a
    * contract that should hold them all, one it lacks.
    */
   private extractInputRefusal(
      name: string,
      planned: PlannedExtract,
   ): SourceRefusedError | undefined {
      const contract = this.inputs?.contract;
      if (!contract || inputCheckMode() !== "enforce") return undefined;
      const refused = this.refusedToBuilds(this.inputVerdicts ?? new Map());
      const verdict = planned.inputs
         ?.map((key) => refused.get(key))
         .find((v) => v);
      const named = verdict && refusalFindingFor(verdict, name);
      if (named) {
         return new SourceRefusedError(
            name,
            named.finding,
            undefined,
            named.readThrough,
         );
      }
      if (
         !contract.holdsExtractInputs ||
         this.uncheckedRead(planned) !== "unread"
      ) {
         return undefined;
      }
      return new SourceRefusedError(
         name,
         finishFinding(
            {
               scope: "extract",
               cause: "contract",
               code: EXTRACT_UNCHECKED,
               severity: "error",
               ...findingWording(EXTRACT_UNCHECKED),
               location: { sourceName: name },
            },
            {
               environment: this.environmentName,
               package: this.packageName,
               versionId: this.getVersionId(),
            },
            new Date(),
            this.findingPhase,
         ),
      );
   }

   /** See {@link MaterializationPackage.extractPackageFilesChanged}. */
   public async extractPackageFilesChanged(
      planned: PlannedExtract,
   ): Promise<string | undefined> {
      if (!planned.packageFiles?.length) return undefined;
      return extractBinderOf(this.malloyConfig)?.packageFilesChanged(
         planned.packageFiles,
      );
   }

   /** An extract origin's columns as it describes them now: a staged build's types. */
   public readonly describeExtractOrigin: OriginDescribe = (
      connection,
      sql,
      options,
   ) => describeExtractColumns(connection, { sql, columns: [] }, options);

   /**
    * Plan the extracts the served models declare again (each one's address,
    * destination, compiled query and refusal), and read their states again.
    * Never fails the load: an extract that cannot be planned is left out of
    * the plan, one whose planning outlasts its bound leaves the plan
    * pending, and one whose status cannot be read reports none.
    */
   public async refreshExtracts(): Promise<void> {
      const binder = extractBinderOf(this.malloyConfig);
      if (!binder) return;
      await this.mz.plan.refreshExtractPlan(() =>
         this.planExtractsOver(binder),
      );
      await this.refreshExtractStatuses();
   }

   /** See `ExtractBinder.extractsThatDiffer`. */
   public extractsThatDiffer(): ReturnType<
      ExtractBinder["extractsThatDiffer"]
   > {
      return (
         extractBinderOf(this.malloyConfig)?.extractsThatDiffer() ?? new Map()
      );
   }

   private async planExtractsOver(
      binder: ExtractBinder,
   ): Promise<PlannedExtract[]> {
      return (await binder.planExtracts()).map((planned) => {
         // Its own file's and source's, never another's: a query against
         // that source carries the same layers.
         const model = this.getModel(planned.modelPath);
         const modelQueryMetadata = model?.getDeclaredQueryMetadata();
         const sourceName = planned.sourceName ?? planned.runTargetSource;
         const sourceQueryMetadata = sourceName
            ? model
                 ?.getDeclaredSourceQueryMetadata()
                 .find((s) => s.sourceName === sourceName)?.queryMetadata
            : undefined;
         return {
            ...planned,
            ...(modelQueryMetadata ? { modelQueryMetadata } : {}),
            ...(sourceQueryMetadata ? { sourceQueryMetadata } : {}),
         };
      });
   }

   /** Plan the extracts again in the background, while one is undecided. */
   private replanUndecided(): void {
      const binder = extractBinderOf(this.malloyConfig);
      if (!binder || this.released) return;
      if (!binder.planUndecided && !this.mz.plan.extractPlanFailed) return;
      this.mz.plan.replanExtracts(
         () => this.planExtractsOver(binder),
         () => this.refreshExtractStatuses(),
      );
   }

   /** Set once its connections are released: nothing plans it again. */
   private released = false;

   /** `/status`'s extract states, made once the package binds extracts. */
   private extractStatusCache: ExtractStatusCache | undefined;

   private extractStatuses(): ExtractStatusCache | undefined {
      if (!extractBinderOf(this.malloyConfig)) return undefined;
      this.extractStatusCache ??= new ExtractStatusCache({
         statuses: async () =>
            (await extractBinderOf(this.malloyConfig)?.statuses()) ?? [],
         boundEntries: () => this.mz.boundTables().boundExtractEntries(),
         readFailed: (error) =>
            logger.warn("Could not read the package's extract states", {
               packageName: this.packageName,
               code: errorCodeOf(error),
            }),
      });
      return this.extractStatusCache;
   }

   /** Read each extract's state on this replica again, for `/status`. */
   public async refreshExtractStatuses(): Promise<void> {
      await this.extractStatuses()?.refresh();
   }

   /**
    * Each extract target's state on this replica, for `/status`
    * (`ExtractStatus`), or undefined when the package declares none
    * (extracts/extract_status_cache.ts).
    */
   public extractStatusesNow():
      | components["schemas"]["ExtractStatus"][]
      | undefined {
      return this.extractStatuses()?.now();
   }

   /**
    * Record each fingerprinted `#(index)` dimension's reach against the plan
    * now in force, counting the dimensions the plan lists as unknown. Never
    * fails the load: what it cannot compute is unknown. Returns the ms the
    * reach took on this thread, the fingerprint compiles' recordings
    * included. `computed` is the load worker's reach of each indexed source
    * (`LoadPackageOutcome.indexReach`).
    */
   private async recordIndexUpstreams(
      computed: WorkerIndexReach | undefined,
   ): Promise<number> {
      const started = performance.now();
      const unknown = await this.mz.recordIndexUpstreams(
         this.indexedDimensions,
         computed,
      );
      if (unknown.length > 0) {
         logger.info("Package indexes whose upstreams are unknown", {
            packageName: this.packageName,
            reasons: unknown,
         });
         if (!this.dryRun) recordIndexUpstreamsUnknown(unknown);
      }
      return this.indexReachMs + (performance.now() - started);
   }

   /** Whether the build plan could not be derived at load, so `getBuildPlan` holds no stored entry. */
   public isBuildPlanUnavailable(): boolean {
      return this.mz.plan.failed;
   }

   /** The package-level `materialization` config, the least specific layer; null when none. */
   public getMaterializationConfig(): NonNullable<
      ApiPackage["materialization"]
   > | null {
      return this.packageMetadata.materialization ?? null;
   }

   /**
    * The package's declared `queryMetadata`, the least specific layer. Falls
    * back to the deprecated `materialization.queryMetadata`, which an
    * un-migrated PATCH can still set.
    */
   public getDeclaredQueryMetadata(): QueryMetadata | null {
      return (
         this.packageMetadata.queryMetadata ??
         this.packageMetadata.materialization?.queryMetadata ??
         null
      );
   }

   /**
    * Every `queryMetadata` bag declared at any level, so the publish gate can
    * name the line to edit. Persisting or not, a source bag rides every query.
    */
   private queryMetadataDeclarations(): QueryMetadataDeclaration[] {
      const packageDeclaration = this.getDeclaredQueryMetadata();
      return [
         ...(packageDeclaration
            ? [{ level: "package" as const, queryMetadata: packageDeclaration }]
            : []),
         ...[...this.models.values()].flatMap((model) => {
            const modelDeclaration = model.getDeclaredQueryMetadata();
            return [
               ...(modelDeclaration
                  ? [
                       {
                          level: "model" as const,
                          // `modelPath`, not `subject`: clients filter by model.
                          modelPath: model.getPath(),
                          queryMetadata: modelDeclaration,
                       },
                    ]
                  : []),
               ...model
                  .getDeclaredSourceQueryMetadata()
                  .map(({ sourceName, queryMetadata }) => ({
                     level: "source" as const,
                     subject: sourceName,
                     // Source names are unique per model, not per package.
                     modelPath: model.getPath(),
                     queryMetadata,
                  })),
            ];
         }),
      ];
   }

   /**
    * How many properties a statement actually sends, per model file, once the
    * layers merge: each layer can fit the budget while the merge does not. The
    * floor (package ⊕ model file) is reported for every model, even one whose
    * sources declare nothing.
    */
   private queryMetadataEffectiveMerges(): {
      modelPath: string;
      floorSize: number;
      sources: { subject: string; size: number }[];
   }[] {
      const packageDeclaration = this.getDeclaredQueryMetadata();
      return [...this.models.values()].map((model) => {
         const floor = {
            ...(packageDeclaration ?? {}),
            ...(model.getDeclaredQueryMetadata() ?? {}),
         };
         return {
            modelPath: model.getPath(),
            floorSize: Object.keys(floor).length,
            sources: model
               .getDeclaredSourceQueryMetadata()
               .map(({ sourceName, queryMetadata }) => ({
                  subject: sourceName,
                  size: Object.keys({ ...floor, ...queryMetadata }).length,
               })),
         };
      });
   }

   /**
    * For each published entry point, its `#(carries)` and its field count by
    * class, or `undefined` when nothing published is classified. Walks every
    * published field, so it is memoized with the classification walks and served by
    * `GET …/classification`, never on a listing or the `/status` poll path.
    */
   public getClassificationSummary(): ApiClassificationSummary | undefined {
      const memo = this.currentClassificationMemo();
      memo.summary ??= {
         value: classificationSummary(this.models, (modelPath) =>
            this.isListedModelPath(modelPath),
         ),
      };
      return memo.summary.value;
   }

   /**
    * {@link entities}, or undefined before the package has loaded. Frozen, so
    * callers share it.
    */
   public getEntities(): readonly ApiModelEntities[] | undefined {
      return this.entities;
   }

   /**
    * {@link entities} under the rules `GET …/models/{path}` applies: only the
    * files on the package's surface, and no source locked with
    * `#(authorize) false` (its fields and schema go with it). The whole set is
    * for a host that indexes, and asks for it.
    */
   public getSurfaceEntities(): ApiModelEntities[] {
      return (this.entities ?? []).flatMap((model) => {
         const file = this.models.get(model.modelPath);
         try {
            file?.assertFileOnSurface();
         } catch {
            return [];
         }
         // The file's export closure, as the model GET limits it: a source it
         // imports or leaves unexported is not shown, nor one locked with an
         // unconditional deny.
         const published = file?.getPublishedNames();
         const shown = (name: string) => {
            const root = splitSourcePath(name).rootSourceName;
            return (
               (published === undefined || published.has(root)) &&
               !locked.has(root)
            );
         };
         const locked = new Set(
            (model.sources ?? [])
               .filter((s) =>
                  isUnconditionalDenyAuthorize({
                     authorize: (s.authorize ?? [])
                        .filter((g) => g.route === "authorize")
                        .map((g) => g.expression),
                     accessFilter: (s.authorize ?? [])
                        .filter((g) => g.route === "access_filter")
                        .map((g) => g.expression),
                  }),
               )
               .map((s) => splitSourcePath(s.name).rootSourceName),
         );
         return [
            {
               ...model,
               fields: model.fields?.filter((f) => shown(f.source)),
               sources: model.sources?.filter((s) => shown(s.name)),
               sourceSchemas: model.sourceSchemas?.filter((s) => shown(s.name)),
            },
         ];
      });
   }

   /**
    * What the entities extraction asks this package's query route, so it
    * reports what the route decides rather than a copy of the rule: each
    * source's queryability is {@link Model.admitsSourceByName}, and a served
    * report's sources name the served source they are or are built on.
    *
    * A file this package holds no model for (the extraction is only ever
    * handed this package's models; a spec may hand it others) is answered as
    * a standalone model is: admitted without a boundary, refused under one,
    * where it is no entry point.
    */
   public entitiesQueryRoute(): EntitiesQueryRoute {
      const boundaryActive = this.queryBoundaryActive();
      return {
         boundaryActive,
         admitsSource: (modelPath, sourceName) => {
            const model = this.models.get(modelPath);
            if (!model) return !boundaryActive;
            return model.admitsSourceByName(sourceName);
         },
         isServedReport: (modelPath) => this.isServedReport(modelPath),
         servedSourceOf: (modelPath, sourceName) => {
            const model = this.models.get(modelPath);
            if (!model) return undefined;
            const served = (name: string) => {
               const identity = model.definitionIdentity(name);
               return identity
                  ? this.servedSourceAddresses.get(identity)
                  : undefined;
            };
            // The very declaration a listed file exports, under any name
            // (`import { o is orders }` included)...
            const direct = served(sourceName);
            if (direct) return direct;
            // ...else the one served source it is built on. A compiled file
            // declares each name once, so the chain reaches one base.
            const [base] = model.curatedBasesOf(sourceName) ?? [];
            return base === undefined ? undefined : served(base);
         },
      };
   }

   /**
    * Compute {@link entities} from the models now installed. An annotation an
    * index cannot honor is left out of them and reported as a package warning
    * with a stable code, so the package still loads and a host that indexes can
    * refuse it at its own publish.
    *
    * `plans` are the load worker's ({@link Package.entityPlansOf}); a file
    * without one is planned here, on the main thread.
    */
   private async computeEntities(
      plans?: ReadonlyMap<string, ModelEntitiesPlan>,
   ): Promise<void> {
      const { results, findings, plannedHere, indexReachMs } =
         await extractPackageEntities({
            packageRoot: this.packagePath,
            packageName: this.packageName,
            modelFiles: await this.entitiesModelFiles(),
            queryRoute: this.entitiesQueryRoute(),
            connections: this.malloyConfig.connections,
            plans,
         });
      this.entitiesPlannedHere = Object.freeze(plannedHere);
      this.entitiesWarnings = findings.map((finding) => ({
         model: finding.modelPath,
         message: finding.message,
         severity: "warn" as const,
         code: entitiesFindingCode(finding.reason),
      }));
      if (findings.length > 0) {
         logger.warn("Package declares annotations an index cannot honor", {
            packageName: this.packageName,
            dryRun: this.dryRun,
            reasons: findings.map((f) => f.reason),
         });
         if (!this.dryRun) {
            recordEntitiesFindings(findings.map((f) => f.reason));
         }
      }
      this.entities = Object.freeze(toApiEntities(results));
      this.indexedDimensions = indexedDimensionsOf(results);
      this.indexReachMs = indexReachMs;
      logger.info("Package entities computed", {
         packageName: this.packageName,
         models: this.entities.length,
         failedModels: this.entities.filter((m) => m.error !== undefined)
            .length,
         fields: this.entities.reduce((n, m) => n + (m.fields?.length ?? 0), 0),
         fingerprintedDimensions: this.entities.reduce(
            (n, m) =>
               n + (m.fields?.filter((f) => f.indexFingerprint).length ?? 0),
            0,
         ),
         // Files the worker left (past its budget) are planned on this thread.
         plannedOnMainThread: plannedHere.length,
         workerPlanMs: [...(plans?.values() ?? [])].reduce(
            (ms, plan) =>
               ms + (plan.status === "planned" ? plan.durationMs : 0),
            0,
         ),
      });
   }

   /**
    * The compiled files whose {@link entities} were planned on the main
    * thread at load, rather than by the load worker: none, unless the worker
    * ran past its budget or a plan did not hold for the query route.
    */
   public getEntitiesPlannedOnMainThread(): readonly string[] {
      return this.entitiesPlannedHere;
   }

   /**
    * Every `.malloy` model now installed, as the entities extraction takes it:
    * compiled, with the text it compiled from, or the reason it did not.
    */
   public async entitiesModelFiles(): Promise<EntitiesModelFile[]> {
      const modelFiles: EntitiesModelFile[] = [];
      for (const [modelPath, model] of this.models) {
         if (!modelPath.endsWith(MODEL_FILE_SUFFIX)) continue;
         const absolutePath = path.join(this.packagePath, modelPath);
         const modelDef = model.getModelDef();
         const compilationError = model.getCompilationError();
         if (compilationError !== undefined || modelDef === undefined) {
            modelFiles.push({
               relativePath: modelPath,
               absolutePath,
               error: compilationError?.message ?? "The model did not compile.",
            });
            continue;
         }
         modelFiles.push({
            relativePath: modelPath,
            absolutePath,
            model: new MalloyModel(modelDef, [], []),
            // The text the model compiled from, so a field's code is sliced
            // from the revision its range describes (a re-rooted file's
            // rewrite, which the IR's locations index).
            text:
               model.getIndexedSourceText() ??
               (await readPackageURL(
                  this.packagePath,
                  pathToFileURL(absolutePath),
               )),
         });
      }
      return modelFiles;
   }

   /** The load worker's entities plans in `outcome`, by model path. */
   private static entityPlansOf(
      outcome: LoadPackageOutcome,
   ): Map<string, ModelEntitiesPlan> {
      const plans = new Map<string, ModelEntitiesPlan>();
      for (const model of outcome.models) {
         if (model.entities) plans.set(model.modelPath, model.entities);
      }
      return plans;
   }

   /** How this package is searched and indexed (publisher.json `retrieval`). */
   public getRetrievalSettings(): PackageRetrievalSettings {
      return this.retrievalSettings;
   }

   /**
   /** {@link classificationWarnings}, memoized: it runs on every `/status` poll. */
   private classificationWarningsMemoized(): ApiPackageWarning[] {
      const memo = this.currentClassificationMemo();
      memo.warnings ??= classificationWarnings(this.models, (modelPath) =>
         this.isListedModelPath(modelPath),
      );
      return memo.warnings;
   }

   private currentClassificationMemo(): ClassificationMemo {
      const listing = JSON.stringify([
         this.packageMetadata.explores ?? null,
         this.packageMetadata.queryableSources ?? null,
      ]);
      const memo = this.classificationMemo;
      if (memo?.forModels === this.models && memo.listing === listing) {
         return memo;
      }
      return (this.classificationMemo = {
         forModels: this.models,
         listing,
      });
   }

   /**
    * ON THE `/status` POLL PATH: runs for every package every few seconds.
    * Anything added below must be trivially cheap or memoized on the Model; an
    * unmemoized walk over model fields blocks the event loop for seconds.
    */
   public getPackageMetadata(): ApiPackage {
      // A copy with the server-computed fields overlaid. `name` is the
      // registered name, which can differ from the one in publisher.json.
      const metadata: ApiPackage = {
         ...this.packageMetadata,
         name: this.packageName,
      };
      const warnings = this.exploreWarnings();
      if (warnings.length > 0) {
         metadata.exploresWarnings = warnings;
      }
      // Every advisory finding shares one warnings array. Each must ride the
      // API because the load tolerates it, so otherwise only the log says so.
      const allWarnings = [
         ...this.renderTagWarnings,
         ...this.recompileFailedWarnings,
         ...this.entitiesWarnings,
         ...this.readerWarnings,
         ...this.reportWarnings,
         ...this.manifestFindings,
         // What the extract describe noticed of the served declarations'
         // columns (docs/extracts.md, extract-collation-order).
         ...(extractBinderOf(this.malloyConfig)
            ?.noticeWarnings()
            .map(
               (n): ApiPackageWarning => ({
                  code: n.code,
                  model: n.modelPath,
                  subject: n.subject,
                  message: n.message,
                  severity: "warn",
               }),
            ) ?? []),
         ...(this.workflows.skillsDirNotRead ? [SKILLS_DIR_NOT_READ] : []),
         ...(this.locationRefWarning ? [this.locationRefWarning] : []),
         // What its publish removed from its tree: a link out of it,
         // dangling or looping, or a special file.
         ...droppedEntryWarnings(this.versionFiles),
         ...this.workflows.warnings,
         // A long-lived DuckDB attach on a database too small for one.
         ...sessionCapFindingsOf(this.malloyConfig).map(
            (f): ApiPackageWarning => ({
               code: f.code,
               subject: f.connection,
               message: f.message,
               severity: "warn",
            }),
         ),
         ...this.mz.warnings(this.annotationNearMissWarnings()),
         ...this.planFailureWarnings(),
         ...this.definitionReplanWarnings(),
         // Not in exploresWarnings: an import-only file must not block publish.
         ...this.emptyDiscoveryWarnings(),
         ...deprecatedFormatWarnings(this.models),
         ...filterNoteWarnings(this.models),
         ...this.classificationWarningsMemoized(),
         ...this.joinBypassWarnings(),
         ...this.gateLoadWarnings(),
         ...this.inputContractWarnings(),
         ...this.physicalTableReadWarnings(),
         ...this.duckDBOldSqlWarnings(),
         ...this.authorSqlWarnings,
         // The 404s a broken surface causes name models that are not broken.
         ...this.brokenSurfaceWarnings(),
         ...(this.surfaceWidenedWarning !== undefined
            ? [{ message: this.surfaceWidenedWarning }]
            : []),
         // Legal but probably unintended, e.g. a typo'd merge_key=.
         ...this.mz.incrementalPolicyAdvisories(),
         // A freshness chain link that is only structural (freshness v1);
         // every other freshness finding fails the load.
         ...this.mz.freshnessCheckWarnings(),
         ...materializationConfigWarnings({
            declarations: this.queryMetadataDeclarations(),
            effectiveMerges: this.queryMetadataEffectiveMerges(),
            manifestWarnings: this.manifestWarnings,
         }),
      ];
      if (allWarnings.length > 0) {
         metadata.warnings = allWarnings;
      }
      return metadata;
   }

   /**
    * What this server is serving for the package right now: the load's
    * identity, its manifest binding and the sources it serves from storage.
    * Served at `GET …/packages/{pkg}/status`, which is where an orchestrator
    * reads them. Cheap: every field is a value the load or the last bind
    * recorded.
    */
   public getOperationalFields(): Pick<
      ApiPackageServingState,
      | "manifestBindingStatus"
      | "manifestEntryCount"
      | "boundManifestUri"
      | "boundManifestDigest"
      | "servedRevision"
      | "sourceContentSha"
   > {
      const binding = this.mz.binding.bindingState();
      return {
         manifestBindingStatus: binding.manifestBindingStatus,
         manifestEntryCount: binding.manifestEntryCount,
         boundManifestUri: binding.boundManifestUri,
         boundManifestDigest: binding.boundManifestDigest,
         servedRevision: this.servedRevision,
         sourceContentSha: this.sourceContentSha,
      };
   }

   /** See PlanLifecycle.markStale. */
   public markBuildPlanStale(
      changedConnections: Iterable<string> = [],
      movedConnections: Iterable<string> = [],
   ): void {
      this.connectionEdits++;
      this.mz.plan.markStale(changedConnections, movedConnections);
   }

   /**
    * Re-derive a stale build plan (see {@link PlanLifecycle.refresh})
    * in the load worker pool, as a load derives it, so a connection edit's
    * recompile stays off the main thread, at background priority.
    * `retryFailed` re-derives a plan a failed re-derivation left unavailable.
    * `refreshSchemas` refetches every schema the load reads, as a reload
    * does, but for those a published version's contract holds. `install` installs the plan derived, under the caller's lock and
    * only if it is still current (see {@link PlanLifecycle.refresh}).
    * Resolves true when it was derived and installed.
    */
   public refreshBuildPlan(
      options: {
         retryFailed?: boolean;
         isStale?: () => boolean;
         keepOnFailure?: boolean;
         refreshSchemas?: boolean;
         install?: (apply: () => void) => Promise<boolean>;
      } = {},
   ): Promise<boolean> {
      const { refreshSchemas = false, ...refresh } = options;
      return this.mz.plan.refresh(async () => {
         const contract = this.getInputContract();
         const outcome = await loadOutcomeOrThrow(
            getPackageLoadPool().loadPackage({
               upstreamSchemas: readUpstreamSchemas,
               targetContainers: readTargetContainers,
               packagePath: this.packagePath,
               packageName: this.packageName,
               environmentName: this.environmentName,
               malloyConfig: this.malloyConfig,
               defaultConnectionName: "duckdb",
               computeBuildPlan: true,
               ...(this.getVersionId() !== undefined
                  ? { publishedVersion: true }
                  : {}),
               ...this.storedAddressVersion(),
               // Behind publishes, reloads and compiles: a connection edit's
               // re-derivations never hold a user's load up for more than
               // the one already running.
               background: true,
               ...(refreshSchemas ? { refreshSchemas: true } : {}),
               // A published version plans what its contract holds, whatever
               // its connections hold by now.
               ...(contract ? { inputs: { contract } } : {}),
            }),
         );
         return outcome.buildPlan;
      }, refresh);
   }

   /**
    * Re-derive the build plan when a run's own plan, `planned` (its sources
    * by sourceID), plans a source this plan refused for what it read of the
    * warehouse (see {@link PackageMaterialization.refusalsPlannedBy}): a
    * schema created after the load, say. Run before the run's manifest is
    * bound, so the bind matches the run's tables against a plan that plans
    * them; every bind check (address, eligibility, gates, freshness) still
    * applies. Nothing when the two agree, so a run whose plan matches this
    * one costs nothing, and never loops: the plan derived again reads the
    * warehouse as the run's did. A failed re-derivation keeps the plan in
    * force, and so does one `isStale` says is not this package's (its
    * files changed and its last reload refused them), as a connection
    * edit's re-derivation does. Resolves true when it re-derived the plan.
    */
   public async replanWhereRunPlans(
      planned: ReadonlySet<string>,
      options: { isStale?: () => boolean } = {},
   ): Promise<boolean> {
      const contradicted = this.mz.refusalsPlannedBy(planned);
      if (contradicted.length === 0) return false;
      logger.info(
         "Re-deriving the build plan: a run planned sources it refused for what it read of the warehouse",
         {
            environmentName: this.environmentName,
            packageName: this.packageName,
            ...(this.getVersionId() !== undefined
               ? { versionId: this.getVersionId() }
               : {}),
            sourceCount: contradicted.length,
         },
      );
      this.mz.plan.markStale();
      return this.refreshBuildPlan({ keepOnFailure: true, ...options });
   }

   /**
    * Re-derive the build plan when a run found sources it was dispatched at
    * addresses of this plan (`dispatched`) compiling to other addresses now
    * (`definition_changed`): what they read changed at its origin since
    * this plan was derived. Refetches every table schema the load reads and
    * plans again in the load worker, as a reload does, behind the same load
    * gates; the package's files and served models are untouched, so a
    * published version stays as published, and only its plan, which is
    * derived from the warehouse, moves. Nothing when this plan names none of
    * `dispatched` (a re-derivation since has moved them).
    *
    * One at a time: a run that reports while one is in flight joins it, and
    * when that one succeeds but still names an address a joined run
    * reported (what it reads changed after the re-derivation read it), one
    * more re-derivation follows. A failed re-derivation (an upstream that
    * cannot be read now, say) keeps the plan in force, and so does one
    * `isStale` says is not this package's; the same addresses are not tried
    * again until a backoff ({@link DEFINITION_REPLAN_BACKOFF_MS}, doubling
    * per failure) has passed. Resolves true when it re-derived the plan.
    */
   public replanWhereDefinitionChanged(
      dispatched: readonly string[],
      options: { isStale?: () => boolean } = {},
   ): Promise<boolean> {
      const inFlight = this.definitionReplan;
      if (inFlight) {
         for (const address of dispatched) inFlight.joined.add(address);
         return inFlight.promise;
      }
      const moved = this.plannedAddresses(dispatched);
      if (moved.length === 0) return Promise.resolve(false);
      const failure = this.definitionReplanFailure;
      if (
         failure?.plan === this.mz.plan.servingPlan() &&
         failure.addresses === moved.join(" ") &&
         Date.now() < failure.retryAt
      ) {
         return Promise.resolve(false);
      }
      const joined = new Set<string>();
      const promise = (async () => {
         try {
            const derived = await this.rederiveForMoved(moved, options);
            const missed = derived ? this.plannedAddresses([...joined]) : [];
            return missed.length > 0
               ? await this.rederiveForMoved(missed, options)
               : derived;
         } finally {
            this.definitionReplan = undefined;
         }
      })();
      this.definitionReplan = { promise, joined };
      return promise;
   }

   /** Those of `addresses` the plan in force names, sorted. */
   private plannedAddresses(addresses: Iterable<string>): string[] {
      const planned = new Set(
         Object.values(this.mz.plan.servingPlan()?.sources ?? {}).map(
            (source) => source.sourceEntityId,
         ),
      );
      return [...new Set(addresses)].filter((a) => planned.has(a)).sort();
   }

   /**
    * One {@link replanWhereDefinitionChanged} re-derivation, for `moved`,
    * addresses the plan in force names: recording its failure, with when
    * the same addresses may be tried again, or clearing the last one.
    */
   private async rederiveForMoved(
      moved: string[],
      options: { isStale?: () => boolean },
   ): Promise<boolean> {
      const sources = [
         ...new Set(
            Object.values(this.mz.plan.servingPlan()?.sources ?? {})
               .filter((source) => moved.includes(source.sourceEntityId))
               .map((source) => source.name),
         ),
      ].sort();
      const context = {
         environmentName: this.environmentName,
         packageName: this.packageName,
         ...(this.getVersionId() !== undefined
            ? { versionId: this.getVersionId() }
            : {}),
         sourceCount: moved.length,
      };
      logger.info(
         "Re-deriving the build plan: a run found sources compiling to other addresses than the plan names",
         context,
      );
      this.mz.plan.markStale();
      const derived = await this.refreshBuildPlan({
         keepOnFailure: true,
         refreshSchemas: true,
         ...(options.isStale ? { isStale: options.isStale } : {}),
      });
      if (derived) {
         this.definitionReplanFailure = undefined;
         return true;
      }
      const addresses = moved.join(" ");
      const before = this.definitionReplanFailure;
      const failures =
         before?.addresses === addresses ? before.failures + 1 : 1;
      this.definitionReplanFailure = {
         plan: this.mz.plan.servingPlan(),
         sources,
         error: callerVisibleText(
            redactSecrets(
               this.mz.plan.lastDerivationError() ??
                  "the package's files are not the model it serves",
            ),
            this.packagePath,
         ),
         addresses,
         failures,
         retryAt:
            Date.now() +
            Math.min(
               DEFINITION_REPLAN_BACKOFF_MS * 2 ** (failures - 1),
               DEFINITION_REPLAN_BACKOFF_CAP_MS,
            ),
      };
      logger.warn(
         "Could not re-derive the build plan after a run found sources compiling to other addresses; the plan in force keeps serving, and runs dispatched from it fail definition_changed until a reload or a later re-derivation",
         { ...context, failures },
      );
      return false;
   }

   /**
    * The findings of a build plan that could not be derived, or that left
    * model files out, at load or after a connection edit, so neither reads
    * as a package with nothing to build:
    *
    *  - `build-plan-unavailable` (`error`): there is no plan. `model` is
    *    the file it failed on, when the failure names one.
    *  - `build-plan-incomplete` (`warn`): the plan leaves out the files a
    *    version refused, in fixed words, since `inputFindings` reports each.
    *
    * None names or quotes what the package does not publish
    * ({@link visiblePlanFailure}).
    */
   private planFailureWarnings(): ApiPackageWarning[] {
      const version = this.getVersionId() !== undefined;
      const again = version
         ? "A connection edit that fixes the cause derives it again; " +
           "for any other cause, publish a new version."
         : "It is derived again when a connection edit fixes the " +
           "cause, or when you reload the package.";
      if (this.mz.plan.failed) {
         const { model, text } = this.visiblePlanFailure(
            this.mz.plan.lastDerivationError() ?? "its cause is unknown",
         );
         return [
            {
               ...(model !== undefined ? { model } : {}),
               code: BUILD_PLAN_UNAVAILABLE_CODE,
               message:
                  "The package's build plan could not be derived, so what it " +
                  `stores is unknown, not empty: ${text}. ${again}`,
               severity: "error",
            },
         ];
      }
      if (this.refusedModelPaths().size === 0) return [];
      return [
         {
            code: BUILD_PLAN_INCOMPLETE_CODE,
            message:
               "The package's build plan leaves out every model file that did " +
               "not compile and was refused, as inputFindings reports on the " +
               "publish answer and on GET /status. The rest of the plan is " +
               "kept. A published version never changes: publish a new " +
               "version in which every file compiles.",
            severity: "warn",
         },
      ];
   }

   /**
    * What a caller may read of `error`, a plan derivation's failure, which
    * starts with `<model path>: ` when it is one file's. Any error text can
    * name or quote any file of the package, so it is shown only when the
    * package publishes every file; with a surface (`index.malloy`, or the
    * deprecated `explores`), only a published file is named. The rest is in
    * the server log.
    */
   private visiblePlanFailure(error: string): { model?: string; text: string } {
      const failed = [...this.models.keys()].find((modelPath) =>
         error.startsWith(`${modelPath}: `),
      );
      if (!this.exploreSet()) {
         return {
            ...(failed !== undefined ? { model: failed } : {}),
            text: callerVisibleText(
               redactSecrets(error),
               this.packagePath,
            ).replace(/\.$/, ""),
         };
      }
      if (failed === undefined) {
         return { text: "the server log has the error's code" };
      }
      return this.isListedModelPath(failed) || this.isServedReport(failed)
         ? {
              model: failed,
              text: `${failed} failed; the server log has the error's code`,
           }
         : {
              text:
                 "a model file the package does not publish failed; the " +
                 "server log names it",
           };
   }

   /**
    * The `materialization-plan-rederive-failed` warning while the plan a
    * failed {@link replanWhereDefinitionChanged} left in force serves.
    */
   private definitionReplanWarnings(): ApiPackageWarning[] {
      const failure = this.definitionReplanFailure;
      if (!failure || failure.plan !== this.mz.plan.servingPlan()) return [];
      return [
         {
            code: PLAN_REDERIVE_FAILED,
            ...(failure.sources.length === 1
               ? { subject: failure.sources[0] }
               : {}),
            message:
               `A run found ${failure.sources.join(", ")} compiling to another ` +
               `address than the build plan names (what it reads changed at ` +
               `its origin), and the plan could not be derived again: ` +
               `${this.visiblePlanFailure(failure.error).text}. The plan in force ` +
               `keeps serving, so runs ` +
               `dispatched from it fail definition_changed until a reload, or ` +
               `a later such run, derives it.`,
            severity: "warn",
         },
      ];
   }

   /**
    * Re-derive the build plan when a container it refused sources for as
    * `container_not_found` exists now (an operator created the schema after
    * the load): read just those containers, and re-derive only when one is
    * found. For a caller about to hand out or bind against the plan without
    * a run's own plan to compare: a host reading the plan to instruct a
    * build, a bind of a manifest another copy built. Nothing when the plan
    * refused nothing so; a check is reused for {@link CONTAINER_RECHECK_MS},
    * so a poll costs one read. `isStale` and a failure behave as for
    * {@link replanWhereRunPlans}. Resolves true when it re-derived the plan.
    *
    * `reuse: "pending"` reuses only a check still in flight, never a
    * finished one, so a bind does not admit against a finished "not found"
    * read from before the container was created, since nothing rebinds it
    * after. A check in flight may itself have started just before; a bind
    * that joins it narrows that window rather than closing it.
    * `waitMs` bounds the wait (a request's): past it the call rejects with
    * BuildPlanRefreshingError, a 503 with Retry-After, and the check and
    * any re-derivation carry on.
    */
   public replanIfContainersAppeared(
      options: {
         isStale?: () => boolean;
         reuse?: "recent" | "pending";
         waitMs?: number;
      } = {},
   ): Promise<boolean> {
      // Counted for the memory governor until the check settles, not until a
      // bounded request stops waiting for it.
      const check = trackBackgroundWork(() => this.containerCheck(options));
      return options.waitMs === undefined
         ? check
         : boundedWait(
              check,
              options.waitMs,
              () =>
                 new BuildPlanRefreshingError(
                    `The build plan of package ${this.packageName} is being re-derived: a container it refused sources for exists now. Retry shortly.`,
                 ),
           );
   }

   /** {@link replanIfContainersAppeared}'s check, unbounded. */
   private containerCheck(options: {
      isStale?: () => boolean;
      reuse?: "recent" | "pending";
   }): Promise<boolean> {
      const containers = this.mz.missingContainers();
      if (containers.length === 0) return Promise.resolve(false);
      const last = this.containerRecheck;
      if (
         last &&
         (last.pending ||
            (options.reuse !== "pending" &&
               Date.now() - last.at < CONTAINER_RECHECK_MS))
      ) {
         return last.promise;
      }
      const check = {
         at: Date.now(),
         pending: true,
         promise: Promise.resolve(false),
      };
      check.promise = (async () => {
         try {
            const readings = await this.readTargetContainers(containers);
            const appeared = containers.filter(
               (c) => "found" in (readings[targetContainerKey(c)] ?? {}),
            );
            if (appeared.length === 0) return false;
            logger.info(
               "Re-deriving the build plan: a container it refused sources for exists now",
               {
                  environmentName: this.environmentName,
                  packageName: this.packageName,
                  ...(this.getVersionId() !== undefined
                     ? { versionId: this.getVersionId() }
                     : {}),
                  containerCount: appeared.length,
               },
            );
            this.mz.plan.markStale();
            return await this.refreshBuildPlan({
               keepOnFailure: true,
               ...(options.isStale ? { isStale: options.isStale } : {}),
            });
         } finally {
            check.pending = false;
            check.at = Date.now();
         }
      })();
      this.containerRecheck = check;
      return check.promise;
   }

   /** See {@link PlanLifecycle.whenCurrent}. */
   public whenBuildPlanCurrent(timeoutMs?: number): Promise<void> {
      return this.mz.plan.whenCurrent(timeoutMs);
   }

   /**
    * `explores` entries that don't resolve to a `.malloy` model, each with a
    * reason. Listing already fails safe (they hide); this says why, so load
    * can warn and publish can reject.
    */
   public getInvalidExplores(): { entry: string; reason: string }[] {
      const declared = this.packageMetadata.explores;
      if (!declared || declared.length === 0) return [];
      const malloyModels = new Set(
         Array.from(this.models.keys()).filter((p) =>
            p.endsWith(MODEL_FILE_SUFFIX),
         ),
      );
      const problems: { entry: string; reason: string }[] = [];
      for (const entry of declared) {
         if (
            entry.endsWith(NOTEBOOK_FILE_SUFFIX) ||
            this.getReportLayout(entry) === "linear"
         ) {
            problems.push({
               entry,
               reason:
                  `notebooks are always listed and cannot be explores. ` +
                  `Fix: remove it, and list a ${MODEL_FILE_SUFFIX} model file instead.`,
            });
         } else if (!malloyModels.has(entry)) {
            problems.push({
               entry,
               reason:
                  `file not found in the package. Fix: list a ${MODEL_FILE_SUFFIX} ` +
                  `file relative to the package root (e.g. "index.malloy").`,
            });
         }
      }
      return problems;
   }

   /** One actionable message per invalid entry (empty when all resolve). */
   public exploreWarnings(): string[] {
      return this.getInvalidExplores().map(
         (p) =>
            `Invalid explores entry '${p.entry}' in ${PACKAGE_MANIFEST_NAME}: ${p.reason}`,
      );
   }

   /** The {@link exploreWarnings}, one per line, or "" if none. */
   public formatInvalidExplores(): string {
      return this.exploreWarnings().join("\n");
   }

   /** See {@link PackageMaterialization.persistencePolicyWarnings}. */
   public persistencePolicyWarnings(): string[] {
      return this.mz.persistencePolicyWarnings();
   }

   /** See {@link PackageMaterialization.formatFreshnessGateText}. */
   public formatFreshnessGateText(): string {
      return this.mz.formatFreshnessGateText();
   }

   /** See {@link PackageMaterialization.formatInvalidPersistencePolicy}. */
   public formatInvalidPersistencePolicy(): string {
      return this.mz.formatInvalidPersistencePolicy();
   }

   /**
    * Which sources the load gates judge: the published surface, or every
    * top-level source of every model under `queryableSources: "all"`, where a
    * hidden source answers a query by name.
    */
   private gateScope(): {
      isListed: (modelPath: string) => boolean;
      includeHidden: boolean;
   } {
      if (this.packageMetadata.queryableSources === "all") {
         return {
            isListed: (modelPath) => modelPath.endsWith(MODEL_FILE_SUFFIX),
            includeHidden: true,
         };
      }
      return {
         isListed: (modelPath) => this.isListedModelPath(modelPath),
         includeHidden: false,
      };
   }

   /**
    * REJECTION messages for every field a `#(carries)` surface exposes outside
    * its list (docs/classification.md), one per line, empty when there are
    * none. Strict at load, like an invalid incremental policy: a surface that
    * says what it carries must not serve what it does not.
    */
   public formatClassificationLeaks(): string {
      const { isListed, includeHidden } = this.gateScope();
      return classificationLeaks(this.models, isListed, includeHidden).join(
         "\n",
      );
   }

   /**
    * REJECTION messages, one per model, for a join written inside a query on
    * an array in a model that governs access ({@link governsAccess}): no
    * check of Publisher's can follow what that join reads. Every model is
    * read, listed or not, since a published source can import a hidden one.
    */
   /**
    * Each model-level query or source that reads a refinement of an
    * extract target whose `where:` its copy cannot answer, one
    * `extract-refined` line each (extracts/extract_query_checks.ts), read
    * from the compiled models.
    */
   public formatExtractRefined(): string[] {
      const targets = extractBinderOf(this.malloyConfig)?.queryTargets() ?? [];
      const root = path.resolve(this.packagePath);
      return extractRefinedLines(
         [...this.models.values()].map((m) => m.getModelDef()),
         targets,
         (url) => {
            let file: string;
            try {
               file = path.resolve(fileURLToPath(url));
            } catch {
               return undefined;
            }
            return file.startsWith(root + path.sep)
               ? path.relative(root, file).replace(/\\/g, "/")
               : undefined;
         },
      );
   }

   public formatArrayQueryJoins(): string {
      const messages: string[] = [];
      for (const [modelPath, model] of this.models) {
         const modelDef = model.getModelDef();
         // Governance first, and most models govern nothing: the load worker
         // answered it for a model it compiled (noted at hydration), so such
         // a model costs a lookup here, where the join walk reads every node.
         if (!governsAccess(modelDef)) continue;
         const joins = arrayQueryJoins(modelDef);
         const refusal = arrayQueryJoinRefusal(`Model ${modelPath}`, joins);
         if (refusal) messages.push(refusal);
      }
      return messages.join("\n");
   }

   /**
    * Author SQL in this package's models that would not run read-only on a
    * DuckDB connection, one line per refusal (duckdb_lockdown.ts).
    */
   public async formatAuthorSqlRefusals(): Promise<string> {
      const warnings = new Map<string, ApiPackageWarning>();
      const byUrl = this.modelPathsByImportUrl();
      const refusals = await Package.authorSqlRefusalText(
         (connectionName) => this.getMalloyConnection(connectionName),
         [...this.models].map(([modelPath, model]) => [
            modelPath,
            model.authorSqlInventory(),
         ]),
         (modelPath, { at, code, message }) => {
            // An imported query is named in its own file, once.
            const written = (at && byUrl.get(at.url)) ?? modelPath;
            const line = at && this.models.get(written)?.fileLine(at);
            const where =
               line === undefined ? written : `${written}, line ${line}`;
            const text = `${where}: ${message}`;
            warnings.set(text, {
               model: written,
               code,
               severity: "warn",
               message: text,
            });
         },
      );
      this.authorSqlWarnings = [...warnings.values()];
      return refusals;
   }

   /** What the last {@link formatAuthorSqlRefusals} let load with a warning. */
   private authorSqlWarnings: ApiPackageWarning[] = [];

   /**
    * {@link formatAuthorSqlRefusals} over each model's author SQL inventory
    * (author_sql_inventory.ts), which the load worker reads.
    */
   private static async authorSqlRefusalText(
      connectionOf: (connectionName: string) => Promise<Connection>,
      authorSql: readonly (readonly [string, AuthorSqlInventory])[],
      warn?: (modelPath: string, warning: AuthorSqlWarning) => void,
   ): Promise<string> {
      const lines: string[] = [];
      // A connection the model compiled against resolves; one that no longer
      // does is held to the narrowest managed scope, failing closed.
      const schemasOf = (connectionName: string) =>
         connectionOf(connectionName).then(
            (connection) => managedSchemasOf(connection),
            () => managedSchemas(),
         );
      // A connection bound to this package's extracts holds its `.table()`
      // paths to its own scope.
      const extractScope = (connectionName: string) =>
         connectionOf(connectionName).then(
            (connection) => extractScopeOf(connection),
            () => undefined,
         );
      // The schemas destinations write into, which model text on a managed
      // connection never reads; one that no longer resolves names none, and
      // is held to the narrowest scope above.
      const publisherSchemas = (connectionName: string) =>
         connectionOf(connectionName).then(
            (connection) => publisherSchemasOf(connection),
            () => new Set<string>(),
         );
      for (const [modelPath, sql] of authorSql) {
         lines.push(
            ...(await authorSqlRefusals(modelPath, sql, {
               managedSchemas: schemasOf,
               extractScope,
               publisherSchemas,
               warn: (warning) => warn?.(modelPath, warning),
            })),
         );
      }
      // A definition each importer compiles is refused once.
      return [...new Set(lines)].join("\n");
   }

   /** The async input of {@link formatCarriesCeilingLeaks}, prepared before a listing is judged. */
   public prepareCeilingQueries(): Promise<PreparedCeilingQueries> {
      return prepareCeilingQueries(this.models);
   }

   /** REJECTION messages for every author query that reads past the `#(carries)` of its source, one per line. */
   public formatCarriesCeilingLeaks(prepared: PreparedCeilingQueries): string {
      const { isListed } = this.gateScope();
      return carriesCeilingLeaks(prepared, isListed).join("\n");
   }

   /**
    * `judge`'s result with `listing` in force, the package's own put back
    * before it returns. `judge` must be synchronous: nothing can be served
    * under a listing that is in force only inside one synchronous step.
    */
   public underListing<T>(
      listing: Pick<ApiPackage, "explores" | "queryableSources"> | undefined,
      judge: () => T,
   ): T {
      if (!listing) return judge();
      const existing = this.packageMetadata;
      const memo = this.classificationMemo;
      this.setPackageMetadata({ ...existing, ...listing });
      try {
         return judge();
      } finally {
         this.setPackageMetadata(existing);
         this.classificationMemo = memo;
      }
   }

   /**
    * {@link joinBypasses}, memoized per models map and listing. Judged over
    * every source a request may reach, not only the surface: a hidden file's
    * sources are reachable with `includeHiddenFilesAndSources`, so a join
    * from one that bypasses a gate is the author's to see too.
    */
   private joinBypassFindings(): string[] {
      const memo = this.currentClassificationMemo();
      if (!memo.joinBypass) {
         const { isListed, includeHidden } = this.gateScope();
         memo.joinBypass = joinBypasses(this.models, isListed, includeHidden, {
            isListed: (modelPath) => modelPath.endsWith(MODEL_FILE_SUFFIX),
            includeHidden: true,
         });
      }
      return memo.joinBypass;
   }

   /**
    * The join bypasses of every published source, as `join-bypass` warnings:
    * each gate governs its own entry point, so a join from a broader one is the
    * author's choice of what that entry exposes.
    */
   public joinBypassWarnings(): ApiPackageWarning[] {
      return this.joinBypassFindings().map((message) => ({
         code: JOIN_BYPASS,
         severity: "warn" as const,
         message: isTruncatedWalkFinding(message)
            ? message
            : `${message} ${JOIN_BYPASS_NOTE}`,
      }));
   }

   /**
    * Every invalid materialization annotation, one per line, or "": the
    * package's own ({@link PackageMaterialization.formatInvalidAnnotations})
    * and a misspelled materialization route or directive. Fails the publish
    * and the load.
    */
   public formatInvalidAnnotations(): string {
      return withNameProblems(this.persistNameProblems, [
         this.mz.formatInvalidAnnotations(),
         ...this.mz.nearMissLines(),
      ]);
   }

   /**
    * The load gate's text: every invalid materialization annotation in the
    * package, one line each with its code, or "" when it is valid. The load
    * fails with it; a run over the package's files, a re-derivation and a
    * package compile read the same text off the plan they derive
    * (plan/load_gate_text.ts).
    */
   public formatLoadGateText(): string {
      return this.mz.loadGateText(this.persistNameProblems);
   }

   /**
    * One warning per non-fatal gate finding a model's load made: a gate an
    * entry point cannot express (it denies every request), or one that reads
    * no given or negates a membership test. Logged at load as well.
    */
   /**
    * One per read of a Publisher-written table by its physical name
    * (physical_table_reads.ts), on the first model that makes it: a source
    * several models import is read in each. This package's own readers,
    * which compile to its extracts' addresses as `.table()` sources, are not
    * reads by name.
    */
   private physicalTableReadWarnings(): ApiPackageWarning[] {
      const own =
         extractBinderOf(this.malloyConfig)?.ownAddresses() ??
         new Set<string>();
      const known = new Set(
         [...this.boundTableNames(), ...this.boundStorageTableNames()].map(
            (name) => (name.split(".").pop() ?? name).toLowerCase(),
         ),
      );
      const seen = new Set<string>();
      const warnings: ApiPackageWarning[] = [];
      for (const [modelPath, model] of this.models) {
         for (const read of model.physicalTableReads()) {
            if (!isPublisherTableName(read.table, known)) continue;
            if (
               read.what === "A .table() source" &&
               own.has(read.table.toLowerCase())
            ) {
               continue;
            }
            const key = `${read.connection}\u0000${read.table}\u0000${read.what}`;
            if (seen.has(key)) continue;
            seen.add(key);
            warnings.push({
               model: modelPath,
               subject: read.table,
               code: PHYSICAL_TABLE_READ_BY_NAME,
               severity: "warn",
               message: physicalTableReadMessage(read),
            });
         }
      }
      return warnings;
   }

   /** One for each use in the package's DuckDB SQL of a form a later release changes (duckdb_old_sql.ts). */
   private duckDBOldSqlWarnings(): ApiPackageWarning[] {
      const memo = this.currentClassificationMemo();
      memo.duckDBOldSql ??= duckDBOldSqlWarnings(
         Array.from(this.models, ([modelPath, model]) => [
            modelPath,
            model.duckDBOldSqlUses(),
         ]),
      );
      return memo.duckDBOldSql;
   }

   /**
    * The input contract's package-level warnings (`load-contract-large`,
    * docs/inputs.md Appendix A): on the publish and dry-run answers, which
    * capture the contract, and on every load that checks it; and the tables
    * whose types it does not hold, on the publish that could not read them
    * and on each later load that tries again and cannot.
    */
   private inputContractWarnings(): ApiPackageWarning[] {
      const warnings = this.inputFindings
         .filter((f) => f.scope === "package")
         .map(
            (f): ApiPackageWarning => ({
               code: f.code,
               severity: "warn",
               message: f.message,
            }),
         );
      if (this.upstreamTypesUnread.length > 0) {
         warnings.push({
            code: UPSTREAM_TYPES_UNREAD,
            severity: "warn",
            message: upstreamTypesUnreadMessage(this.upstreamTypesUnread),
         });
      }
      return [...warnings, ...this.uncheckedExtractWarnings()];
   }

   /**
    * `load-extract-unchecked` for each extract that reads a table the
    * version's contract does not hold: a build of it stops, or, under a
    * contract captured before 0.30.1 or that could not store the table, runs
    * unchecked.
    */
   private uncheckedExtractWarnings(): ApiPackageWarning[] {
      const contract = this.inputs?.contract;
      if (!contract) return [];
      const outcome =
         contract.holdsExtractInputs && inputCheckMode() === "enforce"
            ? "Its builds are refused, and the copy it has keeps answering."
            : "Its builds run without that check.";
      const warning = (name: string, message: string): ApiPackageWarning => ({
         subject: name,
         code: EXTRACT_UNCHECKED,
         severity: "warn",
         message,
      });
      const unread = new Set(this.uncheckedExtracts);
      const unstorable = new Map<string, InputName>();
      for (const planned of this.mz.extractPlanSoFar()) {
         const name = planned.sourceName ?? planned.queryName;
         const read = planned.inputs && this.uncheckedRead(planned);
         if (read === "unread") unread.add(name);
         else if (read) {
            unread.delete(name);
            unstorable.set(name, read);
         }
      }
      return [
         ...[...unread].map((name) => {
            const { message, why } = findingWording(EXTRACT_UNCHECKED, name);
            return warning(name, `${message} ${outcome} ${why}`);
         }),
         ...[...unstorable].map(([name, read]) =>
            warning(
               name,
               `The extract "${name}" reads "${redactSecrets(read.handle)}" on connection "${redactSecrets(read.connectionName)}", which has a column whose type an input contract cannot store. ` +
                  "Its builds run without the check of that input, so a change to its columns would go unseen. " +
                  (this.uncheckedExtracts.includes(name)
                     ? "Its query could not be compiled when this version was loaded, so its other inputs were not checked either. "
                     : "") +
                  "Publishing the package again does not change this: read the table through a view or a `.sql()` source that leaves the column out or casts it to a plain type.",
            ),
         ),
      ];
   }

   private gateLoadWarnings(): ApiPackageWarning[] {
      // A source several models import is checked in each; it is reported
      // once, on the first model that found it.
      const seen = new Set<string>();
      const warnings: ApiPackageWarning[] = [];
      for (const [modelPath, model] of this.models) {
         for (const w of model.gateLoadWarnings()) {
            const key = `${w.code}\u0000${w.sourceName}\u0000${w.message}`;
            if (seen.has(key)) continue;
            seen.add(key);
            warnings.push({
               model: modelPath,
               subject: w.sourceName,
               code: w.code,
               severity: "warn",
               message: w.message,
            });
         }
      }
      return warnings;
   }

   /**
    * The coded `#@` annotation findings this package carries, as the warnings
    * clients see, for the findings metric: derived from the warnings so the
    * codes are declared once, where each warning is made.
    */
   public annotationFindingWarnings(): ApiPackageWarning[] {
      return [
         ...this.mz.annotationFindingWarnings(),
         ...this.mz.findingRefusalWarnings(),
         ...this.annotationNearMissWarnings(),
         // The incremental declaration's own advisory is about the annotation;
         // the shared-address one is about the SQL, so it is not counted.
         ...this.mz
            .incrementalPolicyAdvisories()
            .filter((w) => w.code === INCREMENTAL_NO_MERGE_KEY_CODE),
      ].filter((warning) => warning.code !== undefined);
   }

   /**
    * Annotations the package's model files wrote that do nothing: a near miss
    * of a route Publisher owns (`annotation-near-miss`), or a prefix Malloy
    * cannot route (`annotation-malformed-route`). Warnings, never refusals; a
    * near miss of a materialization route (`materialization-near-miss`) fails
    * the load instead (see {@link formatInvalidAnnotations}). Each model
    * reports only the notes in its own file, so a shared import is reported
    * once.
    */
   public annotationNearMissWarnings(): ApiPackageWarning[] {
      return this.nearMissWarnings().filter((w) => w.severity !== "error");
   }

   private nearMissWarnings(): ApiPackageWarning[] {
      const warnings: ApiPackageWarning[] = [];
      for (const [modelPath, model] of this.models) {
         // Optional: a model a spec stands in for need not implement it.
         for (const finding of model.annotationNearMisses?.() ?? []) {
            const line = finding.at
               ? `line ${finding.at.range.start.line + 1}: `
               : "";
            warnings.push({
               model: modelPath,
               ...(finding.subject ? { subject: finding.subject } : {}),
               message: `${line}${finding.message}; ${finding.rewrite}`,
               code: finding.code,
               ...(finding.codes ? { codes: [...finding.codes] } : {}),
               severity: findingSeverity(finding),
            });
         }
      }
      return warnings;
   }

   /**
    * {@link getServeVerdicts} with each stored source's named views compiled
    * against a compile-only served copy over bindings declared from the
    * plan's output columns, before anything is built. For a dry run: it
    * compiles.
    */
   public async previewServeVerdicts(): Promise<ApiServeVerdict[]> {
      return this.mz.previewServeVerdicts();
   }

   /**
    * One message per LISTED model that exports no sources or queries, which
    * reads as broken. Advisory, not in exploreWarnings: import-only files are
    * legitimate. Unlisted models are skipped.
    */
   public emptyDiscoveryWarnings(): Array<{ model: string; message: string }> {
      const exploreSet = this.exploreSet();
      const warnings: Array<{ model: string; message: string }> = [];
      for (const [modelPath, model] of this.models) {
         if (!modelPath.endsWith(MODEL_FILE_SUFFIX)) continue;
         if (this.getReportLayout(modelPath) === "linear") continue;
         if (exploreSet && !exploreSet.has(modelPath)) continue;
         // A report exports nothing by design; it reads the surface.
         if (exploreSet && this.isServedReport(modelPath)) continue;
         if (model.hasEmptyDiscoverySurface()) {
            warnings.push({
               model: modelPath,
               message: this.surfaceIsIndexModel()
                  ? `${INDEX_MODEL_NAME} exports nothing, so nothing in this ` +
                    `package can be queried. Fix: add an export { ... } ` +
                    `naming the sources to publish.`
                  : `${modelPath} exports nothing, so nothing can be queried ` +
                    `through it. Fix: add an export { ... } naming the ` +
                    `sources to publish, or remove it from "explores".`,
            });
         }
      }
      return warnings;
   }

   /**
    * One message when every model on the surface failed to compile: the surface
    * then exports nothing and the boundary refuses every model with a 404,
    * including ones that compiled. Only reachable through {@link reloadAllModels}
    * called directly (materialization / rebind); a first load fails outright and
    * a normal reload keeps the last good model and reports it stale.
    *
    * Never a fallback to uncurated: falling open on a typo would expose what the
    * author curated away. This only explains the refusal.
    */
   public brokenSurfaceWarnings(): Array<{ model: string; message: string }> {
      const exploreSet = this.exploreSet();
      if (!exploreSet || exploreSet.size === 0) return [];
      const surface = Array.from(this.models.entries()).filter(
         ([modelPath]) =>
            modelPath.endsWith(MODEL_FILE_SUFFIX) &&
            exploreSet.has(modelPath) &&
            !this.isServedReport(modelPath),
      );
      if (surface.length === 0) return [];
      // Only when NOTHING on the surface compiled; otherwise a surface remains.
      if (!surface.every(([, model]) => !!model.getCompilationError())) {
         return [];
      }
      // Off-surface models that compiled fine: refused for someone else's typo.
      const collateral = Array.from(this.models.entries()).filter(
         ([modelPath, model]) =>
            modelPath.endsWith(MODEL_FILE_SUFFIX) &&
            !exploreSet.has(modelPath) &&
            !this.isServedReport(modelPath) &&
            !model.getCompilationError(),
      ).length;
      // ONE message, however many files the surface spans.
      const [firstPath] = surface[0];
      const subject =
         surface.length === 1
            ? `Model "${firstPath}" is this package's whole discovery surface ` +
              `and failed to compile`
            : `Every model on this package's discovery surface ` +
              `(${surface.map(([p]) => `"${p}"`).join(", ")}) failed to ` +
              `compile`;
      return [
         {
            model: firstPath,
            message:
               `${subject}, so the package exposes nothing: every model in ` +
               `it, including the ${collateral} that compiled, is now refused ` +
               `by name with a 404 that reads as "does not exist". Fix the ` +
               `compile error${surface.length === 1 ? "" : "s"} to restore ` +
               `them -- ` +
               surface
                  .map(
                     ([modelPath, model]) =>
                        `${modelPath}: ` +
                        `${model.getCompilationError()?.message ?? "unknown error"}`,
                  )
                  .join("; "),
         },
      ];
   }

   /** Log {@link emptyDiscoveryWarnings}; shared by load and reload. */
   private logEmptyDiscoveryWarnings(): void {
      for (const warning of this.brokenSurfaceWarnings()) {
         logger.warn(
            `Package ${this.packageName} has a broken discovery surface`,
            {
               packageName: this.packageName,
               detail: warning.message,
            },
         );
      }
      for (const warning of this.emptyDiscoveryWarnings()) {
         logger.warn(`Package ${this.packageName} has a blank-looking model`, {
            packageName: this.packageName,
            detail: warning.message,
         });
      }
   }

   /**
    * The package's data files, each with its columns and row count. A raw
    * file may back a gated source, and its count is read with no model, so
    * no gate (rule K-1): it is withheld from every file when any model of
    * the package carries a gate, or cannot say whether it does.
    */
   public listDatabases(): ApiDatabase[] {
      if (!this.anyModelMayGate()) return this.databases;
      return this.databases.map((database) => {
         if (!database.info) return database;
         const { rowCount: _withheld, ...info } = database.info;
         return { ...database, info };
      });
   }

   /**
    * Whether any model carries a gate; true when one cannot say (fail
    * closed), a model that did not compile among them: its gates are unread.
    */
   private anyModelMayGate(): boolean {
      for (const model of this.models.values()) {
         try {
            if (model.getCompilationError() !== undefined) return true;
            if (model.governance().declaresAnyGate()) return true;
         } catch {
            return true;
         }
      }
      return false;
   }

   public getModel(modelPath: string): Model | undefined {
      return this.models.get(modelPath);
   }

   /**
    * Authorization evaluator for /compile. Prefer the target's cached Model;
    * a new model path has none, so fall back to any package Model solely to
    * evaluate gates carried by the compiled runnable's own ModelDef.
    */
   public getCompileAuthorizationModel(modelPath: string): {
      model: Model | undefined;
      exact: boolean;
   } {
      const exact = this.models.get(modelPath);
      return exact
         ? { model: exact, exact: true }
         : { model: this.models.values().next().value, exact: false };
   }

   public async getMalloyConnection(
      connectionName: string,
   ): Promise<Connection> {
      return this.malloyConfig.connections.lookupConnection(connectionName);
   }

   /**
    * Whether a rebind of the manifest `key` names may skip its reads and its
    * commit (`BindingLifecycle.manifestRebindUnchanged`).
    */
   public manifestRebindUnchanged(key: string): boolean {
      return this.mz.binding.manifestRebindUnchanged(key);
   }

   /**
    * See {@link BuildPlanPackage.readTargetContainers}. None is read for a
    * version loaded with its contract: they were read when it was published.
    */
   public async readTargetContainers(
      containers: TargetContainer[],
   ): Promise<TargetContainerReadings> {
      if (this.getInputContract() && !this.capturedContract) return {};
      return readTargetContainers({
         containers,
         connection: (name) =>
            catalogConnection(this.getMalloyConnection(name)),
      });
   }

   /** See {@link BuildPlanPackage.readUpstreamSchemas}. */
   public async readUpstreamSchemas(
      tables: UpstreamTable[],
      use: "load" | "run",
   ): Promise<UpstreamSchemaReadings> {
      // Publisher's own catalog reads, on the connection the tables are
      // built and read on (see catalogConnection).
      const connection = (name: string) =>
         catalogConnection(this.getMalloyConnection(name));
      const extractBound = async (name: string) =>
         isExtractBound(await this.getMalloyConnection(name));
      if (use === "load") {
         // What the version's contract holds is never read again.
         return readingsThroughContract(
            this.inputs?.contract,
            tables,
            (missing) =>
               readUpstreamSchemas({
                  tables: missing,
                  connection,
                  refresh: this.refreshesUpstreamSchemas,
                  extractBound,
                  packageName: this.packageName,
               }),
         );
      }
      // A run addresses each source as the plan in force does: its load's
      // readings, and a reading only of a table that plan did not read.
      const known = {
         ...this.mz.plan.upstreamSchemas,
         ...this.inputs?.contract?.upstreamSchemas,
      };
      const unknown = tables.filter((t) => !(upstreamTableKey(t) in known));
      const read = unknown.length
         ? await readUpstreamSchemas({
              tables: unknown,
              connection,
              refresh: false,
              extractBound,
              packageName: this.packageName,
           })
         : {};
      return Object.fromEntries(
         tables.map((t) => {
            const key = upstreamTableKey(t);
            return [key, known[key] ?? read[key]];
         }),
      );
   }

   /** What `tables` hold now: no earlier reading answers, and none is replaced. */
   private readUpstreamSchemasNow(
      tables: UpstreamTable[],
   ): Promise<UpstreamSchemaReadings> {
      return readUpstreamSchemas({
         tables,
         connection: (name) =>
            catalogConnection(this.getMalloyConnection(name)),
         refresh: true,
         keepLastOnFailure: false,
         recordReading: false,
         extractBound: async (name) =>
            isExtractBound(await this.getMalloyConnection(name)),
         packageName: this.packageName,
      });
   }

   /** See {@link MaterializationPackage.readLiveUpstreamTypes}. */
   public readLiveUpstreamTypes(planned: PlannedReads): Promise<UpstreamTypes> {
      return readLiveUpstreamTypes({
         planned,
         connection: (name) =>
            catalogConnection(this.getMalloyConnection(name)),
         extractBound: async (name) =>
            isExtractBound(await this.getMalloyConnection(name)),
         packageName: this.packageName,
      });
   }

   /**
    * Quote each manifest table path for its connection's dialect, mirroring how
    * the builder CREATEs it: Malloy pastes `tableName` into `FROM` verbatim, so
    * on a case-folding engine the case-preserved name is reachable only quoted.
    * A name written as SQL is parsed and re-quoted. An entry with no
    * `connectionName` is quoted for its plan source's connection. An entry
    * with no connection either way, an unresolvable one, or a name the
    * dialect cannot read or quote is left out (logged at ERROR, that entry
    * alone), so its source answers live: no name is inlined as given.
    */
   private async quoteBoundTableNames(
      entries: FreshnessManifest,
   ): Promise<FreshnessManifest> {
      const declined = new Map<string, string>();
      const quoted = await Package.quoteTableNames(
         this.packageName,
         (connectionName) => this.getMalloyConnection(connectionName),
         entries,
         // Stored entries alone: the names quoted here are the stored
         // tables'; an extract's readers name their generation themselves.
         Package.planConnectionsOf(this.getBuildPlan({ mechanism: "stored" })),
         this.mz.plan.withheldKeys,
         await digestSharedConnections(this.malloyConfig),
         declined,
      );
      this.quoteDeclines.set(quoted, declined);
      return quoted;
   }

   /**
    * The entries each quoting left out ({@link quoteBoundTableNames}), by
    * the quoted manifest it made: a bind of that manifest, taken as given,
    * reports them `load-table-entry-declined`.
    */
   private readonly quoteDeclines = new WeakMap<
      FreshnessManifest,
      ReadonlyMap<string, string>
   >();

   /** The planned sources' connections, by content address. */
   private static planConnectionsOf(
      plan: BuildPlan | null | undefined,
   ): Map<string, Set<string>> {
      return connectionsByAddress(Object.values(plan?.sources ?? {}));
   }

   /** {@link quoteBoundTableNames} for a package not constructed yet. */
   private static async quoteTableNames(
      packageName: string,
      lookupConnection: (connectionName: string) => Promise<Connection>,
      entries: FreshnessManifest,
      planConnections: ReadonlyMap<string, ReadonlySet<string>> = new Map(),
      /** Keys sources on two connections share (`withheldKeysOf`). */
      withheld: ReadonlySet<string> = new Set(),
      /** Connections that may share a digest (connection_digest_peers.ts). */
      digestShared: DigestPeers = ALL_PEERS,
      /** Filled with each entry left out, by address, with its reason code. */
      declined?: Map<string, string>,
   ): Promise<FreshnessManifest> {
      const out: FreshnessManifest = {};
      for (const [sourceEntityId, entry] of Object.entries(entries)) {
         const planned = planConnections.get(sourceEntityId);
         // The entry's own connection, else its plan source's, as the
         // column read finds it (readDatabaseColumns).
         const connectionName =
            entry.connectionName ??
            (planned?.size === 1 ? [...planned][0] : undefined);
         // Never inlined as given: a name with no dialect to quote it in, or
         // one its dialect cannot read or quote, is not bound, and its
         // source answers live.
         const leaveOut = (
            reason:
               | "connection_mismatch"
               | "address_moved"
               | "connection_unresolved"
               | "unquotable_name",
            problem: string,
            error?: string,
         ) => {
            declined?.set(sourceEntityId, reason);
            recordManifestBindDegraded();
            logger.error(
               `Manifest entry '${sourceEntityId}' ${problem}, so it is not ` +
                  `bound and its source answers live.`,
               {
                  packageName,
                  sourceEntityId,
                  ...(connectionName ? { connectionName } : {}),
                  ...(error ? { error } : {}),
               },
            );
         };
         // Built on another connection than its address's planned sources
         // are on, or at an address sources on two connections share: no
         // source here may read it, and Malloy would substitute it by its key
         // alone. Every manifest a package compiles or serves over is quoted
         // here first, so none holds it.
         // With no planned source at its address (no plan, or none there),
         // nothing says which connection built it: one whose digest another
         // configured connection may share is never trusted.
         const mismatch = withheld.has(sourceEntityId)
            ? "sources on more than one connection share its content address"
            : planned
              ? connectionMismatch(entry.connectionName, planned, {
                   digestShared,
                })
              : entry.connectionName !== undefined &&
                  digestShared.has(entry.connectionName)
                ? "no planned source is at its address, and another " +
                  "configured connection may share its connection's digest"
                : undefined;
         if (mismatch !== undefined) {
            recordSourceDeclined("connection_mismatch");
            leaveOut(
               "connection_mismatch",
               `is not this package's table: ${mismatch}`,
            );
            continue;
         }
         // Built for another definition than the one at its key (a host
         // filed the pre-edit table under the source's new address): Malloy
         // would substitute it by its key alone, and a `#@ persist` leg read
         // its old rows as current. Every manifest a package compiles or
         // serves over is quoted here first, so none holds it.
         const moved = addressMoved(sourceEntityId, entry);
         if (moved !== undefined) {
            recordSourceDeclined("address_moved");
            leaveOut("address_moved", `is not this package's table: ${moved}`);
            continue;
         }
         if (!connectionName) {
            leaveOut(
               "connection_unresolved",
               "names no connection, and the build plan has no source at its " +
                  "address to name one, so no dialect quotes its table. Fix: " +
                  "rebuild the manifest, which records each entry's connection",
            );
            continue;
         }
         let connection: Connection;
         try {
            connection = await lookupConnection(connectionName);
         } catch (err) {
            leaveOut(
               "connection_unresolved",
               `names connection '${connectionName}', which this package ` +
                  `cannot resolve. Fix: ensure a connection named ` +
                  `'${connectionName}' exists in this package's config, or ` +
                  `rebuild the manifest against the current config`,
               err instanceof Error ? err.message : String(err),
            );
            continue;
         }
         let tableName: string;
         try {
            tableName = TablePath.renderManifest(
               entry.tableName,
               connection.dialectName,
            );
         } catch (err) {
            if (!(err instanceof UnquotableIdentifierError)) throw err;
            leaveOut(
               "unquotable_name",
               "names a table its connection's dialect cannot read or quote. " +
                  "Fix: rebuild the manifest, or correct the entry's table name",
               err.message,
            );
            continue;
         }
         out[sourceEntityId] = { ...entry, tableName };
      }
      return out;
   }

   /**
    * Close this package's own connections (its DuckDB sandbox), freeing the
    * sandbox's native database once its last query settles
    * (duckdb_hard_close.ts). The environment's connections are not the
    * package's and stay open.
    */
   public releaseConnections(): Promise<void> {
      this.released = true;
      this.endInputCheckWait();
      this.mz.binding.dispose();
      return closeMalloyConfig(this.malloyConfig);
   }

   public getMalloyConfig(): MalloyConfig {
      return this.malloyConfig;
   }

   /** See {@link BuildPlanPackage.getCompileConfig}. */
   public getCompileConfig(): MalloyConfig {
      const contract = this.getInputContract();
      return contract
         ? contractConfig(this.malloyConfig, contract)
         : this.malloyConfig;
   }

   /** See {@link BuildPlanPackage.boundTableContract}. */
   public readonly boundTableContract: BoundTableContract = (sourceID) =>
      this.mz.boundTables().boundTableContract(sourceID);

   public getPackagePath(): string {
      return this.packagePath;
   }

   public getModelPaths(): string[] {
      return Array.from(this.models.keys());
   }

   /**
    * Recompile every model against a new build manifest, in the worker pool so
    * a large package cannot block the liveness probe. A failed model is kept as
    * a placeholder rather than aborting; pool failures propagate as
    * `ServiceUnavailableError` for the caller to retry.
    *
    * Installs like {@link loadViaWorker} with two deliberate differences:
    * the build plan, the load gates and the entities are a load's alone (a
    * reload keeps the ones the package loaded with), and a reload re-applies
    * serve routing to the new models, which a fresh package has none of yet.
    * Since the gates are a
    * load's alone, it installs only a recompile of the text they passed
    * ({@link readsGatedText}): when the files changed since, it binds the
    * manifest over the models that serve and returns false.
    */
   public async reloadAllModels(
      entries: FreshnessManifest,
      options: ReloadAllModelsOptions = {},
   ): Promise<boolean> {
      // A load of its own, under its own deadline, unless it runs inside a
      // load (a bind before that load commits), whose deadline bounds it and
      // which commits it.
      const ownLoad = packageLoadSignal() === undefined;
      // A rebind that compiles nothing dispatches no worker job, so no
      // worker would start its clock: it counts from its own start.
      const rebindOnly =
         options.ifChanged === true &&
         this.isCompiledFor(Package.compileKeyOf(entries));
      return withPackageLoadDeadline(
         this.packageName,
         () => this.reloadAllModelsBounded(entries, options, ownLoad),
         rebindOnly ? { startedAt: performance.now() } : {},
      );
   }

   /** {@link reloadAllModels} under its deadline; `ownLoad`: it commits it. */
   private async reloadAllModelsBounded(
      entries: FreshnessManifest,
      options: ReloadAllModelsOptions,
      ownLoad: boolean,
   ): Promise<boolean> {
      const commit = () => {
         // The compile is done: what follows is the bind's commit.
         options.onCommit?.();
         return ownLoad ? commitLoad() : throwIfLoadAborted();
      };
      const requested = JSON.stringify(entries);
      const compiledFor = Package.compileKeyOf(entries);
      if (options.ifChanged && this.isCompiledFor(compiledFor)) {
         const last = this.reloadedFor!;
         // Unchanged, but a table the last bind could not read answers live
         // until one reads it: bind again, which reads it again.
         if (
            last.bound === requested &&
            !this.mz.binding.hasUnreadDatabaseTables()
         ) {
            logger.debug(
               "Skipped reloading models: the manifest is unchanged",
               {
                  packageName: this.packageName,
               },
            );
            // The database tier stands; the extract tier still binds.
            if (options.extracts !== undefined) {
               commit();
               await this.mz.bindCompiled({ extracts: options.extracts });
            }
            return false;
         }
         // The same tables, with other freshness or schemas (or not bound
         // yet, after a load that compiled against them): what a compile
         // reads is unchanged, so only the bind moves.
         const quoted =
            last.quotedFrom === requested
               ? last.quoted
               : await this.quoteBoundTableNames(entries);
         // Each table's columns as its warehouse holds them now.
         const observed = await this.mz.binding.readDatabaseColumns(quoted);
         if (options.refuseTransientlyUnread) {
            refuseTransientlyUnread(observed, options.refuseTransientlyUnread);
         }
         // A rebind cancelled by now binds nothing.
         commit();
         await this.mz.bindCompiled({
            database: quoted,
            databaseAsGiven: true,
            observed,
            ...extractsOf(options),
            // The first bind over a load's models publishes to them, as the
            // reload it stands in for would have.
            ...(last.bound === undefined ? { models: "installed" } : {}),
         });
         this.reloadedFor = this.reloadKey(compiledFor, requested, {
            from: requested,
            quoted,
         });
         logger.debug("Rebound the manifest without recompiling the models", {
            packageName: this.packageName,
         });
         return false;
      }
      // Quote BEFORE any projection: everything downstream reads these entries.
      enterLoadPhase("reading the bound tables");
      entries = await this.quoteBoundTableNames(entries);
      // Each table's columns as its warehouse holds them now, read once for
      // this bind (one schema read per table), before the models move.
      const observed = await this.mz.binding.readDatabaseColumns(entries);
      if (options.refuseTransientlyUnread) {
         refuseTransientlyUnread(observed, options.refuseTransientlyUnread);
      }
      // As Malloy reads it: each entry also under its compiler key.
      const buildManifest = underCompilerKeys(
         {
            entries: withoutWithheldKeys(
               toTableNameManifest(entries),
               this.mz.plan.withheldKeys,
            ),
         },
         this.mz.plan.compilerKeys,
      ).entries;
      const modelPaths = Array.from(this.models.keys());
      logger.info("Reloading all models with build manifest", {
         packageName: this.packageName,
         modelCount: modelPaths.length,
         manifestEntryCount: Object.keys(buildManifest).length,
      });

      let outcome: Awaited<ReturnType<typeof loadOutcomeOrThrow>>;
      try {
         outcome = await loadOutcomeOrThrow(
            getPackageLoadPool().loadPackage({
               upstreamSchemas: readUpstreamSchemas,
               packagePath: this.packagePath,
               packageName: this.packageName,
               environmentName: this.environmentName,
               malloyConfig: this.malloyConfig,
               defaultConnectionName: "duckdb",
               buildManifest,
               readWorkflows: { bundledSkillNames: BUNDLED_SKILL_NAMES },
               adoptExtracts: true,
               // A published version compiles against its contract on a
               // bind as on a load; its inputs are checked once the
               // new models serve (docs/inputs.md, §4, "After each load").
               ...(this.getVersionId() !== undefined && this.inputs?.contract
                  ? { inputs: { contract: this.inputs.contract } }
                  : {}),
            }),
         );
      } catch (error) {
         // Only a busy database or a DuckDB refusal keeps the models; any other 503 (a failed worker pool) is the caller's to retry.
         if (
            (error instanceof DatabaseBusyError || isDuckDBRefusal(error)) &&
            (await this.keepModelsThroughRefusedReload(
               error,
               entries,
               observed,
               commit,
               options.extracts,
            ))
         ) {
            return false;
         }
         throw error;
      }

      enterLoadPhase("hydrating the compiled models");
      assertOutcomeStagesAvailable(outcome);
      assertServingIdentityShipped(outcome);
      if (!this.readsGatedText(outcome)) {
         commit();
         await this.bindOverGatedModels(entries, observed, options.extracts);
         return false;
      }

      // The new models' own policy, undecided until they are installed below.
      const nextModelPolicy = new PackageModelPolicy();
      const { models: nextModels, renderTagWarnings } =
         await Package.hydrateWorkerModels(
            outcome,
            {
               packageName: this.packageName,
               packagePath: this.packagePath,
               malloyConfig: this.malloyConfig,
               buildManifest,
               modelPolicy: nextModelPolicy,
            },
            "placeholder",
         );
      // A file that compiled before and does not now (most often a table it
      // reads directly was dropped) keeps its last good model, as a failed
      // package reload keeps the package: one table must not take every
      // source in the file to a 424. Its sources keep serving their stored
      // tables within their bound, even when their upstream changed
      // (docs/inputs.md, §5).
      const kept = this.keepLastGoodModels(nextModels, outcome.fileDigests);
      // Discover before installing, then install models and reports in one
      // synchronous step: a query must never see one without the other.
      enterLoadPhase("discovering reports");
      const discoveryStarted = performance.now();
      const discovery = await this.discoverReportsIn(nextModels, "reload");
      const discoveryMs = performance.now() - discoveryStarted;
      // Nothing has changed yet: a cancelled reload stops here, and one that
      // passes installs.
      commit();
      // The new models are installed at the instant the bind's commit swaps
      // in the tables they compiled over, both tiers with them: until then
      // the models before serve the tables before, and a commit that fails
      // installs nothing. The extract binding the new models compiled under
      // serves with them, and only with them: a reload stopped before here,
      // or one that binds over the models served (bindOverGatedModels),
      // keeps the binding the served models were compiled under.
      const install = () => {
         // The extract binding the new models compiled under serves with them,
         // and only with them: a reload stopped before here, or one that binds
         // over the models served (bindOverGatedModels), keeps the binding the
         // served models were compiled under.
         adoptOutcomeExtracts(outcome);
         this.models = nextModels;
         // A kept model was hydrated under the policy being replaced.
         this.modelPolicy.handOffTo(nextModelPolicy);
         this.modelPolicy = nextModelPolicy;
         this.recompileFailedWarnings = kept.map(recompileFailedWarning);
         // A kept model keeps the digests of the compile it came from.
         const compiledFrom = this.compiledFromOf(
            nextModels,
            outcome.fileDigests,
         );
         for (const { modelPath } of kept) {
            const prior = this.compiledFrom.get(modelPath);
            if (prior) compiledFrom.set(modelPath, prior);
         }
         this.compiledFrom = compiledFrom;
         this.keptModelStaleness =
            kept.length > 0
               ? {
                    message: this.recompileFailedWarnings
                       .map((w) => w.message)
                       .join(" "),
                    failedAt: new Date().toISOString(),
                 }
               : undefined;
         // Moves the identity as soon as the new models are installed.
         this.adoptOutcomeMetadata(outcome);
         // The new models start from what the last check found; their own
         // starts once they serve.
         this.inputsCheckedNow = false;
         if (this.inputs?.contract) {
            this.inputReads = outcome.inputs?.reads ?? [];
            this.uncheckedExtracts = outcome.inputs?.uncheckedExtracts ?? [];
            this.standingFindings = [
               // A model file still refused (kept by keepLastGoodModels)
               // keeps its finding.
               ...[...this.models.values()].flatMap((m) => {
                  const error = m.getCompilationError();
                  return error instanceof ModelRefusedError
                     ? [error.finding]
                     : [];
               }),
               // The inputs the contract left out still compile live.
               ...(this.skippedInputsFinding
                  ? [this.skippedInputsFinding]
                  : []),
            ];
            this.installInputFindings(
               undefined,
               new Date(),
               this.inputVerdicts,
            );
         }
         // A version's binding is serving state on its registry row, which a
         // reload keeps; its publisher.json is immutable content. Only a package
         // with no versions keeps its `manifestLocation` in publisher.json.
         if (this.getVersionId() === undefined) {
            this.packageMetadata.manifestLocation =
               outcome.packageMetadata.manifestLocation ?? null;
            // One that says nothing leaves the last one's, already recorded.
            this.compile =
               recompileResult(outcome, this.exploresDeclared()) ??
               this.compile;
         }
         this.applyDiscoveryPolicyToModels();
         this.applySiblingModelResolverToModels();
         this.applyInputRefusalsToModels();
         // Applies the query boundary too, against the refreshed explore set.
         this.installReports(discovery);
         // New models read the snapshot through their new policy.
         this.mz.wireServingResolvers();
      };
      // Their served copies compile over the new tables before the swap.
      this.mz.wireServingResolvers(nextModelPolicy);
      await this.mz.bindCompiled({
         database: entries,
         databaseAsGiven: true,
         observed,
         ...extractsOf(options),
         models: "installed",
         staged: { models: nextModels, install },
      });
      this.inputReadsReplaced?.();
      this.reloadedFor = this.reloadKey(compiledFor, requested, {
         from: requested,
         quoted: entries,
      });
      // Read against the reports installed above.
      this.renderTagWarnings =
         this.surfacedRenderTagWarnings(renderTagWarnings);
      // After installReports: the tile lint asks the refreshed boundary.
      const lintStarted = performance.now();
      await this.relintReports({ textLint: true });
      this.reportDiscovered(
         "reload",
         discovery,
         discoveryMs + performance.now() - lintStarted,
      );
      warnInvalidExplores(this);
      this.logEmptyDiscoveryWarnings();
      return true;
   }

   /**
    * Whether `outcome`, a reload's recompile, read exactly what the load's
    * gates passed ({@link gatedDigests}), under the listing they judged: every
    * file the same text, no model or notebook added or removed, and the same
    * `explores` and `queryableSources`. Only then is installing it a rebind
    * of the content that serves now; anything else is new content, which only
    * a load installs, through its gates.
    */
   private readsGatedText(outcome: LoadPackageOutcome): boolean {
      const gated = this.gatedDigests;
      const read = Package.readDigestsOf(outcome);
      if (!gated || !read) return false;
      const files = Object.keys(read);
      if (
         files.length !== Object.keys(gated).length ||
         files.some((file) => gated[file] !== read[file])
      ) {
         return false;
      }
      const listing = (m: Pick<ApiPackage, "explores" | "queryableSources">) =>
         JSON.stringify([m.explores ?? null, m.queryableSources ?? "declared"]);
      return listing(outcome.packageMetadata) === listing(this.packageMetadata);
   }

   /** Every file and notebook `outcome` read, by URL, or undefined when it reports none. */
   private static readDigestsOf(
      outcome: LoadPackageOutcome,
   ): Readonly<Record<string, string>> | undefined {
      if (!outcome.fileDigests || !outcome.notebookDigests) return undefined;
      return { ...outcome.notebookDigests, ...outcome.fileDigests };
   }

   /**
    * A reload found the package's files changed since its load passed the
    * gates: keep serving the models that load installed, and bind `entries`
    * over them, as a reload refused for a busy database binds them
    * ({@link keepModelsThroughRefusedReload}). The changed files serve once
    * a reload of the package loads them through the gates.
    */
   private async bindOverGatedModels(
      entries: FreshnessManifest,
      observed: Awaited<
         ReturnType<PackageMaterialization["binding"]["readDatabaseColumns"]>
      >,
      extracts: Record<string, ManifestEntry> | undefined,
   ): Promise<void> {
      logger.warn(
         "The package's files changed since it loaded; binding the manifest to the models that load checked until the package is reloaded",
         { packageName: this.packageName },
      );
      await this.mz.bindCompiled({
         database: entries,
         databaseAsGiven: true,
         observed,
         ...(extracts !== undefined ? { extracts } : {}),
         models: "installed",
      });
   }

   /**
    * A reload the database (busy) or its DuckDB instance (being replaced or
    * lost) refused compiled nothing, but this package serves: a lookup has
    * already waited out a replacement before refusing, so the caller's own
    * retries would only take the version out of service. Keep serving its
    * models, as a reload whose every file failed
    * to compile keeps them ({@link keepLastGoodModels}). Each model that
    * compiled is kept, with `error` as its compile error; its sources keep
    * serving their stored tables within their bound; and `entries` are bound, so no
    * stored table the new manifest leaves out (one being rebuilt, say) is
    * read. The package reports itself stale until a reload compiles.
    *
    * Only when no file a kept model read changed on disk since it compiled:
    * an author's edit is never served from the model before it. Returns
    * false, keeping nothing, otherwise or when no model compiled; the
    * caller then answers the refusal as a load would.
    */
   private async keepModelsThroughRefusedReload(
      error: LoadRefusal,
      entries: FreshnessManifest,
      observed: Awaited<
         ReturnType<PackageMaterialization["binding"]["readDatabaseColumns"]>
      >,
      /** The reload's commit check: throws, changing nothing more, when it was cancelled. */
      commit: () => void,
      extracts: Record<string, ManifestEntry> | undefined,
   ): Promise<boolean> {
      const compiled = [...this.models].filter(
         ([modelPath, model]) =>
            !model.getCompilationError() && this.compiledFrom.has(modelPath),
      );
      if (compiled.length === 0) return false;
      for (const [modelPath] of compiled) {
         for (const [url, digest] of this.compiledFrom.get(modelPath)!) {
            const text = await fs
               .readFile(new URL(url), "utf8")
               .catch(() => undefined);
            if (text === undefined || sha256Hex(text) !== digest) {
               return false;
            }
         }
      }
      const kept: KeptModel[] = compiled.map(([modelPath, model]) => ({
         modelPath,
         error: error.message,
         sources: (model.getSources() ?? [])
            .map((s) => s.name)
            .filter((name): name is string => typeof name === "string")
            .sort(),
      }));
      logger.warn(
         "A reload was refused; serving the models compiled before it",
         {
            packageName: this.packageName,
            modelCount: kept.length,
            refusal: error.kind,
         },
      );
      // A reload cancelled by now keeps nothing and binds nothing.
      commit();
      if (this.getVersionId() === undefined) {
         this.compile = { result: "unread", finishedAt: new Date() };
      }
      this.recompileFailedWarnings = kept.map(recompileFailedWarning);
      this.keptModelStaleness = {
         message: this.recompileFailedWarnings.map((w) => w.message).join(" "),
         failedAt: new Date().toISOString(),
      };
      await this.mz.bindCompiled({
         database: entries,
         databaseAsGiven: true,
         observed,
         ...(extracts !== undefined ? { extracts } : {}),
         models: "installed",
      });
      // Not compiled for these entries: the next reload compiles again.
      return true;
   }

   /**
    * Whether every file the served models were compiled from reads on disk
    * as it did then: a reload that stopped (its client gone) left nothing
    * stale to report. False for a model with no record of its files.
    */
   public async servedFilesUnchanged(): Promise<boolean> {
      // The whole tree first: a file added, removed or edited anywhere
      // (a new model, publisher.json, a skill) since this copy loaded.
      const now = await Package.treeInventory(this.packagePath);
      if (
         this.treeInventoryAtLoad === undefined ||
         now === undefined ||
         !(await this.sameServedInventory(now, this.treeInventoryAtLoad))
      ) {
         return false;
      }
      for (const modelPath of this.models.keys()) {
         const files = this.compiledFrom.get(modelPath);
         // A notebook records no compile inputs; its file, and every file it
         // reads, were compared in the tree above.
         if (!files && modelPath.endsWith(NOTEBOOK_FILE_SUFFIX)) continue;
         if (!files) return false;
         for (const [url, digest] of files) {
            const text = await fs
               .readFile(new URL(url), "utf8")
               .catch(() => undefined);
            if (text === undefined || sha256Hex(text) !== digest) {
               return false;
            }
         }
      }
      return true;
   }

   /**
    * Whether `now` lists the same files as `atLoad`, each unchanged. A file
    * whose stamp moved but whose bytes a compile recorded (a model or a file
    * it imports) is unchanged when it still hashes to that digest: a touch
    * that only moved its modification time changes nothing served. Any other
    * file whose stamp moved, or one added or removed, is a change.
    */
   private async sameServedInventory(
      now: ReadonlyMap<string, string>,
      atLoad: ReadonlyMap<string, string>,
   ): Promise<boolean> {
      if (now.size !== atLoad.size) return false;
      let digests: Map<string, string> | undefined;
      for (const [file, stamp] of atLoad) {
         const current = now.get(file);
         if (current === undefined) return false;
         if (current === stamp) continue;
         digests ??= this.compiledDigestsByPath();
         const digest = digests.get(canonicalPath(file));
         if (digest === undefined) return false;
         const text = await fs.readFile(file, "utf8").catch(() => undefined);
         if (text === undefined || sha256Hex(text) !== digest) {
            return false;
         }
      }
      return true;
   }

   /** Every compiled file's digest, by its canonical path. */
   private compiledDigestsByPath(): Map<string, string> {
      const byPath = new Map<string, string>();
      for (const files of this.compiledFrom.values()) {
         for (const [url, digest] of files) {
            try {
               byPath.set(canonicalPath(fileURLToPath(url)), digest);
            } catch {
               // Not a file URL: nothing on disk to compare.
            }
         }
      }
      return byPath;
   }

   /**
    * Every file of the package as it stands, by path, size and modification
    * time, hashed: equal for an unchanged tree. Undefined when the tree
    * cannot be listed.
    */
   private static async treeInventory(
      packagePath: string,
   ): Promise<Map<string, string> | undefined> {
      try {
         const files = await listPackageTree(packagePath, throwIfLoadAborted);
         const inventory = new Map<string, string>();
         for (const file of files) {
            // A load cancelled mid-walk stops here, not after the last stat.
            throwIfLoadAborted();
            inventory.set(file, await Package.fileStamp(file, packagePath));
         }
         throwIfLoadAborted();
         return inventory;
      } catch (error) {
         // The cancel, not an unreadable tree.
         if (packageLoadSignal()?.aborted) throw error;
         return undefined;
      }
   }

   /**
    * A file's size and modification time, as {@link treeInventory} records
    * them. A link is stamped by what it reaches inside the package, as the
    * package's walk resolves it; a link the walk refuses (out of the package,
    * or dangling) is stamped as the link itself, never its target: it serves
    * nothing, so a change outside the package is not a change to it, and it
    * must not make the whole tree unreadable.
    */
   private static async fileStamp(
      file: string,
      packagePath: string,
   ): Promise<string> {
      const entry = await fs.lstat(file);
      if (!entry.isSymbolicLink()) return `${entry.size}\t${entry.mtimeMs}`;
      const real = await confinedPackagePath(
         packagePath,
         pathToFileURL(file),
      ).catch(() => undefined);
      const target =
         real === undefined
            ? undefined
            : await fs.stat(real).catch(() => undefined);
      return target
         ? `${target.size}\t${target.mtimeMs}`
         : `link\t${entry.size}\t${entry.mtimeMs}`;
   }

   /**
    * {@link treeInventory} as this copy was loaded from, for
    * {@link servedFilesUnchanged}, moved on for a file this server wrote
    * itself and applied to this copy ({@link noteServedFileWritten}).
    */
   private treeInventoryAtLoad: Map<string, string> | undefined;

   /**
    * This server wrote `relativePath` (publisher.json, by a metadata PATCH)
    * and this copy serves what it wrote: the baseline moves for that file
    * alone, so an edit no load has served anywhere else still reads as one.
    */
   public async noteServedFileWritten(relativePath: string): Promise<void> {
      if (this.treeInventoryAtLoad === undefined) return;
      const file = path.join(this.packagePath, relativePath);
      try {
         this.treeInventoryAtLoad.set(
            file,
            await Package.fileStamp(file, this.packagePath),
         );
      } catch {
         this.treeInventoryAtLoad.delete(file);
      }
   }

   /**
    * Whether `relativePath` reads on disk as it did when this copy loaded
    * (or as {@link noteServedFileWritten} last recorded it): a write that
    * starts from anything else may carry an edit no load has served, so it
    * must not move the baseline.
    */
   public async servedFileCurrent(relativePath: string): Promise<boolean> {
      if (this.treeInventoryAtLoad === undefined) return false;
      const file = path.join(this.packagePath, relativePath);
      const stamp = await Package.fileStamp(file, this.packagePath).catch(
         () => undefined,
      );
      return stamp === this.treeInventoryAtLoad.get(file);
   }

   /** `relativePath` no longer reads as served (a rollback that failed). */
   public forgetServedFile(relativePath: string): void {
      this.treeInventoryAtLoad?.delete(
         path.join(this.packagePath, relativePath),
      );
   }

   /**
    * Put back, in `nextModels`, the last good model of each file whose
    * recompile failed although neither its text nor the text of any file it
    * imports changed since that model compiled (`digests`, what this
    * recompile read), so the failure came from outside the package, most
    * often a table dropped under it. Returns those files, with the compile
    * error and the sources the kept model declares.
    *
    * An author's edit that fails to compile is never kept: its error
    * replaces the model exactly as it did before, so a removed source stops
    * answering, a broken report is listed with its error, and a gate the
    * edit tightened is never bypassed by the model compiled before it.
    */
   private keepLastGoodModels(
      nextModels: Map<string, Model>,
      digests: Readonly<Record<string, string>> | undefined,
   ): KeptModel[] {
      const kept: KeptModel[] = [];
      for (const [modelPath, next] of nextModels) {
         const error = next.getCompilationError();
         const prior = this.models.get(modelPath);
         // A file an accepted version's load refused (MODEL_REFUSED) stays
         // refused on this copy, with its finding, whether or not it compiles
         // now: a bind derives no plan, and the one in force was derived
         // without the file. The version's next load derives one with it.
         if (prior?.getCompilationError() instanceof ModelRefusedError) {
            nextModels.set(modelPath, prior);
            continue;
         }
         if (!error || !prior || prior.getCompilationError()) continue;
         const compiledFrom = this.compiledFrom.get(modelPath);
         if (
            !compiledFrom ||
            !digests ||
            [...compiledFrom].some(([url, digest]) => digests[url] !== digest)
         ) {
            continue;
         }
         nextModels.set(modelPath, prior);
         const sources = (prior.getSources() ?? [])
            .map((s) => s.name)
            .filter((name): name is string => typeof name === "string")
            .sort();
         kept.push({ modelPath, error: error.message, sources });
         logger.warn("A model did not recompile; serving its last good model", {
            packageName: this.packageName,
            modelPath,
            error: error.message,
         });
      }
      return kept;
   }

   /**
    * For each model in `models` that compiled, the digest (from `digests`,
    * what the compile read) of its own file and of every file it imports.
    * A model with any of those unread is left out, so it is never kept.
    */
   private compiledFromOf(
      models: ReadonlyMap<string, Model>,
      digests: Readonly<Record<string, string>> | undefined,
   ): Map<string, ReadonlyMap<string, string>> {
      const compiledFrom = new Map<string, ReadonlyMap<string, string>>();
      if (!digests) return compiledFrom;
      for (const [modelPath, model] of models) {
         const modelDef = model.getModelDef();
         if (model.getCompilationError() || !modelDef) continue;
         const urls = modelReadKeys(
            pathToFileURL(path.join(this.packagePath, modelPath)).href,
            modelDef.dependencies,
         );
         const read = new Map<string, string>();
         for (const url of urls) {
            const digest = digests[url];
            if (digest === undefined) break;
            read.set(url, digest);
         }
         if (read.size === urls.length) {
            compiledFrom.set(modelPath, read);
            // What a variant compiled over this model reads, should a later
            // save fail to compile while the model keeps serving.
            recordCompiledTexts(this.packagePath, modelDef, read);
         }
      }
      return compiledFrom;
   }

   /**
    * Why this package serves a model its last {@link reloadAllModels} kept
    * from before a failed recompile (a `stale: true` load error on
    * `/status`), or undefined when it serves none.
    */
   public getKeptModelStaleness(): StaleCompileError | undefined {
      return this.keptModelStaleness;
   }

   /**
    * The part of database entries a compile reads: each table's name and
    * the connection it is quoted for (the models' build manifest is
    * `toTableNameManifest` of the quoted entries). Freshness, schemas and key
    * checks are read per query and by the bind, never by a compile.
    */
   private static compileKeyOf(entries: FreshnessManifest): string {
      return JSON.stringify(
         Object.keys(entries)
            .sort()
            .map((id) => [
               id,
               entries[id].tableName,
               entries[id].connectionName ?? null,
            ]),
      );
   }

   /**
    * What the models compile over now, against entries whose compile key is
    * `compiledFor`, last bound as `bound` (requested entries as JSON,
    * unquoted; undefined when none were), with `quoting.quoted` the entries
    * requested as `quoting.from`, quoted.
    */
   private reloadKey(
      compiledFor: string,
      bound: string | undefined,
      quoting: { from: string; quoted: FreshnessManifest },
   ): NonNullable<Package["reloadedFor"]> {
      return {
         compiledFor,
         bound,
         quotedFrom: quoting.from,
         quoted: quoting.quoted,
         models: this.models,
         database: this.mz.boundTables().boundDatabaseEntries(),
         // The served copies hold stored tables only: an extract's readers
         // are pinned per query, so its plan moving recompiles nothing.
         buildPlan: this.mz.getBuildPlan({ mechanism: "stored" }),
         connectionEdits: this.connectionEdits,
      };
   }

   /**
    * Whether the models were last compiled against entries with compile key
    * `compiledFor`, and nothing has moved since.
    */
   private isCompiledFor(compiledFor: string): boolean {
      const last = this.reloadedFor;
      if (!last) return false;
      // A plan a connection edit made stale may not hold the tables its
      // re-derivation will; recompile, as before, rather than keep them.
      if (this.mz.plan.isStale()) return false;
      // A model a reload left as a placeholder may compile now. A refused one
      // stays refused on this copy (keepLastGoodModels), so it asks for none.
      for (const model of this.models.values()) {
         const error = model.getCompilationError();
         if (error && !(error instanceof ModelRefusedError)) return false;
      }
      return (
         last.compiledFor === compiledFor &&
         last.models === this.models &&
         last.database === this.mz.boundTables().boundDatabaseEntries() &&
         last.buildPlan === this.mz.getBuildPlan({ mechanism: "stored" }) &&
         last.connectionEdits === this.connectionEdits
      );
   }

   public async getModelFileText(modelPath: string): Promise<string> {
      const model = this.getModel(modelPath);
      if (!model) {
         throw new Error(`Model not found: ${modelPath}`);
      }
      return await model.getFileText(this.packagePath);
   }

   /**
    * Whether `listModels()` lists a model: a `.malloy` file that is not a
    * report, on the surface when the package has one (or hidden too, with
    * `includeHidden`). The one answer to "is this model published", shared
    * with the lints that read only published models.
    */
   private isListedModelPath(
      modelPath: string,
      includeHidden: boolean = false,
   ): boolean {
      const exploreSet = this.exploreSet();
      if (!modelPath.endsWith(MODEL_FILE_SUFFIX)) return false;
      // A linear report is listed as a report, surface or not.
      if (this.getReportLayout(modelPath) === "linear") return false;
      // A grid report is listed as a report, even when `explores` lists it.
      if (!exploreSet) return true;
      if (this.isServedReport(modelPath)) return false;
      return includeHidden || exploreSet.has(modelPath);
   }

   public async listModels(
      options: { includeHiddenFilesAndSources?: boolean } = {},
   ): Promise<ApiModel[]> {
      // With a surface, only its models are listed; the rest still compile for
      // imports but are hidden (`includeHiddenFilesAndSources` lists them,
      // marked `isHidden`). No surface lists every model.
      const exploreSet = this.exploreSet();
      const isHidden = (modelPath: string) =>
         !!exploreSet && !exploreSet.has(modelPath);
      const values = await Promise.all(
         Array.from(this.models.keys())
            .filter((modelPath) =>
               this.isListedModelPath(
                  modelPath,
                  options.includeHiddenFilesAndSources,
               ),
            )
            .map(async (modelPath) => {
               let error: string | undefined;
               const model = this.models.get(modelPath);
               if (model?.getType() === "model") {
                  // What getModel() throws, without building (and
                  // serializing) the compiled model it would return.
                  error = model.getCompilationError()?.message;
               } else {
                  try {
                     await model?.getModel();
                  } catch (modelError) {
                     error =
                        modelError instanceof Error
                           ? modelError.message
                           : undefined;
                  }
               }
               return {
                  environmentName: this.environmentName,
                  path: modelPath,
                  packageName: this.packageName,
                  isHidden: isHidden(modelPath),
                  error,
               };
            }),
      );
      return values;
   }

   /**
    * Whether the query boundary restricts anything: a surface AND
    * `queryableSources` not `"all"`. A warning about refused queries must check
    * this, not the discovery-only `Model.hasEmptyDiscoverySurface`.
    */
   private queryBoundaryActive(): boolean {
      return queryBoundaryActive(this.packageMetadata);
   }

   /**
    * A file's text as compiled (a compile's replacement is not on disk), else
    * as saved; undefined when unreadable. Never throws.
    */
   private async readModelText(
      model: Model,
      modelPath: string,
   ): Promise<string | undefined> {
      try {
         return (
            model.getCompiledSourceText() ??
            (await readPackageURL(
               this.packagePath,
               pathToFileURL(safeJoinUnderRoot(this.packagePath, modelPath)),
            ))
         );
      } catch {
         return undefined;
      }
   }

   /**
    * The version-relative paths of the files `modelPath` imports, directly,
    * in the order it names them; empty when it imports none (or is not a
    * model here). A model read's `imports`.
    */
   public importedModelPaths(modelPath: string): string[] {
      const imports = this.models.get(modelPath)?.getModelDef()?.imports;
      if (!imports?.length) return [];
      const paths = new Set<string>();
      for (const imported of imports) {
         // Its path under the package, as a model of the package is keyed (a
         // file that did not compile included), never a path outside it.
         try {
            const relative = path.relative(
               this.packagePath,
               fileURLToPath(imported.importURL),
            );
            // Outside the package: `..` itself or `..` and a separator (a
            // file named `..notes.malloy` at the root is inside).
            if (
               relative &&
               relative !== ".." &&
               !relative.startsWith(`..${path.sep}`) &&
               !path.isAbsolute(relative)
            )
               paths.add(relative.split(path.sep).join("/"));
         } catch {
            // Not a file URL: nothing under the package to name.
         }
      }
      return [...paths];
   }

   /** Each `.malloy` / `.malloynb` in the package by the file URL an import names it with. */
   private modelPathsByImportUrl(): Map<string, string> {
      const byUrl = new Map<string, string>();
      for (const modelPath of this.models.keys()) {
         byUrl.set(
            pathToFileURL(path.join(this.packagePath, modelPath)).toString(),
            modelPath,
         );
      }
      return byUrl;
   }

   /**
    * A `.malloy` file's report tag, from its compiled facts or, lacking those,
    * its text. Never throws: an unreadable file is no report.
    */
   private async readFileReportTag(
      model: Model,
      modelPath: string,
      facts: ReportModelFacts | undefined,
   ): Promise<ReportTag> {
      try {
         if (facts) return factsReportTag(facts);
         const text = await this.readModelText(model, modelPath);
         return text === undefined
            ? { status: "none" }
            : readReportTagOfText(text);
      } catch {
         return { status: "none" };
      }
   }

   /**
    * Discover and install the package's reports, at load or as a compile's dry
    * run (which skips cell reading and the text lint, and is not counted).
    * Never throws: unreadable reports do not cost the models.
    */
   private async discoverReports(
      during: Exclude<ReportDiscoveryDuring, "reload">,
   ): Promise<{ discoveryMs: number; lintMs: number }> {
      const started = performance.now();
      const discovery = await this.discoverReportsIn(this.models, during);
      this.installReports(discovery);
      const linting = performance.now();
      await this.relintReports({ textLint: during !== "compile" });
      const finished = performance.now();
      this.reportDiscovered(during, discovery, finished - started);
      return { discoveryMs: linting - started, lintMs: finished - linting };
   }

   /** Time every discovery pass; a load or reload also counts and logs its findings. */
   private reportDiscovered(
      during: ReportDiscoveryDuring,
      discovery: ReportDiscovery,
      durationMs: number,
   ): void {
      recordReportDiscoveryDuration(during, durationMs);
      if (during === "compile") return;
      const findings = [...this.reportWarnings, ...discovery.readerWarnings];
      const summary = summarizeReportDiscovery(
         Array.from(discovery.files.values(), ({ status, report }) => ({
            status,
            layout: report?.layout,
         })),
         [
            ...findings,
            // Each refused cell counts once, listed or only named in a summary.
            ...Array.from({ length: this.malloynbCellsUnlisted }, () => ({
               code: MALLOYNB_CELL_REFUSED,
               severity: "warn",
            })),
         ],
      );
      recordReportDiscovery(summary);
      logger.info("Report discovery", {
         packageName: this.packageName,
         during,
         durationMs: Math.round(durationMs),
         ...summary,
      });
      for (const finding of findings) {
         logger.debug("Report lint finding", {
            packageName: this.packageName,
            model: finding.model,
            code: finding.code,
            severity: finding.severity,
            message: finding.message,
         });
      }
   }

   /** Installs what a load read under a new revision; it reads and hashes no file, since `assertServingIdentityShipped` has already judged the outcome. */
   private adoptOutcomeMetadata(outcome: LoadPackageOutcome): void {
      const metadata = outcome.packageMetadata;
      const { walk } = metadata.workflowsRead!;
      this.manifestFindings = metadata.manifestFindings ?? [];
      this.manifestWarnings = metadata.manifestWarnings ?? [];
      this.retrievalSettings = metadata.retrieval ?? DEFAULT_PACKAGE_RETRIEVAL;
      this.servedRevision = mintServedRevision();
      this.workflows = adoptWorkflows(this.packagePath, walk);
      this.packageSkills = advertisedSkills(this.workflows);
      this.sourceContentSha = outcome.sourceContentSha!;
      if (walk.unavailable !== undefined) {
         logger[this.dryRun ? "warn" : "error"](
            "Package workflows could not be read",
            { packageName: this.packageName, reason: walk.unavailable.reason },
         );
      }
      if (this.dryRun) return;
      for (const refusal of walk.warnings) {
         if (refusal.code === SKILL_SET_NOT_SERVED) {
            logger.warn("Skill set is not served", {
               packageName: this.packageName,
               skillSet: refusal.subject,
               code: refusal.code,
               reason: refusal.message,
            });
         }
         if (refusal.code !== WORKFLOW_NOT_SERVED) continue;
         logger.warn("Workflow is not served", {
            packageName: this.packageName,
            workflow: refusal.subject,
            code: refusal.code,
            reason: refusal.message,
         });
      }
      if (walk.skillsDirNotRead) recordSkillsDirNotRead();
      recordDeprecatedFormatUsage(this.models);
      recordDeprecatedManifestKeys(metadata.deprecatedManifestKeys);
   }

   /**
    * What every file of `models` is as a report (`docs/reports-design.md` §1),
    * keyed by path in path order. Location decides nothing, except that the
    * root `index.malloy` is the surface. Reads `models` only, never installed
    * state, so a reload can discover before swapping models in.
    */
   private async discoverReportsIn(
      models: ReadonlyMap<string, Model>,
      during: ReportDiscoveryDuring,
   ): Promise<ReportDiscovery> {
      const files = new Map<string, ReportFile>();
      // Every model, not just reports: `# drill` lives on model dimensions.
      const allFacts = new Map<string, ReportModelFacts>();
      const taggedIndexPaths: string[] = [];
      const dropped = (modelPath: string, why: string): ReportFile => {
         logger.warn(why, {
            packageName: this.packageName,
            during,
            model: modelPath,
         });
         return { status: "dropped", name: reportName(modelPath) };
      };
      for (const modelPath of Array.from(models.keys()).sort()) {
         const model = models.get(modelPath);
         if (!model) continue;

         let facts: ReportModelFacts | undefined;
         try {
            facts = await model.getCompiledReportModelFacts();
            if (facts) allFacts.set(modelPath, facts);
         } catch (err) {
            logger.warn("Reading a model's report facts failed", {
               packageName: this.packageName,
               during,
               model: modelPath,
               error: errMessage(err),
            });
         }

         if (isMalloynbPath(modelPath)) {
            if (isReportEligiblePath(modelPath)) {
               const name = reportName(modelPath);
               files.set(modelPath, {
                  status: "served",
                  name,
                  report: { path: modelPath, name, layout: "linear" },
               });
            }
            continue;
         }
         if (!modelPath.endsWith(MODEL_FILE_SUFFIX)) continue;
         const tag = await this.readFileReportTag(model, modelPath, facts);
         if (isRootIndexPath(modelPath)) {
            // The surface, never a report; a tag on it is reported and ignored.
            if (tag.status !== "none") taggedIndexPaths.push(modelPath);
            continue;
         }
         if (!isReportEligiblePath(modelPath) || tag.status === "none")
            continue;
         const name = reportName(modelPath);
         if (tag.status !== "report") {
            // A tag that makes no report: the lint says why.
            files.set(modelPath, { status: "invalid", name, facts });
            continue;
         }
         if (!facts && !model.getCompilationError()) {
            // A corrupt worker payload can produce neither; do not drop silently.
            files.set(
               modelPath,
               dropped(modelPath, "Report file produced no facts and no error"),
            );
            continue;
         }
         let manifest: (ServedReportManifest & { error?: string }) | undefined;
         try {
            manifest = facts && buildReportManifest(facts);
         } catch (err) {
            logger.warn("Report discovery failed", {
               packageName: this.packageName,
               during,
               model: modelPath,
               error: errMessage(err),
            });
            files.set(modelPath, { status: "dropped", name });
            continue;
         }
         if (facts && !manifest) {
            // A grid tag with no tiles: not served, explained by the lint.
            files.set(modelPath, { status: "tileless", name, facts });
            continue;
         }
         if (!facts) {
            // Failed to compile: listed with its error, visibly broken, not absent.
            manifest = {
               name,
               layout: tag.layout,
               title: name,
               autorun: true,
               entryFile: modelPath,
               givens: [],
               error: model.getCompilationError()?.message,
            };
         }
         // Served whatever the surface: it limits what tiles read, not listing.
         files.set(modelPath, {
            status: "served",
            name,
            facts,
            report: { path: modelPath, name, layout: tag.layout, manifest },
         });
      }
      // The compiled text, so derived sources and cells match the IR, never a
      // newer file.
      for (const file of files.values()) {
         const report = file.report;
         if (!report || !report.path.endsWith(MODEL_FILE_SUFFIX)) continue;
         const model = models.get(report.path);
         if (!model) continue;
         // Unreadable text only costs the report its own derived sources.
         report.text = (await this.readModelText(model, report.path)) ?? "";
      }
      const readerWarnings =
         during === "compile" ? [] : this.attachNotebookCells(models, files);
      return { files, allFacts, taggedIndexPaths, readerWarnings };
   }

   /**
    * The render-tag findings this package surfaces: `raw` less the tile layout
    * tags a grid report reads off the view it names
    * ({@link dropGridTileLayoutFindings}), judged against the reports installed
    * now, so it runs after discovery. Each renderer finding kept is logged as
    * a warning.
    */
   private surfacedRenderTagWarnings(
      raw: ApiPackageWarning[],
   ): ApiPackageWarning[] {
      // Keyed by where each tile's view or query is declared, as the
      // package-wide export map is ({@link Model.definitionIdentity}).
      const identity = (modelPath: string, expression: string) => {
         const target = tileTarget(expression);
         return target
            ? this.models
                 .get(modelPath)
                 ?.definitionIdentity(target.name, target.view)
            : undefined;
      };
      // The layout of the reports that name each definition as a tile; a
      // grid wins, since it reads every tile tag a linear report does.
      const tileLayouts = new Map<string, ReportLayout>();
      for (const report of this.reports.values()) {
         for (const tile of queryTiles(report.manifest?.tiles)) {
            const key = identity(report.path, tile.query);
            if (!key || tileLayouts.get(key) === "grid") continue;
            tileLayouts.set(key, report.layout);
         }
      }
      const kept = dropGridTileLayoutFindings(raw, (finding) => {
         if (finding.model === undefined || finding.subject === undefined)
            return undefined;
         const key = identity(finding.model, finding.subject);
         return key === undefined ? undefined : tileLayouts.get(key);
      });
      // One line per checked view, as the check logged them before. A finding
      // with no subject is the check itself not finishing, which
      // hydrateWorkerModels already logged with its cause.
      const byTarget = new Map<string, ApiPackageWarning[]>();
      for (const finding of kept) {
         if (finding.subject === undefined) continue;
         const target = `${finding.model}\0${finding.subject}`;
         byTarget.set(target, [...(byTarget.get(target) ?? []), finding]);
      }
      for (const findings of byTarget.values()) {
         // An inert tag is not an invalid one, so don't call it "Invalid";
         // the per-finding messages already say which kind each is.
         logger.warn(
            `Render tag findings on '${findings[0].subject}': ${findings
               .map((f) => `[${f.severity}] ${f.message}`)
               .join("; ")}`,
         );
      }
      return kept;
   }

   /**
    * Make `discovery` the package's reports, and re-apply the query boundary
    * that depends on them, in one synchronous step so no query sees one
    * without the other.
    */
   private installReports(discovery: ReportDiscovery): void {
      this.reportFiles = discovery.files;
      this.reports = new Map(
         Array.from(discovery.files, ([path, file]) => [
            path,
            file.report,
         ]).filter(
            (entry): entry is [string, ServedReport] => entry[1] !== undefined,
         ),
      );
      this.discovery = discovery;
      this.readerWarnings = discovery.readerWarnings;
      this.applyQueryBoundaryToModels();
   }

   /**
    * Read each linear report's definition cells. A reader refusal is returned
    * as a finding, since the model still compiles and nothing else would say
    * so.
    */
   private attachNotebookCells(
      models: ReadonlyMap<string, Model>,
      files: ReadonlyMap<string, ReportFile>,
   ): ReportWarning[] {
      const warnings: ReportWarning[] = [];
      for (const [modelPath, model] of models) {
         const report = files.get(modelPath)?.report;
         if (report?.layout !== "linear" || report.text === undefined) continue;
         const outcome = model.attachServedNotebookCells(report.text);
         const refusal = model.getNotebookReaderRefusal();
         if (outcome !== "refused" || !refusal) continue;
         warnings.push({
            model: modelPath,
            message: refusal.message,
            severity: "error",
            code: CELLS_UNREADABLE,
         });
      }
      return warnings;
   }

   /** Whether the last lint ran the per-file text lint, which a re-lint keeps. */
   private lintIncludesText = false;

   /** Re-run the report lint; also after a metadata PATCH, which can change the surface. */
   public async relintReports(
      options: { textLint?: boolean } = {},
   ): Promise<void> {
      const discovery = this.discovery;
      if (!discovery) return;
      if (options.textLint !== undefined)
         this.lintIncludesText = options.textLint;
      this.reportWarnings = await this.lintReports(
         discovery,
         this.lintIncludesText,
      );
   }

   /**
    * How a surface refusal is explained, and its fix, under the surface this
    * package declares: `index.malloy`, or the deprecated `explores`. `source`
    * is absent when the refusal would not name it (a gated model).
    */
   private surfaceFix(): {
      unexported: string;
      fixFor: (source: string | undefined) => string;
   } {
      return this.surfaceIsIndexModel()
         ? {
              unexported: `which ${INDEX_MODEL_NAME} doesn't export`,
              fixFor: (source: string | undefined) =>
                 `Fix: add ${source ?? "the source it reads"} to the ` +
                 `export { ... } in ${INDEX_MODEL_NAME}.`,
           }
         : exploresSurfaceFix(this.packageMetadata.explores, (entry) =>
              this.isServedReport(entry),
           );
   }

   /**
    * DEPRECATED (`.malloynb` only; deleted with the format). One finding per
    * `.malloynb` code cell the query route refuses for every reader in the
    * Console ({@link Model.malloynbCellRefusals}, which runs the route's own
    * checks), since a cell's errors otherwise show only when a reader opens
    * it. A cell only a reader's givens refuse (`#(authorize)`, a row-level
    * gate) is not reported. One yielder spans every notebook, so the event
    * loop gets a turn between cells. A notebook whose check throws gets one
    * finding saying so, and the other notebooks and lints are unaffected.
    * The findings are bounded by {@link listMalloynbCellFindings}, and the
    * cells it names only in a summary are kept in
    * {@link malloynbCellsUnlisted} so the lint metric counts every one.
    */
   private async lintMalloynbCells(): Promise<ReportWarning[]> {
      const findings: ReportWarning[] = [];
      const curated = this.queryBoundaryActive();
      const { unexported, fixFor } = this.surfaceFix();
      const home = !curated
         ? "a source the notebook declares"
         : this.surfaceIsIndexModel()
           ? `a model file that ${INDEX_MODEL_NAME} exports`
           : "a source the package surface publishes";
      const restrictedFix =
         `Fix: declare the table, or a dimension over the sql_* ` +
         `expression, in ${home}, and run that source.`;
      const yielder = createEventLoopYielder();
      const notebooks: {
         model: string;
         refusals: { cell: number; finding: ReportWarning }[];
      }[] = [];
      for (const [modelPath, model] of this.models) {
         if (!isMalloynbPath(modelPath)) continue;
         let refusals: Awaited<ReturnType<Model["malloynbCellRefusals"]>>;
         try {
            refusals = await model.malloynbCellRefusals(yielder);
         } catch (err) {
            logger.warn(".malloynb cell check failed", {
               packageName: this.packageName,
               modelPath,
               error: errMessage(err),
            });
            findings.push({
               model: modelPath,
               code: MALLOYNB_CELL_CHECK_FAILED,
               severity: "warn",
               message:
                  `The .malloynb cell check could not run for ${modelPath}, ` +
                  `so a cell the query route refuses may have no warning ` +
                  `here. An operator can find the cause in the server log ` +
                  `under ".malloynb cell check failed".`,
            });
            continue;
         }
         const cells: { cell: number; finding: ReportWarning }[] = [];
         for (const refusal of refusals) {
            const { source, problem } = refusal;
            let why: string;
            if (refusal.reason === "off_surface") {
               if (problem) {
                  why =
                     `the package surface refuses it (404), and restricted ` +
                     `mode refuses it too: ${problem} ${restrictedFix}`;
               } else if (source === undefined) {
                  why =
                     `it reads a source the package surface does not ` +
                     `publish, or one the notebook declares (404). ` +
                     `${fixFor(undefined).replace(/\.$/, "")}, declaring ` +
                     `it in a model file first if the notebook declares it.`;
               } else if (refusal.via) {
                  why =
                     `it runs the query ${refusal.via}, and ${refusal.via} ` +
                     `reads ${source}, ${unexported} (404). ${fixFor(source)}`;
               } else if (refusal.declared) {
                  why =
                     `it reads ${source}, a source the notebook declares, and ` +
                     `the query route takes only a source the package ` +
                     `surface publishes (404). Declare ${source} in a model ` +
                     `file instead. ${fixFor(source)}`;
               } else {
                  why = `it reads ${source}, ${unexported} (404). ${fixFor(source)}`;
               }
            } else if (refusal.reason === "caller_annotation") {
               why =
                  `the query route refuses query text that carries an ` +
                  `annotation only the model author may write (400): ` +
                  `${problem} Fix: remove the annotation, or the text that ` +
                  `spells it, from the cell's run: statement, comments ` +
                  `included.`;
            } else if (refusal.reason === "required_filter") {
               why =
                  `the source it runs declares a required #(filter), and the ` +
                  `Console sends no filter value for a notebook cell (400): ` +
                  `${problem}. Fix: move the filter to a given: declaration, ` +
                  `as ${GIVENS_DOCS_URL}#coming-from-filter describes.`;
            } else if (refusal.reason === "restricted_mode") {
               why =
                  `the query route runs its run: statement in restricted ` +
                  `mode, which refuses it (400): ${problem} ${restrictedFix}`;
            } else {
               why =
                  `its run: statement does not compile on its own (400): ` +
                  `${problem}`;
            }
            cells.push({
               cell: refusal.cell,
               finding: {
                  model: modelPath,
                  code: MALLOYNB_CELL_REFUSED,
                  reason: refusal.reason,
                  severity: "warn",
                  message:
                     `Cell ${refusal.cell} of ${modelPath} won't run for any ` +
                     `reader in the Console: ${why}`,
               },
            });
         }
         notebooks.push({ model: modelPath, refusals: cells });
      }
      const { warnings, unlisted } = listMalloynbCellFindings(
         notebooks,
         MALLOYNB_CELLS_LISTED,
      );
      this.malloynbCellsUnlisted = unlisted;
      return [...findings, ...warnings];
   }

   /**
    * One finding per tile or filter suggest the query route will refuse as
    * off-surface (/compile is exempt, so nothing else would say so). Uses the
    * query route's own check ({@link Model.surfaceRefusal}), so they cannot
    * disagree.
    */
   private async lintTilesAgainstSurface(
      modelPath: string,
      manifest: ServedReportManifest,
   ): Promise<ReportWarning[]> {
      const model = this.models.get(modelPath);
      if (!model || !this.queryBoundaryActive()) return [];
      const { unexported, fixFor } = this.surfaceFix();
      const checks: {
         code: "report-tile-off-surface" | "report-givens-suggest-off-surface";
         request: { queryName?: string; query?: string };
         describe: (source: string) => string;
      }[] = [];
      for (const tile of queryTiles(manifest.tiles)) {
         checks.push({
            code: "report-tile-off-surface",
            // malloy-text: a report tile's query, the author's Malloy, run as written
            request: { query: `run: ${tile.query}` },
            describe: (source) =>
               `Tile ${tile.query} on ${manifest.layout === "grid" ? "dashboard" : "notebook"} ${manifest.name} reads ` +
               `${source}, ${unexported}, so it won't load.`,
         });
      }
      for (const given of manifest.givens) {
         const suggest = given.suggest;
         if (!suggest) continue;
         const request = suggest.query
            ? { queryName: suggest.query }
            : suggest.source && suggest.dimension
              ? {
                   query: `run: ${quotedIdentifier(suggest.source)} -> { group_by: ${quotedPath(suggest.dimension)} }`,
                }
              : undefined;
         if (!request) continue;
         checks.push({
            code: "report-givens-suggest-off-surface",
            request,
            describe: (source) =>
               `Filter ${given.name} on dashboard ${manifest.name} suggests ` +
               `from ${source}, ${unexported}, so its list will be ` +
               `empty.`,
         });
      }
      // Independent compiles, run together; findings keep their order.
      const refusals = await Promise.all(
         checks.map(({ request }) => model.surfaceRefusal(request)),
      );
      const findings: ReportWarning[] = [];
      refusals.forEach((refusal, i) => {
         if (!refusal) return;
         findings.push({
            model: modelPath,
            code: checks[i].code,
            subject: manifest.name,
            message: `${checks[i].describe(refusal.source ?? "a source")} ${fixFor(refusal.source)}`,
            severity: "error",
         });
      });
      return findings;
   }

   /**
    * The report lint: per tagged file, plus the package-wide checks (drill,
    * given tags, curation). Per file, manifest and text checks run together so
    * a finding both make (an unparseable tag) is reported once. Never throws.
    */
   private async lintReports(
      discovery: ReportDiscovery,
      textLint: boolean,
   ): Promise<ReportWarning[]> {
      // Set again by the cell check; a pass that stops before it names none.
      this.malloynbCellsUnlisted = 0;
      const warnings: ReportWarning[] = [];
      const files = Array.from(discovery.files).filter(([modelPath]) =>
         modelPath.endsWith(MODEL_FILE_SUFFIX),
      );
      try {
         // First, because they cannot throw: a vanished report must always be explained.
         for (const [modelPath, { status, name }] of files) {
            if (status !== "dropped") continue;
            warnings.push({
               model: modelPath,
               code: "report-unreadable",
               subject: name,
               message:
                  `"${modelPath}" carries an artifact tag but could not be ` +
                  `read, so it is not served and there is no report at ` +
                  `that path. The cause is in the server log. Reload the ` +
                  `package to try again.`,
               severity: "error",
            });
         }
         for (const finding of this.curationWarnings(discovery)) {
            warnings.push(finding);
         }
         for (const [modelPath, file] of files) {
            if (file.status === "dropped") continue;
            const manifest = file.report?.manifest;
            const facts =
               file.status !== "served" || manifest ? file.facts : undefined;
            const fileFindings: ReportWarning[] = [];
            if (facts) {
               const findings = manifest
                  ? lintReport(facts, manifest)
                  : lintUndiscoveredReport(facts);
               for (const finding of findings) {
                  fileFindings.push({ model: modelPath, ...finding });
               }
               if (manifest) {
                  fileFindings.push(
                     ...(await this.lintTilesAgainstSurface(
                        modelPath,
                        manifest,
                     )),
                  );
               }
            }
            warnings.push(...fileFindings);
            if (!textLint) continue;
            const model = this.models.get(modelPath);
            const text =
               file.report?.text ??
               (model && (await this.readModelText(model, modelPath)));
            if (text === undefined) continue;
            for (const finding of lintNotebookText(modelPath, text)) {
               if (reportedByDashboardLint(finding, modelPath, fileFindings))
                  continue;
               warnings.push({
                  model: modelPath,
                  message: finding.message,
                  severity: finding.severity,
                  code: finding.code,
               });
            }
         }
         // Drill tags live on model dimensions, so every model is scanned. A
         // dropped report still counts as a drill target; its own finding
         // states the cause.
         const drillFacts = Array.from(discovery.allFacts.values());
         const reportPaths = new Set(
            Array.from(discovery.files)
               .filter(
                  ([, { status }]) =>
                     status === "served" || status === "dropped",
               )
               .map(([modelPath]) => modelPath),
         );
         for (const finding of lintDrillTargets(drillFacts, reportPaths)) {
            warnings.push(finding);
         }
         for (const finding of lintSelfDrills(drillFacts)) {
            warnings.push(finding);
         }
         // Every model too: givens are reached through imports.
         for (const finding of lintGivenTags(drillFacts)) {
            warnings.push(finding);
         }
         // Last, and isolated per notebook: a throw there costs no other finding.
         warnings.push(...(await this.lintMalloynbCells()));
      } catch (err) {
         logger.warn("Report lint failed", {
            packageName: this.packageName,
            error: errMessage(err),
         });
         // A truncated list would read as a cleaner package, so say so. The
         // thrown text, which is unbounded, stays in the log.
         warnings.push({
            code: "report-lint-incomplete",
            message:
               `Report lint stopped early, so this list is incomplete: an ` +
               `unknown subset of the tile, report, drill, given, curation ` +
               `and .malloynb cell checks did not run. Treat a missing ` +
               `finding of any of those kinds as unknown rather than clean. ` +
               `Reload the package to run the lint again. The ` +
               `reports themselves are unaffected, because they are ` +
               `discovered before the lint runs. An operator can find the ` +
               `cause in the server log under "Report lint failed".`,
            severity: "warn",
         });
      }
      return warnings;
   }

   /**
    * Each file on the curated surface, mapped to what puts it there: its
    * importer on the way from the root `index.malloy`, or `explores`. A file
    * absent here is off the surface.
    */
   private surfaceImporters(): Map<string, string> {
      const importers = new Map<string, string>();
      const byUrl = this.modelPathsByImportUrl();
      const index = this.models.get(INDEX_MODEL_NAME)?.getModelDef();
      const queue: [string, ModelDef][] = index
         ? [[INDEX_MODEL_NAME, index]]
         : [];
      while (queue.length > 0) {
         const [importer, def] = queue.shift()!;
         for (const imported of def.imports ?? []) {
            const modelPath = byUrl.get(imported.importURL);
            if (
               !modelPath ||
               modelPath === INDEX_MODEL_NAME ||
               importers.has(modelPath)
            )
               continue;
            importers.set(modelPath, importer);
            const next = this.models.get(modelPath)?.getModelDef();
            if (next) queue.push([modelPath, next]);
         }
      }
      for (const entry of exploresSurfaceFiles(this.packageMetadata.explores)) {
         if (!importers.has(entry)) importers.set(entry, EXPLORES_IMPORTER);
      }
      return importers;
   }

   /**
    * Curation findings: a tagged root `index.malloy` (the tag is ignored), and a
    * report on the surface, which adds nothing to it.
    */
   private curationWarnings(discovery: ReportDiscovery): ReportWarning[] {
      const warnings: ReportWarning[] = [];
      for (const modelPath of discovery.taggedIndexPaths) {
         warnings.push({
            model: modelPath,
            code: "index-is-not-a-report",
            message:
               modelPath === INDEX_MODEL_NAME
                  ? `${INDEX_MODEL_NAME} carries an artifact tag, which is ignored: ` +
                    `the root ${INDEX_MODEL_NAME} is this package's surface, never a ` +
                    `report. Fix: move the report into a file of its own and remove ` +
                    `the tag from ${INDEX_MODEL_NAME}.`
                  : `${modelPath} carries an artifact tag, which is ignored: a ` +
                    `root ${INDEX_MODEL_NAME}, in any letter case, is reserved for ` +
                    `this package's surface, never a report. Fix: rename it to a ` +
                    `name other than ${INDEX_MODEL_NAME}.`,
            severity: "error",
         });
      }
      for (const [modelPath, importer] of this.surfaceImporters()) {
         if (!modelPath.endsWith(MODEL_FILE_SUFFIX)) continue;
         if (!this.isServedReport(modelPath)) continue;
         warnings.push({
            model: modelPath,
            code: "report-on-surface",
            message:
               importer === EXPLORES_IMPORTER
                  ? reportListedInExploresMessage(modelPath)
                  : `${modelPath} is a report (it carries an artifact tag), and ` +
                    `${importer === INDEX_MODEL_NAME ? INDEX_MODEL_NAME : `${importer}, which ${INDEX_MODEL_NAME} reaches,`} ` +
                    `imports it. A report is not a model: it is not listed as ` +
                    `one, and a query addressed to it reads only what ` +
                    `${INDEX_MODEL_NAME} exports. Fix: if ${modelPath} is a ` +
                    `model, remove its artifact tag; if it is a report, move ` +
                    `what ${INDEX_MODEL_NAME} needs from it into an untagged ` +
                    `model that both import.`,
            severity: "warn",
         });
      }
      return warnings;
   }

   /** Whether discovery made this file a served report, of either layout. */
   public isServedReport(modelPath: string): boolean {
      return this.reports.has(modelPath);
   }

   /** The layout of the report at `modelPath`, or undefined when it is not a served report. */
   public getReportLayout(modelPath: string): ReportLayout | undefined {
      return this.reports.get(modelPath)?.layout;
   }

   /**
    * Whether the write path may replace this file: a `.malloy` carrying an
    * artifact tag, served or not (saving the fix is how a broken one gets
    * served). Never an untagged file, a `.malloynb`, the root `index.malloy`,
    * or anything in `public/`.
    */
   public isWritableReport(modelPath: string): boolean {
      return (
         modelPath.endsWith(MODEL_FILE_SUFFIX) &&
         this.reportFiles.has(modelPath)
      );
   }

   /** Whether the file is a report discovery read, served or (a grid report with no tiles yet) not. */
   public isReport(modelPath: string): boolean {
      const status = this.reportFiles.get(modelPath)?.status;
      return status === "served" || status === "tileless";
   }

   /** A report's own URL: its path, each segment percent-encoded. */
   private reportResource(reportPath: string): string {
      return `${API_PREFIX}/environments/${this.environmentName}/packages/${this.packageName}/reports/${reportPath
         .split("/")
         .map(encodeURIComponent)
         .join("/")}`;
   }

   /** One served report as list-reports lists it. */
   private reportEntry(report: ServedReport): ApiReport {
      const model = this.models.get(report.path);
      const manifest = report.manifest;
      const listing =
         report.layout === "linear" ? (model?.getNotebookListing() ?? {}) : {};
      const error =
         report.layout === "linear"
            ? model?.getNotebookError()?.message
            : (manifest as { error?: string } | undefined)?.error;
      return {
         resource: this.reportResource(report.path),
         packageName: this.packageName,
         path: report.path,
         name: report.name,
         layout: report.layout,
         title: manifest?.title ?? listing.title ?? report.name,
         description: manifest?.description ?? listing.description,
         editable: report.path.endsWith(MODEL_FILE_SUFFIX),
         ...(error !== undefined && { error }),
      };
   }

   /** Every served report, of either layout, in path order. */
   public listReports(): ApiReport[] {
      return Array.from(this.reports.values()).map((report) =>
         this.reportEntry(report),
      );
   }

   /**
    * One report by its path (`sales/q3.malloy`, exactly as list-reports gives
    * it), or undefined when there is none. A `.malloy` report carries its
    * manifest; a `.malloynb`, which has none, carries its cells.
    */
   public async getReport(
      reportPath: string,
   ): Promise<ApiReportManifest | undefined> {
      const report = this.reports.get(reportPath);
      if (!report) return undefined;
      const entry = this.reportEntry(report);
      const manifest = report.manifest;
      let notebook: ApiReportCells | undefined;
      if (
         !manifest &&
         report.layout === "linear" &&
         entry.error === undefined
      ) {
         try {
            notebook = await this.models.get(report.path)?.getNotebook();
         } catch (err) {
            entry.error = errMessage(err);
         }
      }
      return {
         ...entry,
         ...(manifest && {
            tiles: manifest.tiles,
            dashboardColumns: manifest.dashboardColumns,
            startingGivens: manifest.startingGivens,
            autorun: manifest.autorun,
            givens: manifest.givens,
         }),
         ...(notebook && { notebook }),
      };
   }

   /**
    * The package's connections: its own DuckDB sandbox and the
    * environment's. With `extracts`, the package's identity and its
    * environment's destinations, a connection the package declares extracts
    * into resolves to its own extract-bound connection
    * (extracts/extract_binding.ts), whose targets every compile the load pool
    * runs reads again.
    */
   private static buildPackageMalloyConfig(
      packagePath: string,
      getEnvironmentMalloyConfig: () => MalloyConfig,
      extracts?: { packageName: string; environment: ExtractEnvironment },
   ): MalloyConfig {
      let unbound: ((name?: string) => Promise<Connection>) | undefined;
      const binder = extracts
         ? new ExtractBinder(
              { packageName: extracts.packageName, packagePath },
              extracts.environment,
              (name) => unbound!(name),
           )
         : undefined;
      const malloyConfig = new MalloyConfig({ connections: {} });
      // One sandbox per package config, built on its first lookup.
      let sandbox: DuckDBConnection | undefined;
      // Set when the sandbox's own session setup crashes its engine: a fresh one would crash the same way, so no lookup of this package load builds another.
      let setupCrash: ConnectionSetupCrashedError | undefined;
      const crashed = (killer?: Error) => {
         if (killer && !setupCrash) {
            setupCrash = new ConnectionSetupCrashedError(
               fatalErrorType(killer),
               PACKAGE_SANDBOX_CONNECTION,
            );
            logSetupCrash(
               {
                  owner: "package",
                  root: packagePath,
                  connection: PACKAGE_SANDBOX_CONNECTION,
                  kind: "sandbox",
               },
               setupCrash.fatalType,
            );
         }
         return setupCrash;
      };

      // Its environment's connections: those that may share a digest.
      inheritDigestConnections(malloyConfig, getEnvironmentMalloyConfig);
      inheritConnectionConfigs(malloyConfig, getEnvironmentMalloyConfig);
      // Its own sandbox is looked up.
      recordConnectionsAsConfigured(malloyConfig, async (name) =>
         name === PACKAGE_SANDBOX_CONNECTION
            ? undefined
            : connectionAsConfigured(getEnvironmentMalloyConfig(), name),
      );
      // And the environment's session-cap findings (sessions-cap-too-small).
      inheritSessionCapConnections(malloyConfig, getEnvironmentMalloyConfig);
      malloyConfig.wrapConnections(() => {
         unbound = async (name?: string): Promise<Connection> => {
            if (!name || name === "duckdb") {
               for (let attempt = 0; ; attempt++) {
                  if (setupCrash) throw setupCrash;
                  // A sandbox whose instance died is disowned, closed and
                  // replaced, as the environment's cache evicts one.
                  if (sandbox && mustEvictDuckDBConnection(sandbox)) {
                     const dead = sandbox;
                     sandbox = undefined;
                     const diedInstance = invalidatedInstanceOf(dead)?.instance;
                     await retireEvictedDuckDBConnection(malloyConfig, dead, {
                        connection: "duckdb",
                        origin: "package-sandbox",
                        reason: diedInstance ? "invalidated" : "draining",
                        instance: diedInstance
                           ? duckDBInstanceId(dead, diedInstance)
                           : undefined,
                     });
                  }
                  // A closed sandbox (a model still holding a released package)
                  // is rebuilt, as Malloy's managed lookup did after its close.
                  if (!sandbox || isDuckDBConnectionClosed(sandbox)) {
                     // In this package's isolation scope, by its configured path: two packages never share a sandbox, even through a symlink.
                     const built = withDuckDBIsolationScope(
                        {
                           owner: "package",
                           root: packagePath,
                           kind: "sandbox",
                        },
                        () => buildPackageSandbox(packagePath),
                     );
                     sandbox = built;
                     // The package's own sandbox: releasing the package frees it.
                     ownDuckDBConnection(malloyConfig, built);
                     // Telemetry: what opened it, and whether it serves a query later.
                     notePackageSandboxBuilt(built, name, packagePath);
                  }
                  const connection = sandbox;
                  // Pin the sandbox against implicit auto-install too, or
                  // EXTENSION_FETCH_POLICY local-only would have a network hole.
                  const step = watchDuckDBKillers(
                     () =>
                        withPackageSandboxUse({ upkeep: true }, () =>
                           applyExtensionSessionSettings(connection),
                        ),
                     // Latched the moment the killer is marked, ahead of any concurrent lookup.
                     (killer) => crashed(killer),
                  );
                  try {
                     await step.done;
                  } catch (error) {
                     // A killer is not retried: the step would rerun it on the fresh sandbox.
                     const latched = crashed(step.killer());
                     if (latched) throw latched;
                     if (!mustEvictDuckDBConnection(connection)) throw error;
                  }
                  // A killer the step swallowed counts too.
                  const swallowed = crashed(step.killer());
                  if (swallowed) throw swallowed;
                  // A death inside the step, one it swallowed too, replaces the sandbox once.
                  if (mustEvictDuckDBConnection(connection)) {
                     if (attempt > 0) {
                        throw new DuckDBInstanceReplacingError();
                     }
                     continue;
                  }
                  // The sandbox is a DuckDB connection the package owns, which a
                  // `storage=` build cannot read (materialization eligibility).
                  return recordConnectionType(connection, "duckdb");
               }
            }
            // The *current* environment config, so a connection swap needs no reload.
            return getEnvironmentMalloyConfig().connections.lookupConnection(
               name,
            );
         };
         const lookup = unbound;
         return {
            lookupConnection: async (name?: string) =>
               (binder && name && name !== "duckdb"
                  ? await binder.lookup(name)
                  : undefined) ?? lookup(name),
         };
      });
      binder?.register(malloyConfig);

      return malloyConfig;
   }

   private static toMalloyConfig(
      input: MalloyConfig | Map<string, Connection>,
   ): MalloyConfig {
      if (input instanceof MalloyConfig) {
         return input;
      }

      const malloyConfig = new MalloyConfig({ connections: {} });
      malloyConfig.wrapConnections(
         () => new FixedConnectionMap(input, "duckdb"),
      );
      return malloyConfig;
   }

   private static async validatePackageManifestExistsOrThrowError(
      packagePath: string,
   ) {
      const packageConfigPath = safeJoinUnderRoot(
         packagePath,
         PACKAGE_MANIFEST_NAME,
      );
      // One answer for every manifest Publisher will not read: missing, a
      // link out of the package (whatever it leads to, or nothing), or not a
      // file. So the manifest cannot tell what lies outside the package.
      const notThere = () => {
         logger.error(`Can't find ${packageConfigPath}`);
         return new PackageNotFoundError(
            callerVisibleText(
               `Package manifest for ${packagePath} does not exist.`,
               packagePath,
            ),
         );
      };
      // A package directory Publisher may not open is reported as such (its
      // errno), not as a missing manifest: that is the operator's own tree.
      try {
         await fs.realpath(packagePath);
      } catch (error) {
         const code = (error as NodeJS.ErrnoException).code;
         if (code === "ENOENT" || code === "ENOTDIR") {
            // The server's own copy is gone: the environment does not hold the package, which a router places again.
            logger.error(`Can't find ${packagePath}`);
            throw new PackageNotFoundError(
               callerVisibleText(
                  `The directory of package ${packagePath} is gone.`,
                  packagePath,
               ),
            );
         }
         throw error;
      }
      let real: string;
      try {
         real = await confinedPackagePath(
            packagePath,
            pathToFileURL(packageConfigPath),
         );
      } catch {
         throw notThere();
      }
      let stat: Awaited<ReturnType<typeof fs.stat>>;
      try {
         stat = await fs.stat(real);
      } catch (error) {
         // Only ENOENT/ENOTDIR mean "does not exist"; an EACCES is rethrown as itself.
         const code = (error as NodeJS.ErrnoException).code;
         if (code !== "ENOENT" && code !== "ENOTDIR") throw error;
         throw notThere();
      }
      if (!stat.isFile()) throw notThere();
   }

   private static async readDatabases(
      packagePath: string,
      malloyConfig: MalloyConfig,
      /** Stops every probe's query (the load's, or its worker's failure). */
      signal?: AbortSignal,
   ): Promise<ApiDatabase[]> {
      const databasePaths = await Package.getDatabasePaths(packagePath);
      if (databasePaths.length === 0) {
         return [];
      }
      // One duckdb connection for every probe (each would otherwise do its
      // own native init); Malloy caches it for later model compiles too. The
      // probe is the package's upkeep, not a query (package_sandbox_use.ts).
      return withPackageSandboxUse(
         { trigger: "read_databases", upkeep: true },
         () =>
            Package.probeDatabases(
               packagePath,
               databasePaths,
               malloyConfig,
               signal,
            ),
      );
   }

   private static async probeDatabases(
      packagePath: string,
      databasePaths: string[],
      malloyConfig: MalloyConfig,
      signal?: AbortSignal,
   ): Promise<ApiDatabase[]> {
      // The load stopped waiting: no sandbox is made for it.
      if (signal?.aborted) return [];
      const conn = await malloyConfig.connections.lookupConnection("duckdb");
      return await Promise.all(
         databasePaths.map(async (databasePath): Promise<ApiDatabase> => {
            try {
               return {
                  path: databasePath,
                  info: await Package.getDatabaseInfo(
                     packagePath,
                     databasePath,
                     conn,
                     signal,
                  ),
                  type: "embedded" as const,
               };
            } catch (error) {
               // One unreadable file must not drop the package; list it with
               // `error` instead of `info`, like a model that fails to compile.
               const message =
                  error instanceof Error ? error.message : String(error);
               logger.warn("Could not read package database", {
                  packagePath,
                  databasePath,
                  error: message,
               });
               // Named by the file's package-relative path, with the
               // connection's own reason, never the SQL the probe compiled;
               // that reason names the package's files package-relative and
               // no other path.
               const reason =
                  error instanceof MalloyError && error.problems.length > 0
                     ? error.problems.map((p) => p.message).join("; ")
                     : message;
               const readable = callerVisibleText(reason, packagePath);
               return {
                  path: databasePath,
                  type: "embedded" as const,
                  error: readable.startsWith(`Cannot read ${databasePath}`)
                     ? readable
                     : `Cannot read ${databasePath}: ${readable}`,
               };
            }
         }),
      );
   }

   private static async getDatabasePaths(
      packagePath: string,
   ): Promise<string[]> {
      const files = await listPackageTree(packagePath);
      const candidates = files
         .map((fullPath: string) => {
            return path.relative(packagePath, fullPath).replace(/\\/g, "/");
         })
         .filter((modelPath: string) => {
            // Excel's lock file (~$name.xlsx) is not data.
            if (path.basename(modelPath).startsWith("~$")) {
               return false;
            }
            return (
               modelPath.endsWith(".parquet") ||
               modelPath.endsWith(".csv") ||
               modelPath.endsWith(".xlsx")
            );
         });
      // Only a regular file inside the package is probed: a link out of it,
      // to a file or a directory, is not read through the connection.
      const probed: string[] = [];
      for (const relativePath of candidates) {
         try {
            const real = await confinedPackagePath(
               packagePath,
               pathToFileURL(path.join(packagePath, relativePath)),
            );
            if ((await fs.stat(real)).isFile()) probed.push(relativePath);
         } catch {
            // Outside the package, missing or unreadable: not probed.
         }
      }
      return probed;
   }

   private static async getDatabaseInfo(
      packagePath: string,
      databasePath: string,
      conn: Connection,
      signal?: AbortSignal,
   ): Promise<ApiTableDescription> {
      const fullPath = path.join(packagePath, databasePath);

      // A cheap runtime per probe isolates compile state; the connection is shared.
      const runtime = new ConnectionRuntime({
         urlReader: new EmptyURLReader(),
         connections: [conn],
      });
      // Forward slashes work on Windows DuckDB and avoid escaping.
      const normalizedPath = fullPath.replace(/\\/g, "/");
      // DuckDB reads `[`, `?` and `*` in a table path as a glob, so such a
      // path would report other files' columns and rows (`[x].csv` reads
      // `x.csv`). The check covers the whole path, since a glob in a folder
      // name matches sibling folders. List it as unreadable instead.
      if (/[[?*]/.test(normalizedPath)) {
         throw new Error(
            `Cannot read ${databasePath}: its path holds [, ? or *, which DuckDB reads as a pattern matching other files. Rename the file, or the folder holding it, without those characters.`,
         );
      }
      // DuckDB's table-path check refuses a bare path holding a space or a
      // quote, which left such a file listed as unreadable. So the path goes
      // in as a single-quoted SQL literal, which the check accepts and
      // canonicalizes to the same SQL a bare path gets.
      const tableLiteral = duckdbTablePathLiteral(normalizedPath);
      // That literal sits in a Malloy string, so the module escapes it
      // (quotes, backslashes and any control character a file name holds).
      const malloyString = stringLiteral(tableLiteral);
      // A load's probe stops with it: a large file's count is interrupted.
      const { fields, rowCount } = await rawTableFacts(
         runtime,
         malloyString,
         signal,
      );
      const schema = (fields as SourceDef["fields"]).map((field): ApiColumn => {
         return { type: field.type, name: field.name };
      });
      return { name: databasePath, rowCount, columns: schema };
   }

   public setName(name: string) {
      this.packageName = name;
   }

   /**
    * `packageMetadata` without the fields computed from the loaded package
    * (COMPUTED_PACKAGE_FIELDS), so a caller that round-trips
    * `getPackageMetadata()` (or a PATCH body) cannot store a snapshot that
    * outlives the load it describes.
    */
   private static storableMetadata(packageMetadata: ApiPackage): ApiPackage {
      const stored: Record<string, unknown> = { ...packageMetadata };
      for (const key of COMPUTED_PACKAGE_FIELDS) delete stored[key];
      return stored as ApiPackage;
   }

   /**
    * `setPackageMetadata({ ...getPackageMetadata(), ...fields })` without
    * building the metadata's computed fields (its warnings pass among them),
    * which `setPackageMetadata` drops anyway.
    */
   public updateStoredMetadata(fields: ApiPackage): void {
      this.setPackageMetadata({
         ...this.packageMetadata,
         name: this.packageName,
         ...fields,
      });
   }

   public setPackageMetadata(packageMetadata: ApiPackage) {
      this.packageMetadata = Package.storableMetadata(packageMetadata);
      this.applyDiscoveryPolicyToModels();
      this.applyQueryBoundaryToModels();
      this.applySiblingModelResolverToModels();
      this.applyInputRefusalsToModels();
   }
}

/**
 * `extracts` as a load of a published version reads them. Its extracts'
 * queries compile against its contract, and, under enforce, so do the readers
 * of one whose origin cannot be described (docs/inputs.md, §5, F-58), so only
 * they are refused. A version accepted before describes nothing as it loads:
 * it starts from what its last check found.
 */
function withVersionExtracts(
   extracts: ExtractEnvironment,
   inputs: PackageLoadInputs | undefined,
): ExtractEnvironment {
   if (!inputs) return extracts;
   const { contract } = inputs;
   const version: ExtractEnvironment = {
      ...extracts,
      ...(contract ? { answered: contractAnswers(contract) } : {}),
      ...(inputs.check === "later"
         ? { lastOriginFindings: inputs.lastCheck?.extracts ?? {} }
         : {}),
   };
   if (!contract || inputCheckMode() !== "enforce") return version;
   const byPath = new Map<string, TableSourceDef>();
   for (const input of contract.inputs) {
      if (input.kind !== "table" || input.schema === undefined) continue;
      byPath.set(
         JSON.stringify([input.connectionName, input.handle.toLowerCase()]),
         input.schema as TableSourceDef,
      );
   }
   if (byPath.size === 0) return version;
   return {
      ...version,
      contractSchemaOf: (connectionName, qualified) =>
         byPath.get(JSON.stringify([connectionName, qualified.toLowerCase()])),
   };
}
