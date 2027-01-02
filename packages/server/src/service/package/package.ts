// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { withheldFatalMessage } from "../../duckdb_fatal";
import { gitHubTreeRef } from "../package_sources/github_url";
import type { LastCompile, ReadOutcome } from "../../storage/DatabaseInterface";
import type { Snapshot } from "../materialization";
import { rawTableFacts } from "./raw_table_facts";
import { readableManifestLocation } from "../package_sources/https_fetch";
import { ColumnReads, inputKey, inputOfKey } from "../model/ir/column_reads";
import { fieldsOf } from "../model/ir/fields";
import {
   awaitsCheck,
   coverVerdict,
   ownRefusalOf,
   type InputCheckState,
} from "../inputs/verdict";
import { settings } from "../../settings";
import {
   copyRefusal,
   bindingRecordPassedOver,
   contractAbsent,
   contractLarge,
   contractUnreadable,
   storedTableWidened,
   tableEntryMissing,
   finishFinding,
   modelRefused,
   nothingServable,
   inputCheckMode,
   type CheckRead,
   type FindingDraft,
   type LoadFinding,
   virtualTypeConflict,
} from "../inputs/binding_check";
import type { ConnectionFit, Written } from "../inputs/connection_fit";
import { type CompiledFor, PackageFit } from "../inputs/package_fit";
import {
   asNamed,
   contractAnswers,
   contractConfig,
   dialectsIn,
} from "../inputs/contract_config";
import { isToldByChecks } from "../inputs/input_state";
import { READ_LIVE_UNRECORDED, type OnMiss } from "../inputs/schema_source";
import { refusedToBuilds } from "../inputs/duckdb_release_reads";
import type { LoadInputsResult } from "./load/protocol";
import {
   refusalFindingFor,
   refusalOf,
   refusedSourcesOf,
   relationsReached,
   type CompiledQuery,
   verdictsOf,
   type InputVerdict,
} from "../inputs/refusal";
import type { ModelReads } from "../inputs/model_reads";
import {
   contractForms,
   inferredContractsOf,
   inputRowsOf,
   shownInputRow,
   readingsThroughContract,
   UPSTREAM_TYPES_UNREAD,
   upstreamTypesUnreadMessage,
   withUpstreamReadings,
   type ContractForms,
   type PackageLoadInputs,
   type InferredContractWire,
   type InputContract,
   type InputName,
   type InputRowWire,
   isWildcardTable,
   keepsUntyped,
   type UnreadContract,
   type VersionContract,
} from "../inputs/contract";
import { placesNow } from "../inputs/contract_at_settings";
import {
   enterLoadPhase,
   packageLoadSignal,
   throwIfLoadAborted,
} from "../sessions/package_load_deadline";
import type { ExtractReaderStoredSource } from "../materialization/domain/plan_input";
import { isBoundIn } from "../materialization/domain/binding";
import { namesExtractAddress } from "../materialization/domain/extract_generation";
import {
   inheritDigestConnections,
   recordDigestConnections,
} from "../connections/connection_digest_peers";
import type {
   BoundTables,
   CopiesAsIfBuilt,
   PreviewTables,
   OriginDescribe,
   StoredEntriesOnly,
} from "../materialization";
import {
   REFUSED_STAND_IN_COLUMN,
   DescribeTimeoutError,
   ExtractBinder,
   extractBinderOf,
   extractNotBuilt,
   openedInTime,
   type ExtractEnvironment,
} from "../extracts/extract_binding";
import { type KeptVerdicts, LIVE_CHECK } from "../extracts/extract_live_check";
import type { ExtractOwnQueries } from "../extracts/own_query";
import { OriginChecks } from "../extracts/origin_checks";
import { ConnectionsEndedError } from "../core/unless_aborted";
import { SAVED_TARGET_SCHEMA, savedTargetPath } from "../core/saved_target";
import {
   plannedExtractGenerationBound,
   type ExtractManifestEntry,
} from "../materialization/domain/extract_resolution";
import {
   describeExtractColumns,
   describeOutputTypes,
} from "../extracts/describe_extract";
import type { ExtractPlaces } from "../extracts/extract_places";
import type { ReRootedView } from "../extracts/extract_scan";
import {
   type ExtractQueryTarget,
   extractRefinedLines,
} from "../extracts/extract_query_checks";
import type {
   BoundTableContract,
   StoredAddressPort,
} from "../materialization/domain/plan_input";
import { quotedIdentifier, quotedPath } from "../core/malloy_text";
import { problemsInText } from "../core/text_span";
import { INCREMENTAL_NO_MERGE_KEY_CODE } from "../materialization/plan/incremental_policy";
import { PACKAGE_SANDBOX_CONNECTION } from "../connections/connection_config";
import {
   catalogConnection,
   connectionAsConfigured,
   inheritConnectionConfigs,
   extractBoundView,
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
import {
   dataFilesDigest,
   droppedEntryWarnings,
} from "../versions/version_file_hashes";
import {
   readLiveUpstreamTypes,
   readTargetContainers,
   readUpstreamSchemas,
   loadVerdictOfPlan,
   withNameProblems,
   unfinalizedPostgresSQL,
   fieldsStoredIn,
   previewTablesOf,
   type PackageToRun,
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
   type TargetContainerReadings,
} from "../materialization/domain/target_containers";
import * as fs from "fs/promises";
import { realpathSync } from "fs";
import * as path from "path";
import { pathToFileURL } from "url";

import "@malloydata/db-duckdb/native";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { findingSeverity } from "../core/annotations/annotation_reader";
import {
   type GivenValue,
   type LookupConnection,
   Connection,
   FixedConnectionMap,
   MalloyConfig,
   MalloyError,
   Model as MalloyModel,
   type LogMessage,
   type ModelDef,
   type TableSourceDef,
} from "@malloydata/malloy";
import {
   type EntitiesModelFile,
   type EntitiesQueryRoute,
   entitiesFindingCode,
   extractPackageEntities,
   type ModelEntitiesPlan,
} from "../entities/extract";
import type { SourceAddress } from "../entities/internal_types";
import { toApiEntities } from "../entities/to_api";
import type { IndexUpstreamsUnknown } from "../materialization/domain/index_upstreams";
import { isUnconditionalDenyAuthorize } from "../governance/access_gates";
import { lockedForCaller } from "../governance/discovery_lock";
import { splitSourcePath } from "../entities/explore_walk";
import { entitiesWithoutHiddenTargets } from "../entities/hidden_targets";
import { components } from "../../api";
import {
   getPackageLoadPool,
   wasThrownInWorker,
   type LoadPackageOutcome,
} from "./load/package_load_pool";
import type { LoadPackageRequest, WorkflowsRead } from "./load/protocol";
import { operatorLlmConfigured } from "../../config";
import { findingWording } from "../../finding_wording";
import {
   queryBoundaryActive,
   manifestProblemError,
   readPackageManifest,
} from "../core/package_manifest";
import {
   assertRequiredStagesAvailable,
   LLM_REQUIRED,
   requiresLlm,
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
   ConnectionSecretUnreadableError,
   BadRequestError,
   BuildPlanRefreshingError,
   DatabaseBusyError,
   isDuckDBRefusal,
   ModelCompilationError,
   ModelRefusedError,
   PackageManifestError,
   PackageNotFoundError,
   InputCheckPendingError,
   ServiceUnavailableError,
   ConnectionSetupCrashedError,
   DuckDBInstanceReplacingError,
   DuckDBInstanceUnrecoverableError,
   SkillSetsUnavailableError,
   SourceRefusedError,
   type SkillSetNotFoundReason,
   type WorkflowNotFoundReason,
   type MissingInputAnswer,
} from "../../errors";
import { applyExtensionSessionSettings } from "../duckdb/duckdb_session_setup";
import { IdleClose } from "../duckdb/idle_instance";
import {
   notePackageSandboxBuilt,
   withPackageSandboxUse,
} from "../duckdb/package_sandbox_use";
import {
   authorSqlRefusals,
   duckDBInstanceId,
   keepRelativeReads,
   relativeReadEntries,
   sandboxedDuckDBOptions,
} from "../duckdb/duckdb_lockdown";
import {
   closeMalloyConfig,
   duckDBCallsInFlight,
   onDuckDBCallStart,
   retireEvictedDuckDBConnection,
   invalidatedInstanceOf,
   isDuckDBConnectionClosed,
   ownDuckDBConnection,
   ownsOpenDuckDBConnection,
} from "../duckdb/duckdb_hard_close";
import { fatalErrorType, watchDuckDBKillers } from "../../duckdb_fatal";
import {
   logSetupCrash,
   mustEvictDuckDBConnection,
   withDuckDBIsolationScope,
} from "../duckdb/duckdb_instance_sharing";
import { logger } from "../../logger";
import { errorCodeOf } from "../../error_code";
import {
   decidedAgainst,
   withheldFrom,
   withUntypedReads,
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
   packageLoadTimes,
   collectEntitiesDegraded,
   type EntitiesDegradation,
   recordEntitiesDegraded,
   recordEntitiesFindings,
   recordIndexUpstreamsUnknown,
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
import {
   confinedPackagePath,
   errMessage,
   listPackageTree,
   readPackageURL,
} from "../../utils";
import { packageResource } from "../core/api_resource";
import type {
   DatabaseSourceEligibility,
   PersistNameProblem,
} from "../materialization/domain/package_plan";
import {
   PackageMaterialization,
   type PackageMaterializationView,
} from "../materialization/package_materialization";
import {
   materializationConfigWarnings,
   type QueryMetadataDeclaration,
} from "../materialization/plan/materialization_config_validation";
import type { QueryMetadata } from "../connections/query_metadata";
import {
   createEventLoopYielder,
   type EventLoopYielder,
} from "../core/event_loop_yield";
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
   reportReadingOf,
   type ReportReading,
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
import { duckdbTablePathLiteral } from "../core/quoting";
import { redactSecrets } from "../../redaction";
import {
   type AuthorSqlOfModels,
   type AuthorSqlVerdict,
   type JudgeAuthorSql,
   type ListedReport,
   type ListedVersion,
   type ListingCount,
   type ListingJob,
   type VersionListing,
   type VersionToList,
} from "./version_listing";
import { readPackageMetadata, walkWorkflows } from "./load/package_metadata";
import { contentShaOf } from "./load/served_content_sha";
import { unknownUpstreams } from "../materialization";
import type {
   BindingToServe,
   CompiledFile,
   ModelInUse,
   VersionToServe,
} from "./version_to_serve";
import { ModelsInUse } from "./models_in_use";
import { Model, RENDER_TAG_CHECK_FAILED_CODE, RENDER_TAG_CODE } from "./model";
import {
   callerVisibleText,
   rewriteErrorMessage,
} from "../../package_relative_text";
import { PackageModelPolicy } from "../model/model_policy";
import {
   publishedSurface,
   type ExportedDefinition,
   type SurfaceFile,
} from "../model/published_surface";
import { persistNameProblems } from "../materialization/plan/persist_annotation_validation";
import {
   type LoadGatedPackage,
   loadOutcomeOrThrow,
} from "./package_load_gates";
import {
   compileFailureOf,
   failedCompile,
   findingLines,
} from "../core/last_compile";
import { fileKey } from "../core/overlay_key";
import { plansProxiesAsHost } from "../core/simulation";
import {
   inheritSessionCapConnections,
   sessionCapFindingsOf,
} from "../sessions/cap_findings";
import { sha256Hex } from "../address/digest";
import { parseSourceID } from "../core/source_identity";
import {
   columnsBySource,
   VersionPermits,
   type VersionPermitsParts,
} from "../inputs/version_permits";
import {
   compileFile,
   compileURL,
   diskFile,
   inCompileFolder,
} from "../core/compile_root";

type ApiDatabase = components["schemas"]["Database"];
type ApiModel = components["schemas"]["Model"];
type ApiReport = components["schemas"]["Report"];
type ApiReportManifest = components["schemas"]["ReportManifest"];
type ApiReportCells = components["schemas"]["ReportCells"];

/** One report discovery found and serves, keyed by its path. */
export interface PackageOfVersion {
   environmentName: string;
   packageName: string;
   versionId?: string;
   /** The version's own folder. */
   folder: string;
   /** The hashes of its files, as its row has them: a run's addresses are of these. */
   files?: VersionFiles;
   /** The connections of its environment. */
   connections: PackageConnectionInput;
   version: VersionToServe;
   /** Only looked at, and never served: see {@link Package.dryRun}. */
   dryRun?: boolean;
   /** The contract that the version is compiled against. */
   contract?: VersionContract;
   /** The one in the store, where `contract` is another (`tableMoves: follow`). */
   storedContract?: VersionContract;
   /** For one with no contract, whether it was published on 0.31.0 or later (`keepsUntyped`). */
   needsTypes?: true;
   /** It has no contract, or has not all of one: what its load found lacks something. */
   lacksContract?: boolean;
   /** The tables whose types its contract lacks: it warns of them. */
   typesUnread?: readonly UpstreamTable[];
   /** What could not be read for its contract. */
   missingInputs?: MissingInputAnswer[];
   /** What else its load reports of its inputs. */
   ofInputs?: readonly FindingDraft[];
   unreadContract?: UnreadContract;
   /** The checks of its inputs, which say what may run. Absent: nothing is checked. */
   permits?: Pick<
      VersionPermitsParts,
      "checks" | "version" | "loadedAt" | "judgedBy" | "compiledFor"
   >;
   /** What it was compiled for, and what says whether its connections still fit that. Asked where there are no `permits`. */
   compiledFor?: CompiledFor;
   fit?: ConnectionFit;
   /** Its environment's destinations, for a package that declares extracts. */
   extracts?: ExtractEnvironment;
   /** A read or a build found the stored tables at `addresses` altered: bind the version anew. */
   incompatibleFound?(addresses: readonly string[]): void;
   /** What would answer, were `tables` built. It binds and reads none of them. */
   asIfBuilt?(tables: PreviewTables): Promise<CopiesAsIfBuilt>;
   /**
    * What answers from `tables`, which a run has built and the version does not serve
    * yet. It binds none of them. Undefined: the version stores nothing.
    */
   overBuilt?(tables: FreshnessManifest): Promise<Snapshot | undefined>;
   /** {@link PackageToRun.runInputs}. `copies`: the bound copies of its extracts. */
   runInputs?(
      signal: AbortSignal | undefined,
      copies: readonly ManifestEntry[],
      of?: { asLoaded?: boolean },
   ): ReturnType<NonNullable<PackageToRun["runInputs"]>>;
   /** Whether a materialization of it runs, whose tables nothing is bound to yet. */
   isBuilding?(): boolean;
   /** When its extracts' origins are asked. Absent: as its extracts are first compiled. */
   origins?: {
      /** Asks them before it answers: it is published now, or only looked at. */
      asksNow: boolean;
      /** What the last check found, by address, for one that does not. */
      last: InputCheckState["extracts"];
      /** Rises with each edit of the environment's connections. */
      edits(): number;
      /** Keeps `found` for the next load. Never rejects. */
      keep(found: InputCheckState["extracts"]): Promise<void>;
   };
}

/** What holds of a source for every caller. */
interface JudgedSource {
   /** The file that declares it, and its name there. */
   path: string;
   name: string;
   /** Its identity in {@link Package.listedSources}. */
   identity: string | undefined;
   /** `#(authorize) false`, or declared by no file of the package. */
   denied: boolean;
}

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
type ApiEntityTable = components["schemas"]["EntityTable"];
type ApiPackageWarning = NonNullable<ApiPackage["warnings"]>[number];

/** The code of an extract that reads a table its version's contract does not hold. */
const EXTRACT_UNCHECKED = "load-extract-unchecked";

/** A GitHub `/tree/<ref>` location served from another ref (#2225). */
export const LOCATION_REF_NOT_FOUND = "location-ref-not-found";

/** A report finding: a package warning that always names its code. */
type ReportWarning = ApiPackageWarning & { code: string };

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
   "accessRuleWarnings",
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
   const relative = relativeReadEntries(packagePath);
   const sandbox = new DuckDBConnection({
      name: "duckdb",
      databasePath: ":memory:",
      ...sandboxedDuckDBOptions(packagePath, relative),
   });
   keepRelativeReads(sandbox, relative);
   return sandbox;
}

/** How a copy's inputs stand, as one look at them found. */
interface InputsNow {
   /** What the checks say of them; undefined with no permits. */
   ofChecks: readonly LoadFinding[] | undefined;
   /** Those that refuse the sources reading them, by their keys. */
   refused: ReadonlyMap<string, InputVerdict>;
}

const isError = ({ severity }: LoadFinding): boolean => severity === "error";

/** The finding of the file `path`, which did not compile, as `error` says. */
function fileRefused(
   path: string,
   error: { message: string; problems: readonly unknown[] },
   packagePath: string,
) {
   const imported = importedFileOf(error.problems, packagePath, path);
   return modelRefused(
      path,
      error.message,
      imported !== undefined
         ? { code: "load-import-refused", imported }
         : { code: "load-model-refused" },
   );
}

/** How the compile that found `errors` ended. */
function compileOf(errors: readonly Error[]) {
   const failures = errors.map(compileFailureOf);
   const failure =
      failures.find((f) => f?.result === "unread") ??
      failures.find((f) => f !== undefined);
   return {
      failure,
      ended:
         errors.length === 0
            ? { result: "succeeded" as const, finishedAt: new Date() }
            : failure,
   };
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
         file = canonicalPath(diskFile(packagePath, url));
      } catch {
         continue;
      }
      if (file === own) continue;
      return path.relative(root, file).split(path.sep).join("/");
   }
   return undefined;
}

/** Whether a finding on a table is of a column among `read`, or not of columns alone. */
const readsWhatBroke =
   (read: readonly string[] | undefined) =>
   ({ detail }: LoadFinding): boolean => {
      const broken = detail?.tableColumns as string[] | undefined;
      if (!read || !broken) return true;
      const names = new Set(read.map((name) => name.toLowerCase()));
      return broken.some((name) => names.has(name.toLowerCase()));
   };

/**
 * How the read of upstream types reads two kinds of table that 0.30.x found no
 * types of: a BigQuery wildcard table, which no catalog lists, is described as
 * an extract describes it, and a table that an extract-bound view names at its
 * storage destination's name is read under the managed connection's own. Not
 * for a package that keeps what 0.30.x read ({@link keepsUntyped}).
 */
const readingTypes = (keeps: boolean) =>
   keeps
      ? {}
      : {
           movesBack: true,
           describeUnlisted: (
              connection: Connection,
              table: string,
              timeoutMs: number,
           ) =>
              isWildcardTable(table, connection.dialectName)
                 ? describeOutputTypes(
                      connection,
                      `SELECT * FROM ${table}`,
                      timeoutMs,
                   )
                 : undefined,
        };

const upstreamSchemaReader =
   (keeps: boolean): typeof readUpstreamSchemas =>
   (args) =>
      readUpstreamSchemas({ ...args, ...readingTypes(keeps) });

/** The managed database that a package extracts into does not open now. */
export class ExtractConnectionAwayError extends Error {
   constructor(
      readonly connectionName: string,
      options: { cause: unknown },
   ) {
      super(`connection ${connectionName} did not open`, options);
   }
}

/** Those of `findings` on one input, which they name with its secrets masked. */
function findingsOn(
   findings: readonly LoadFinding[],
   { connectionName, handle }: { connectionName: string; handle: string },
): LoadFinding[] {
   const masked = redactSecrets(handle, "operator");
   return findings.filter(
      ({ detail }) =>
         detail?.connection === connectionName && detail.virtualName === masked,
   );
}

function recordListingCount(count: ListingCount): void {
   if (count[0] === "discoveryMs") {
      recordReportDiscoveryDuration(count[1], count[2]);
   } else if (count[0] === "discovery") recordReportDiscovery(count[1]);
   else if (count[0] === "entities") recordEntitiesFindings(count[1]);
   else if (count[0] === "degraded") {
      for (const kind of count[1]) recordEntitiesDegraded(kind);
   } else recordIndexUpstreamsUnknown(count[1]);
}

/** A compile's message as a list answers it: it quotes lines of the file. */
const masked = (message: string | undefined) =>
   message && redactSecrets(message);

export class Package implements LoadGatedPackage {
   private readonly environmentName: string;
   private packageName: string;
   private packageMetadata: ApiPackage;
   private databases: ApiDatabase[];
   /** The inputs that a host's newest record bound again. */
   private readonly healedByHost = new Set<string>();
   private databasesRead?: Promise<ApiDatabase[]>;
   private loadedModels: Map<string, Model> = new Map();
   /** The models of a version that keeps none in memory. Absent: all are loaded. */
   private held: ModelsInUse | undefined;
   private get models(): Map<string, Model> {
      if (this.held) {
         throw new Error("The models of this version are read in withModels.");
      }
      return this.loadedModels;
   }
   private set models(models: Map<string, Model>) {
      this.loadedModels = models;
   }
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
   /** See {@link keepsUntyped}. */
   private keepsUntyped = false;

   /** The read of upstream tables' types that this package's plans use. */
   public upstreamSchemaReader(): ReturnType<typeof upstreamSchemaReader> {
      return upstreamSchemaReader(this.keepsUntyped);
   }
   /** Whether this load captured {@link inputs}' contract, rather than being handed it. */
   private capturedContract = false;
   /** See {@link answerContract}. */
   private answersContract = false;
   /** Whether a check's findings hold here: this copy's own, or the last one's it started from. */
   private inputsChecked = false;
   /**
    * What the serving models read of each input: what a check reads. A new
    * array each time the models are replaced, so a check started before is
    * told from one of the models served now.
    */
   private inputReads: readonly CheckRead[] = [];
   /** What is reported of the version's inputs: {@link standingFindings}, then {@link checkFindings}. */
   private inputFindings: LoadFinding[] = [];
   /** What the load itself found (a refused model file, a contract it could not read), which no check re-reads. */
   private standingFindings: LoadFinding[] = [];
   /** Of each model file of a held version that did not compile, the finding. */
   private refusedFiles: ReadonlyMap<string, LoadFinding> = new Map();
   /** The tables whose types this load's own contract lacks ({@link completeInputContract}). */
   private upstreamTypesUnread: readonly UpstreamTable[] = [];
   /** See {@link missingInputs}. */
   private missing: MissingInputAnswer[] = [];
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
   private readonly allMaterialization = new PackageMaterialization({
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
            (entries as readonly ExtractManifestEntry[]).filter(
               (entry) =>
                  !extractBinderOf(this.malloyConfig)?.isElsewhere(entry),
            ),
            planned,
            Date.now(),
         ),
      extractsBound: (entries) =>
         extractBinderOf(this.malloyConfig)?.entriesBound(
            entries as readonly ExtractManifestEntry[],
         ),
      incompatibleFound: (addresses) => this.incompatibleFound?.(addresses),
      copiesAsIfBuilt: () => this.copiesAsIfBuilt(),
   });
   /** {@link PackageOfVersion.asIfBuilt}, of every table of the plan. */
   private async copiesAsIfBuilt(): Promise<CopiesAsIfBuilt> {
      if (!this.asIfBuilt)
         throw new Error("Nothing says how it would be read.");
      const sources = this.mz.plan.servingPlan()?.sources ?? {};
      const byFile = Map.groupBy(
         Object.entries(sources),
         ([, { modelPath }]) => modelPath ?? "",
      );
      const fields = new Map<string, readonly unknown[]>();
      for (const [modelPath, declared] of byFile) {
         await this.withModels([modelPath], ([model]) => {
            const ids = declared.map(([sourceID]) => sourceID);
            for (const one of fieldsStoredIn(model?.getModelDef(), ids)) {
               fields.set(...one);
            }
         });
      }
      return this.asIfBuilt(previewTablesOf(sources, fields));
   }

   /** The version was bound: reads what is bound now, for those who follow it. */
   public isBoundAnew(): void {
      void this.mz;
   }

   private asIfBuilt: PackageOfVersion["asIfBuilt"];
   private overBuilt: PackageOfVersion["overBuilt"];
   /** {@link PackageToRun.runInputs}. */
   public runInputs: PackageToRun["runInputs"];
   /** {@link PackageOfVersion.incompatibleFound}. */
   private incompatibleFound: PackageOfVersion["incompatibleFound"];
   private fit?: PackageFit;
   private get mz(): PackageMaterialization {
      if (this.held) {
         const { version, errorOf } = this.held;
         const { stored, binding, paths } = version;
         this.allMaterialization.adopt({
            ...(stored &&
               ("failed" in stored ? { failed: stored.failed } : { stored })),
            ...(binding.bound && { bound: binding.bound }),
            copies: binding.copies,
            ...(binding.strings && { strings: binding.strings }),
            readable: (some = paths) => some.every((path) => !errorOf(path)),
            declaredOnSurface: version.listing.declaredOnSurface,
         });
      }
      return this.allMaterialization;
   }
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
    * For each installed model that compiled, the digest of every file it read
    * at that compile, by URL (see {@link compiledFromOf}): what tells a
    * recompile that failed on an unchanged file (a table dropped under it)
    * from one that failed on an author's edit.
    */
   private compiledFrom = new Map<string, ReadonlyMap<string, string>>();
   /**
    * Loads this package again, for a run that found what it reads changed, and
    * answers the copy that serves then. Undefined for a version: what it reads is
    * fixed by its contract.
    */
   public loadAgainForRun?: () => Promise<Package>;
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
   /** Every source the surface lists, by the same identity. Undefined: no surface, all are. */
   private listedSources: ReadonlySet<string> | undefined;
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
      return this.held?.version.binding.servedRevision ?? this.servedRevision;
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

   /**
    * The package-relative paths and patterns that this load may read, of a package that
    * is served from its folder: an edit to such a file is a package reload in watch mode.
    */
   public dataNames: readonly string[] = [];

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
   private surfaceIsIndexModel(paths = this.modelPaths()): boolean {
      const explores = this.packageMetadata.explores;
      return (
         paths.includes(INDEX_MODEL_NAME) &&
         explores?.length === 1 &&
         explores[0] === INDEX_MODEL_NAME
      );
   }

   /** The declared explore set, or null when discovery is uncurated. */
   private exploreSet(): Set<string> | null {
      const explores = this.packageMetadata.explores;
      return explores && explores.length > 0 ? new Set(explores) : null;
   }

   /** The path of every model file, one that did not compile too. */
   private modelPaths(): readonly string[] {
      return this.held?.version.paths ?? [...this.models.keys()];
   }

   /** The model at `modelPath`: of a version that keeps none in memory, one that is in use now. */
   private modelNow(modelPath: string): Model | undefined {
      return this.held
         ? this.held.inUse(modelPath)
         : this.models.get(modelPath);
   }

   /** Decide discovery curation (`explores` listing, `export {}` filtering) for every model. */
   private applyDiscoveryPolicyToModels(): void {
      this.modelPolicy.setDiscoveryCuration(this.exploresDeclared());
   }

   /** Whether a caller may query this source or query of a model file; taken so where the file is not known. */
   private isPublished(name: string, modelPath: string | undefined): boolean {
      const surface = this.publishedSurface();
      if (!surface || modelPath === undefined) return true;
      const file = surface.find((each) => each.modelPath === modelPath);
      return !!file && [...file.names, ...file.queries].includes(name);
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
      if (this.held) {
         const names = (exported: readonly ExportedDefinition[]) =>
            exported.map(({ name }) => name);
         for (const file of this.held.version.surfaceFiles()) {
            const { path: modelPath, report } = file;
            if (!modelPath.endsWith(MODEL_FILE_SUFFIX)) continue;
            if (!exploreSet.has(modelPath) || report) continue;
            const { sources, queries } = file.exports();
            out.push({
               modelPath,
               names: names(sources),
               queries: names(queries),
            });
         }
         return out;
      }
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
      if (this.held) return;
      // Requires applyDiscoveryPolicyToModels first, for export curation.
      const files = [...this.models].map(([path, model]): SurfaceFile => {
         const defined = (
            entries: readonly { name?: string }[] | undefined,
         ): ExportedDefinition[] =>
            (entries ?? []).flatMap(({ name }) =>
               name ? [{ name, identity: model.definitionIdentity(name) }] : [],
            );
         return {
            path,
            exports: () => ({
               sources: defined(model.getSources()),
               queries: defined(model.getQueries()),
            }),
            // A `.malloynb` is a notebook by its format, not a report.
            report: path.endsWith(MODEL_FILE_SUFFIX)
               ? this.reports.get(path)
               : undefined,
         };
      });
      const surface = this.surfaceOf(files);
      this.modelPolicy.setQueryBoundaries(surface.boundaries);
      this.servedSourceAddresses = surface.sourceAddresses;
      this.listedSources = surface.listedSources;
   }

   private surfaceOf(files: readonly SurfaceFile[], paths = this.modelPaths()) {
      return publishedSurface(files, {
         mode:
            this.packageMetadata.queryableSources === "all"
               ? "all"
               : "declared",
         explores: this.exploreSet(),
         indexModel: this.surfaceIsIndexModel(paths),
      });
   }

   /**
    * Give each Model a lookup from a `file://` URL to a sibling model's own
    * `ModelDef` (see `SiblingModelDefResolver` in `../governance/filter_binding_guard` for
    * why). Rebuilt whenever `this.models` is replaced, so it never resolves
    * against a stale set.
    */
   /** Each model reads this copy's input verdicts as a query runs (docs/inputs.md, §5). */
   private applyInputRefusalsToModels(): void {
      if (this.held) return;
      for (const [modelPath, model] of this.models) {
         // A model built outside a load (a spec's double) may not take them.
         model.setInputRefusals?.(() => this.verdictsNow());
         this.askPermitsFor(modelPath, model);
      }
   }

   private askPermitsFor(modelPath: string, model: Model): void {
      const { permits } = this;
      if (!permits) {
         model.setAskFit?.(() => {
            const { fit } = this;
            return !fit || fit.isWhole()
               ? undefined
               : (...of) => fit.ask(...of);
         });
         return;
      }
      model.setAskPermit?.(
         async (compiled, { pinned, ...asker }) => {
            const { queried = "query" } = asker;
            if (asker.runs) this.originChecks?.noteQuery();
            const refused = this.refusedByHost(compiled, queried);
            if (asker.runs) await this.refuseCopiesThatDiffer(compiled);
            return refused
               ? { refused }
               : await permits.forQuery(compiled, {
                    ...asker,
                    modelPath,
                    declares: (name) =>
                       Object.hasOwn(model.getModelDef()?.contents ?? {}, name),
                    isStored: (connectionName, handle) =>
                       pinned !== undefined &&
                       isBoundIn(pinned, connectionName, handle),
                 });
         },
         // The query has failed already, and gets its own error.
         (compiled) =>
            void compiled().then(
               (query) => permits.noteRejected(query),
               () => {},
            ),
      );
   }

   /**
    * Throws for a copy that a build has given other columns than the contract's. As
    * with any input, one that a source holds counts, whether the query uses it or not.
    */
   private async refuseCopiesThatDiffer({
      query,
      contents,
   }: CompiledQuery): Promise<void> {
      const copies = Object.entries(this.held?.version.listing.copies ?? {});
      if (copies.length === 0) return;
      const reached = relationsReached(query, contents);
      const binder = extractBinderOf(this.malloyConfig);
      for (const [target, { key }] of copies) {
         if (!reached.has(key)) continue;
         const refusal = await binder?.servedCopyRefusal(target);
         if (refusal) throw refusal;
      }
   }

   /** The finding of an input that `compiled` reads and the host's binding record refuses. */
   private refusedByHost(
      { query, contents, asWritten }: CompiledQuery,
      sourceName: string,
   ): LoadFinding | undefined {
      const refusal = refusalOf(
         query,
         contents,
         this.verdictsNow() ?? new Map(),
         { asWritten },
      );
      return (
         refusal &&
         (refusalFindingFor(refusal.verdict, sourceName)?.finding ??
            refusal.finding)
      );
   }

   private applySiblingModelResolverToModels(): void {
      if (this.held) return;
      const byUrl = new Map<string, Model>();
      for (const [modelPath, model] of this.models) {
         byUrl.set(compileURL(modelPath).href, model);
      }
      this.modelPolicy.setSiblingModelDefResolver(
         // An import may spell the package's own absolute path.
         (url: string): ModelDef | undefined =>
            byUrl
               .get(fileKey(inCompileFolder(url, this.packagePath)))
               ?.getModelDef(),
      );
   }

   /** The files of the package in `folder`, for {@link servedFrom}. Throws where it is no package. */
   public static async inventoryToServe(
      folder: string,
   ): ReturnType<typeof Package.treeInventory> {
      assertSafeEnvironmentPath(folder);
      await Package.validatePackageManifestExistsOrThrowError(folder);
      return Package.treeInventory(folder);
   }

   /** Refuses a package whose publisher.json is missing, or is no JSON object. */
   public static async refuseUnreadableManifest(folder: string): Promise<void> {
      await Package.validatePackageManifestExistsOrThrowError(folder);
      const read = await readPackageManifest(folder);
      if (!("manifest" in read)) throw manifestProblemError(read);
   }

   /** `files`: what the folder held before the models that it answers from were compiled. */
   public servedFrom(files: Map<string, string> | undefined): void {
      this.treeInventoryAtLoad = files;
   }

   /** The package's API metadata as the worker read it from publisher.json. */
   private static packageConfigFromOutcome(
      environmentName: string,
      packageName: string,
      outcome: Pick<LoadPackageOutcome, "packageMetadata">,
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
      const callerVisible = (err: Error) =>
         callerVisibleError(err, packagePath);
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
                  `(${redactSecrets(errMessage(hydrateErr))}), so its render-tag and dashboard findings ` +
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
         const failed: { modelPath: string; problems: unknown[] }[] = [];
         for (const { modelPath, compilationError: error } of outcome.models) {
            if (!error) continue;
            const problems =
               error.malloyProblems && error.malloyProblems.length > 0
                  ? await problemsInText(
                       error.malloyProblems as LogMessage[],
                       (url) =>
                          readPackageURL(packagePath, url).catch(
                             () => undefined,
                          ),
                    )
                  : [{ severity: "error", message: error.message }];
            failed.push({ modelPath, problems });
         }
         return failed;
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
    * What a version shows of itself, and why its models may not be published, over
    * the models of its saves. Compiles no model file. It has each connection's name
    * and dialect only, and leaves out what only a connection can refuse.
    */
   public static async listVersion({
      environmentName,
      packageName,
      folder,
      paths,
      files,
      dialects,
      stored,
      extractTargets,
      inputs,
      dryRun = false,
      judgeAuthorSql = Package.authorSqlVerdict,
   }: VersionToList & {
      /** Asked of the main thread by a load worker, which opens no DuckDB. */
      judgeAuthorSql?: JudgeAuthorSql;
   }): Promise<ListedVersion> {
      const config = Package.toMalloyConfig(dialects);
      const { walked, ...packageMetadata } = await readPackageMetadata(
         folder,
         paths,
         {
            bundledSkillNames: BUNDLED_SKILL_NAMES,
            walk: async (declaration) =>
               walkWorkflows({
                  packagePath: folder,
                  declaration,
                  bundledSkillNames: BUNDLED_SKILL_NAMES,
                  withShas: true,
               }),
         },
      );
      // A start asks it of the listing, for a server may have one at its publish alone.
      const retrieval = packageMetadata.retrieval ?? DEFAULT_PACKAGE_RETRIEVAL;
      const policy = new PackageModelPolicy();
      const models = new Map<string, Model>();
      const plans = new Map<string, ModelEntitiesPlan>();
      const tagWarnings: ApiPackageWarning[] = [];
      const nameProblems: PersistNameProblem[] = [];
      const yielder = createEventLoopYielder();
      const reads = new ColumnReads();
      const failed = (modelPath: string, error: Error) =>
         Model.fromCompilationError(
            packageName,
            modelPath,
            isMalloynbPath(modelPath) ? "notebook" : "model",
            callerVisibleError(error, folder),
            { policy: policy.forModel(modelPath) },
         );
      const modelReads = new Map<
         string,
         Pick<ModelReads, "reaches" | "ruled">
      >();
      for await (const file of files) {
         const { path: modelPath, compiled, renderTags } = file;
         await yielder.maybeYield();
         if (!compiled) {
            const error = new Error(
               "The tables that it reads could not be read.",
            );
            models.set(modelPath, failed(modelPath, error));
            continue;
         }
         if (compiled.compilationError) {
            const error = Model.deserializeCompilationError(
               compiled.compilationError,
            );
            models.set(modelPath, failed(modelPath, error));
            continue;
         }
         const model = Model.fromSerialized(
            packageName,
            folder,
            config,
            compiled,
            { policy: policy.forModel(modelPath) },
         );
         if (compiled.governsAccess !== undefined) {
            noteGovernsAccess(model.getModelDef(), compiled.governsAccess);
         }
         models.set(modelPath, model);
         // Without it, a source with an access rule would list as one with none.
         if (!file.reads) {
            throw new Error(`What ${modelPath} reads was not worked out.`);
         }
         modelReads.set(modelPath, file.reads);
         // The cells of a notebook too, each over its own model.
         for (const modelDef of [
            compiled.modelDef,
            ...(compiled.notebookCells ?? []).map(cellModelDef),
         ]) {
            await reads.addModelInTurns(modelDef, { surface: "all" }, yielder);
         }
         if (compiled.entities) {
            // It names its files by their paths in the package alone.
            plans.set(modelPath, { ...compiled.entities, packageRoot: folder });
         }
         if (modelPath.endsWith(MODEL_FILE_SUFFIX)) {
            nameProblems.push(
               ...persistNameProblems(
                  compiled.modelSourceText ?? "",
                  modelPath,
               ),
            );
         }
         for (const finding of renderTags) {
            tagWarnings.push({
               model: modelPath,
               ...finding,
               code: RENDER_TAG_CODE,
            });
         }
      }
      const pkg = new Package(
         environmentName,
         packageName,
         folder,
         Package.packageConfigFromOutcome(environmentName, packageName, {
            packageMetadata,
         }),
         [],
         models,
         config,
         policy,
      );
      pkg.dryRun = dryRun;
      pkg.persistNameProblems = nameProblems;
      const targets = extractTargets?.() ?? [];
      const targetAt = (connectionName: string, handle: string) => {
         const target = targets.find(
            ({ connection, table }) =>
               connection === connectionName &&
               savedTargetPath(table) === handle,
         );
         // As the model declares it.
         return (
            target && { handle: target.table, extractTarget: true as const }
         );
      };
      pkg.inputReads = Array.from(
         reads.inputs.values(),
         ({
            connectionName,
            handle,
            kind,
            sources,
            plainSources,
            typeConflicts,
         }) => ({
            connectionName,
            handle,
            kind,
            sources: [...sources].sort(),
            ...(plainSources ? { plainSources: [...plainSources].sort() } : {}),
            ...(typeConflicts?.length
               ? { typeConflicts: [...typeConflicts] }
               : {}),
            ...targetAt(connectionName, handle),
         }),
      );
      pkg.sourceContentSha = await contentShaOf(folder, paths, walked!);
      await yielder.maybeYield();
      const counts: ListingCount[] = [];
      pkg.listingCounts = counts;
      const { discoveryMs, lintMs } = await pkg.discoverReports("load");
      pkg.renderTagWarnings = pkg.surfacedRenderTagWarnings(tagWarnings);
      await yielder.maybeYield();
      const entitiesFrom = performance.now();
      const degraded: EntitiesDegradation[] = [];
      await collectEntitiesDegraded(degraded, () => pkg.computeEntities(plans));
      if (degraded.length > 0) counts.push(["degraded", degraded]);
      const entitiesMs = performance.now() - entitiesFrom;
      if (stored && "plan" in stored) {
         pkg.tellUnknownUpstreams(
            unknownUpstreams(stored.indexes, stored.plan),
         );
      }
      await yielder.maybeYield();
      const refusals = await pkg.loadRefusals(stored, targets, judgeAuthorSql);
      await yielder.maybeYield();
      const listing = await pkg.listing(modelReads, yielder);
      const readWithRules = new Set<string>();
      for (const { reaches, ruled } of modelReads.values()) {
         for (const name of ruled) {
            for (const key of reaches[name] ?? []) readWithRules.add(key);
         }
      }
      const copies = Object.fromEntries(
         targets.flatMap(({ connection, table }) => {
            const handle = savedTargetPath(table);
            const read = inputs?.find(
               (input) =>
                  input.kind === "table" &&
                  input.connection === connection &&
                  (input.schema as Partial<TableSourceDef> | null)
                     ?.tablePath === handle,
            );
            const key = inputKey(connection, handle);
            const hasRule = readWithRules.has(key);
            const declared = `${connection}.${table}`.toLowerCase();
            return read?.schema
               ? [[declared, { key, schema: read.schema, hasRule }] as const]
               : [];
         }),
      );
      return {
         listing: {
            ...listing,
            copies,
            refusals,
            ...(requiresLlm(retrieval) && { needsLlm: LLM_REQUIRED }),
         },
         invalidExplores: pkg.formatInvalidExplores(),
         refusals,
         retrieval,
         authorSql: pkg.authorSqlOfModels(),
         workflowsRead: packageMetadata.workflowsRead!,
         counts,
         ms: { discovery: discoveryMs, lint: lintMs, entities: entitiesMs },
      };
   }

   /**
    * {@link listVersion} on a package-load worker, over saves that are on disk. What
    * a setting or a connection decides is judged here, never there. A worker that
    * fails fails the listing: nothing lists a version on this thread instead.
    */
   public static async listOnWorker(
      job: ListingJob,
      {
         connections,
         signal,
         background,
      }: {
         /** The package's, for a new publish: their settings say what its authors' SQL may read. */
         connections?: MalloyConfig;
         signal?: AbortSignal;
         /** Nobody waits for it (a start's kept version): see {@link MakeSavesJob.background}. */
         background?: boolean;
      } = {},
   ): Promise<Pick<ListedVersion, "listing" | "refusals" | "invalidExplores">> {
      enterLoadPhase("describing the compiled package");
      // The models are compiled and saved: what follows is no part of making them ready.
      const times = packageLoadTimes();
      times?.modelsReady();
      const { packageName, folder } = job;
      const asked = getPackageLoadPool().listVersion(
         { packageName, signal, background },
         job,
         (authorSql, stopped) =>
            Package.authorSqlVerdict(
               authorSql as AuthorSqlOfModels,
               undefined,
               stopped,
            ),
      ) as Promise<ListedVersion>;
      // The pool's own failure (a worker that exited, a pool that stops) is a
      // 503 to whoever waits, and is left as it is where nobody does, so that a
      // start tries an exited worker again. What the listing itself threw is
      // not the pool's: it comes through as it would from this thread.
      const { listing, refusals, invalidExplores, ...told } = await asked.catch(
         (error: unknown) =>
            background || wasThrownInWorker(error)
               ? Promise.reject(error)
               : loadOutcomeOrThrow(
                    Promise.reject<ListedVersion>(error),
                    signal,
                 ),
      );
      if (connections) {
         assertRequiredStagesAvailable(told.retrieval, operatorLlmConfigured());
      }
      Package.lastWalk = {
         folder,
         sourceContentSha: listing.sourceContentSha,
         workflowsRead: told.workflowsRead,
      };
      for (const phase of ["discovery", "lint", "entities"] as const) {
         times?.add(phase, told.ms[phase]);
      }
      told.counts.forEach(recordListingCount);
      const authorSql = connections
         ? (
              await Package.authorSqlVerdict(told.authorSql, (name) =>
                 connections.connections.lookupConnection(name),
              )
           ).refusals
         : "";
      return {
         listing,
         invalidExplores,
         refusals: [...new Set([...authorSql.split("\n"), ...refusals])].filter(
            Boolean,
         ),
      };
   }

   /** While a version is listed: what it counts, for the thread that has the metrics. */
   private listingCounts?: ListingCount[];

   private count(count: ListingCount): void {
      if (this.listingCounts) this.listingCounts.push(count);
      else recordListingCount(count);
   }

   /**
    * What the last listing read of skill sets and workflows, until the package
    * of that version takes it: a load reads them once.
    */
   private static lastWalk?: {
      folder: string;
      sourceContentSha: string;
      workflowsRead: WorkflowsRead;
   };

   private static walkOf =
      (packageName: string, folder: string) => (declaration: unknown) =>
         loadOutcomeOrThrow(
            getPackageLoadPool().walkWorkflows(
               { packageName },
               {
                  packagePath: folder,
                  declaration,
                  bundledSkillNames: BUNDLED_SKILL_NAMES,
                  withShas: false,
               },
            ),
         );

   /**
    * The package of a version that keeps no model in memory: it lists from the
    * version's listing, and reads a model only in {@link withModels}. It compiles
    * nothing and opens no connection. What depends on the tables that are bound is
    * asked of `version` at each call, so one package serves the version through every
    * bind.
    */
   public static async ofVersion({
      environmentName,
      packageName,
      versionId,
      folder,
      files,
      connections,
      version,
      dryRun = false,
      contract,
      storedContract,
      needsTypes,
      lacksContract,
      typesUnread = [],
      missingInputs = [],
      ofInputs = [],
      unreadContract,
      permits,
      extracts,
      incompatibleFound,
      compiledFor,
      fit,
      asIfBuilt,
      overBuilt,
      runInputs,
      isBuilding,
      origins,
   }: PackageOfVersion): Promise<Package> {
      const { sourceContentSha } = version.listing;
      const { walked: _, ...packageMetadata } = await readPackageMetadata(
         folder,
         version.paths,
         {
            bundledSkillNames: BUNDLED_SKILL_NAMES,
            walk: async (declaration) => {
               const last = Package.lastWalk;
               if (
                  last?.folder !== folder ||
                  last.sourceContentSha !== sourceContentSha
               ) {
                  return Package.walkOf(packageName, folder)(declaration);
               }
               Package.lastWalk = undefined;
               return { ...last, contentShas: new Map() };
            },
         },
      );
      const pkg: Package = new Package(
         environmentName,
         packageName,
         folder,
         {
            ...Package.packageConfigFromOutcome(environmentName, packageName, {
               packageMetadata,
            }),
            ...(versionId !== undefined && { versionId }),
         },
         [],
         new Map(),
         Package.buildPackageMalloyConfig(
            folder,
            typeof connections === "function"
               ? connections
               : () => Package.toMalloyConfig(connections),
            extracts && {
               packageName,
               environment: withVersionExtracts(
                  extracts,
                  origins && {
                     ...(contract && { contract }),
                     check: "later",
                     lastCheck: {
                        checkedAt: "",
                        findings: [],
                        extracts: origins.last,
                     },
                  },
                  undefined,
                  version.liveCheck,
               ),
            },
            () => isBuilding?.() === true || pkg.servesTablesFromItsSandbox(),
         ),
      );
      pkg.dryRun = dryRun;
      pkg.incompatibleFound = incompatibleFound;
      if (fit && compiledFor && !permits) {
         pkg.fit = new PackageFit({
            fit,
            compiledFor,
            environment: environmentName,
            package: packageName,
         });
      }
      pkg.asIfBuilt = asIfBuilt;
      pkg.overBuilt = overBuilt;
      pkg.runInputs =
         runInputs &&
         ((signal, of) =>
            runInputs(signal, pkg.mz.boundTables().boundExtractEntries(), of));
      pkg.versionFiles = files;
      pkg.keepsUntyped = keepsUntyped(versionId, {
         contract,
         isNewPublish: needsTypes,
      });
      pkg.inputs = contract && { contract };
      pkg.storedContract = storedContract;
      pkg.upstreamTypesUnread = typesUnread;
      pkg.missing = missingInputs;
      pkg.inputReads = version.listing.readers;
      if (permits) pkg.usePermits({ ...permits, facts: version.authorSql });
      pkg.hold(version, packageMetadata);
      const unlike = unreadContract
         ? contractUnreadable(unreadContract.why, unreadContract.inputs)
         : lacksContract
           ? contractAbsent("no_location")
           : undefined;
      const large =
         contract && versionId !== undefined
            ? contractLarge(contract, settings.get("contractLargeColumns"))
            : undefined;
      for (const finding of [unlike, large, ...ofInputs]) {
         if (finding) {
            pkg.standingFindings.push(pkg.finished(finding, new Date()));
         }
      }
      pkg.inputFindings = [...pkg.standingFindings];
      await pkg.serveExtracts({ dryRun });
      if (origins) await pkg.askOrigins(origins);
      return pkg;
   }

   private hold(
      version: VersionToServe,
      packageMetadata: LoadPackageOutcome["packageMetadata"],
   ): void {
      const { listing } = version;
      this.reportFiles = new Map(
         listing.reports.map(({ path, status, name, report }) => [
            path,
            {
               status,
               name,
               ...(report && {
                  report: {
                     path,
                     name,
                     layout: report.layout,
                     manifest: report.manifest,
                  },
               }),
            },
         ]),
      );
      this.reports = new Map(
         Array.from(this.reportFiles).flatMap(([path, { report }]) =>
            report ? [[path, report]] : [],
         ),
      );
      // A listing that was saved holds the message as the compile gave it.
      this.entities = Object.freeze(
         listing.entities.map((model) =>
            model.error === undefined
               ? model
               : { ...model, error: redactSecrets(model.error) },
         ),
      );
      this.renderTagWarnings = listing.warnings.renderTags;
      this.entitiesWarnings = listing.warnings.entities;
      this.readerWarnings = listing.warnings.notebookCells as ReportWarning[];
      this.reportWarnings = listing.warnings.reports as ReportWarning[];
      const { boundaries, sourceAddresses, listedSources } = this.surfaceOf(
         version.surfaceFiles(),
         version.paths,
      );
      this.servedSourceAddresses = sourceAddresses;
      this.listedSources = listedSources;
      const folder = this.packagePath;
      this.held = new ModelsInUse({
         version,
         errorOf: (path) => {
            const finding = this.refusedFiles.get(path);
            if (finding) return new ModelRefusedError(path, finding);
            const error = version.errorOf(path);
            return error && callerVisibleError(error, folder);
         },
         curated: this.exploresDeclared(),
         boundaries,
         pathOf: this.pathByImportUrl(version.paths),
         serve: (policy, binding) => this.mz.serveBinding(policy, binding),
         hydrate: (path, used, from) => this.hydrate(path, used, from),
         failed: (path, error, policy) =>
            Model.fromCompilationError(
               this.packageName,
               path,
               isMalloynbPath(path) ? "notebook" : "model",
               error,
               { policy: policy.forModel(path) },
            ),
      });
      this.adoptOutcomeMetadata({
         packageMetadata,
         sourceContentSha: listing.sourceContentSha,
      });
      this.tellHeldCompile(version);
   }

   /** How the compile of a held version ended, and each file that it refused. */
   private tellHeldCompile(version: VersionToServe): void {
      const at = new Date();
      const errors = version.paths.flatMap((path) => {
         const error = version.errorOf(path);
         return error
            ? { path, error: callerVisibleError(error, this.packagePath) }
            : [];
      });
      this.compiledFromContract = true;
      // A file that is refused for an input says nothing of the package's text.
      this.compile = compileOf(errors.map(({ error }) => error)).ended ?? {
         result: "unread",
         finishedAt: at,
      };
      this.refusedFiles = new Map(
         errors.flatMap(({ path, error }) =>
            error instanceof ModelCompilationError && !error.isInputUnread
               ? [
                    [
                       path,
                       this.finished(
                          fileRefused(
                             path,
                             {
                                message: error.message,
                                problems: error.problems ?? [],
                             },
                             this.packagePath,
                          ),
                          at,
                       ),
                    ] as const,
                 ]
               : [],
         ),
      );
      this.standingFindings = [...this.refusedFiles.values()];
      if (this.compile.result === "failed") {
         this.compile = failedCompile(findingLines(this.standingFindings));
      }
      this.inputFindings = [...this.standingFindings];
   }

   private hydrate(
      path: string,
      { compiled, facts, shareQueryModel }: ModelInUse,
      {
         policy,
         binding,
      }: { policy: PackageModelPolicy; binding: BindingToServe },
   ): Model {
      const modelPolicy = policy.forModel(path);
      const model = Model.fromSerialized(
         this.packageName,
         this.packagePath,
         this.malloyConfig,
         compiled,
         {
            policy: modelPolicy,
            skipAuthorizeWarningLog: true,
            shareQueryModel,
         },
      );
      if (compiled.governsAccess !== undefined) {
         noteGovernsAccess(model.getModelDef(), compiled.governsAccess);
      }
      if (
         this.reports.get(path)?.layout === "linear" &&
         compiled.modelSourceText !== undefined
      ) {
         model.attachServedNotebookCells(compiled.modelSourceText);
      }
      this.mz.serveModel(model, facts, binding, (url) =>
         modelPolicy.siblingModelDefResolver()?.(url),
      );
      this.askPermitsFor(path, model);
      return model;
   }

   /** What this package shows of itself, worked out over all its models. */
   private async listing(
      modelReads: ReadonlyMap<string, Pick<ModelReads, "reaches" | "ruled">>,
      yielder: EventLoopYielder,
   ): Promise<Omit<VersionListing, "refusals">> {
      const classification = this.getClassificationSummary();
      const reaches: VersionListing["reaches"] = {};
      const columnsRead: NonNullable<VersionListing["columnsRead"]> = {};
      for (const [path, model] of this.models) {
         const reads = modelReads.get(path);
         // Absent: the file has no model.
         reaches[path] = reads?.reaches ?? {};
         columnsRead[path] = await columnsBySource(
            { contents: model.getModelDef()?.contents ?? {} },
            new Set(reads?.ruled),
            (name) => this.isPublished(name, path),
            yielder,
         );
      }
      await yielder.maybeYield();
      return {
         entities: [...(this.entities ?? [])],
         ...(classification && { classification }),
         reports: Array.from(
            this.reportFiles,
            ([path, { status, name, report }]) => ({
               path,
               status,
               name,
               ...(report && { report: this.listedReport(report) }),
            }),
         ),
         imports: Object.fromEntries(
            Array.from(this.models.keys(), (path) => [
               path,
               this.importedModelPaths(path),
            ]),
         ),
         readers: this.inputReads
            .map(
               ({
                  connectionName,
                  handle,
                  kind,
                  sources,
                  plainSources,
                  typeConflicts,
                  extractTarget,
               }) => ({
                  connectionName,
                  handle,
                  kind,
                  sources,
                  ...(plainSources && { plainSources }),
                  ...(typeConflicts && { typeConflicts }),
                  ...(extractTarget && { extractTarget }),
               }),
            )
            .sort((a, b) =>
               inputKey(a.connectionName, a.handle) <
               inputKey(b.connectionName, b.handle)
                  ? -1
                  : 1,
            ),
         reaches,
         columnsRead,
         published: this.published(),
         curation: this.curationFiles(),
         declaredOnSurface: this.mz.declaredOnSurface(),
         mayGate: this.anyModelMayGate(),
         sourceContentSha: this.sourceContentSha,
         queryMetadata: {
            declarations: this.queryMetadataDeclarations(),
            effectiveMerges: this.queryMetadataEffectiveMerges(),
         },
         physicalTableReads: this.physicalTableReads(),
         warnings: {
            renderTags: this.renderTagWarnings,
            entities: this.entitiesWarnings,
            notebookCells: this.readerWarnings,
            reports: this.reportWarnings,
            nearMisses: this.nearMissWarnings(),
            models: this.modelWarnings(),
            oldDuckDBSql: this.duckDBOldSqlWarnings(),
            authorSql: this.authorSqlWarnings,
            brokenSurface: this.brokenSurfaceWarnings(),
         },
      };
   }

   /** See {@link VersionListing.refusals}, in the order a load says them. */
   private async loadRefusals(
      stored: VersionToList["stored"],
      extractTargets: readonly ExtractQueryTarget[],
      judgeAuthorSql: JudgeAuthorSql,
   ): Promise<string[]> {
      const planned = stored && !("failed" in stored) ? stored : undefined;
      const { materialization, scope } = this.packageMetadata;
      const annotations = planned
         ? loadVerdictOfPlan(
              {
                 ...planned.plan,
                 modelGateLines: {
                    nearMiss: this.mz.nearMissLines(),
                    nameProblems: this.persistNameProblems,
                 },
              },
              {
                 versionScoped: scope === "version",
                 materialization,
                 indexes: planned.indexFreshness,
              },
           ).refusals
         : withNameProblems(
              this.persistNameProblems,
              this.mz.nearMissLines(),
           ).split("\n");
      const ceilings = await this.prepareCeilingQueries();
      const authorSql = await this.judgeAuthorSql(judgeAuthorSql);
      return [
         ...authorSql.split("\n"),
         ...this.formatExtractRefined(extractTargets),
         ...annotations,
         this.formatArrayQueryJoins(),
         this.formatClassificationLeaks(),
         this.formatCarriesCeilingLeaks(ceilings),
      ].filter(Boolean);
   }

   /**
    * The version's input contract: the one this load captured, or the stored
    * one it was handed; undefined when it has none.
    */
   public getInputContract(): VersionContract | undefined {
      return this.inputs?.contract;
   }

   /** See {@link PackageOfVersion.storedContract}. */
   private storedContract?: VersionContract;

   /** The input contract as its host knows it, which no edit of a connection changes. */
   public getStoredContract(): VersionContract | undefined {
      return this.storedContract ?? this.getInputContract();
   }

   /** Where `input`, of {@link getStoredContract}, is read now. */
   public placesOfInput(input: InputContract): string[] {
      const now = this.getInputContract();
      return this.storedContract && now
         ? placesNow(input, now)
         : [input.handle];
   }

   private verdictsMoved?: {
      of: ReadonlyMap<string, InputVerdict>;
      now: ReadonlyMap<string, InputVerdict>;
   };

   /**
    * {@link inputVerdicts}, which are by the names of the contract in the store, by the
    * tables that those are read at now: a host's refusal goes with the name.
    */
   private verdictsNow(): ReadonlyMap<string, InputVerdict> | undefined {
      const of = this.inputVerdicts;
      if (!of || !this.storedContract) return of;
      if (this.verdictsMoved?.of !== of) {
         const now = new Map(of);
         for (const input of this.storedContract.inputs) {
            const { connectionName, handle } = input;
            const verdict = of.get(inputKey(connectionName, handle));
            if (verdict?.verdict !== "refused") continue;
            for (const place of this.placesOfInput(input)) {
               now.set(inputKey(connectionName, place), verdict);
            }
         }
         this.verdictsMoved = { of, now };
      }
      return this.verdictsMoved.now;
   }

   /** The rows of `permits` by the names of the contract in the store, each as it stands where it is read now. */
   private rowsByStored(permits: VersionPermits, found: LoadFinding[]) {
      const stored = this.getStoredContract()!;
      const rows = inputRowsOf(stored);
      return stored.inputs.map((input, i) => {
         const row = rows[i]!;
         const at = permits.withStanding(
            this.placesOfInput(input).map((handle) => ({
               ...row,
               handle,
               ...(row.relation !== undefined && { relation: handle }),
            })),
         );
         const now = at.find(({ state }) => state === "broken") ?? at[0]!;
         const virtualName = redactSecrets(row.handle, "operator");
         return this.toldOfInput(
            { ...now, handle: row.handle },
            findingsOn(found, now).map((finding) => ({
               ...finding,
               detail: { ...finding.detail, virtualName },
            })),
            now.handle,
         );
      });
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
      const { permits } = this;
      if (permits) {
         const found = this.findingsOfChecks(permits);
         return {
            ...this.contractAnswer(this.getStoredContract()!),
            inputs: this.rowsByStored(permits, found).map(shownInputRow),
         };
      }
      const checked = this.inputsChecked;
      return {
         ...this.contractAnswer(this.getStoredContract()!),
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
            if (!checked && !verdict) return shownInputRow(bound);
            const own = this.inputFindings.filter(
               (f) =>
                  f.detail?.virtualName === row.handle &&
                  f.detail?.connection === row.connectionName,
            );
            // A refusal a host's binding record set carries its own findings.
            const recorded = (verdict?.findings ?? []).filter(
               (f) => !own.some((o) => o.id === f.id),
            );
            return shownInputRow({ ...bound, findings: [...own, ...recorded] });
         }),
      };
   }

   /** What a publish answers of the inputs that it could not read; nothing when it read them all. */
   public missingInputs(): { missingInputs?: MissingInputAnswer[] } {
      return this.missing.length > 0 ? { missingInputs: this.missing } : {};
   }

   /**
    * The contract's part of {@link inputsAnswer}. The load that captured it
    * returns it in both forms too, for a host to keep (docs/inputs.md, §2);
    * its handles are then the same in each part of the answer.
    */
   private contractAnswer(contract: VersionContract) {
      const inferredContracts = inferredContractsOf(contract);
      return this.capturedContract || this.answersContract
         ? { inferredContracts, contract: contractForms(contract) }
         : {
              inferredContracts: inferredContracts.map((one) => ({
                 ...one,
                 handle: redactSecrets(one.handle, "operator"),
              })),
           };
   }

   /**
    * Checks every input of the version now, for `POST …/checks`, and the origins of its
    * extracts unless `origins` is false; false when no permits are asked.
    */
   public async checkInputs({ origins = true } = {}): Promise<boolean> {
      await Promise.all([
         this.permits?.checkAll(),
         origins ? this.originChecks?.check() : undefined,
      ]);
      return this.permits !== undefined;
   }

   /** Of a version that declares extracts. */
   private originChecks: OriginChecks | undefined;

   private async askOrigins({
      asksNow,
      edits,
      keep,
   }: NonNullable<PackageOfVersion["origins"]>): Promise<void> {
      const binder = extractBinderOf(this.malloyConfig);
      if (!(await binder?.declaresExtracts()) || !binder) return;
      let isKept = !asksNow;
      this.keepOriginFindings = async () => {
         isKept = true;
         await keep(binder.originFindingsByAddress());
      };
      this.originChecks = new OriginChecks({
         packageName: this.packageName,
         versionId: this.getVersionId(),
         binder,
         intervalMs: () => settings.get("inputs.checkIntervalSeconds") * 1000,
         edits,
         found: async (changed) => {
            if (changed) await this.refreshExtracts();
            else if ((await this.replanMovedExtracts()).length === 0) {
               await this.refreshExtractStatuses();
            }
            if (changed && isKept) await this.keepOriginFindings?.();
         },
      });
      if (asksNow) await this.originChecks.check();
   }

   /** Keeps what its publish found of its extracts' origins, once its row is written. */
   public keepOriginFindings: (() => Promise<void>) | undefined;

   /** What `/status` says of this copy's inputs, from one look at how they stand. */
   public problemsForStatus(): {
      findings: readonly LoadFinding[];
      degraded: ReturnType<Package["degradedForStatus"]>;
   } {
      const now = this.inputsNow();
      return {
         findings: this.getInputFindings(now),
         degraded: this.degradedForStatus(now.refused),
      };
   }

   /** What the checks say of the inputs now, and which of them are refused. */
   private inputsNow(): InputsNow {
      const ofChecks = this.permits && this.findingsOfChecks(this.permits);
      return { ofChecks, refused: this.refusedInputs(ofChecks) };
   }

   /** The binding check's findings at this load (docs/inputs.md, §4); reported only. */
   public getInputFindings(now = this.inputsNow()): readonly LoadFinding[] {
      const bound = [
         ...this.storedWidenedFindings(),
         ...this.entryMissingFindings(),
      ];
      const { permits } = this;
      if (permits) {
         return [
            // What the load said of an input holds until the checks say it.
            ...this.inputFindings.filter((f) => !isToldByChecks(f)),
            ...(now.ofChecks ?? []),
            ...this.typeConflictFindings(permits.loadedAt),
            ...this.nothingServedFinding(now),
            ...bound,
         ];
      }
      const told = [...this.nothingServedFinding(now), ...bound];
      return told.length > 0
         ? [...this.inputFindings, ...told]
         : this.inputFindings;
   }

   /** `row`, as the checks say it stands, with what they and a host's record found of it. */
   private toldOfInput(
      row: InputRowWire & { state?: string },
      found: readonly LoadFinding[],
      /** Where it is read now. */
      place = row.handle,
   ): InputRowWire & { findings?: LoadFinding[] } {
      const key = inputKey(row.connectionName, row.handle);
      const byHost =
         this.inputVerdicts?.get(key) ??
         this.verdictsNow()?.get(inputKey(row.connectionName, place));
      const own = findingsOn(found, row);
      const isChecked = row.state === "bound" || row.state === "broken";
      if (!byHost && !isChecked && own.length === 0) return row;
      const findings = [...own, ...(byHost?.findings ?? [])];
      if (byHost || row.verdict === "refused") {
         return { ...row, verdict: "refused", reason: "refused", findings };
      }
      return {
         ...row,
         ...(this.healedByHost.has(key) && { reason: "healed" as const }),
         findings,
      };
   }

   /** Of the listing, so no check says them. */
   private typeConflictFindings(at: Date): LoadFinding[] {
      return this.inputReads.flatMap((read) =>
         virtualTypeConflict(read).map((finding) => this.finished(finding, at)),
      );
   }

   private findingsOfChecks(permits: VersionPermits): LoadFinding[] {
      let readers: Map<string, (typeof this.inputReads)[number]> | undefined;
      const readOf = ({ connectionName, handle }: InputContract) => {
         readers ??= new Map(
            this.inputReads.map((r) => [
               inputKey(r.connectionName, r.handle),
               r,
            ]),
         );
         return readers.get(inputKey(connectionName, handle));
      };
      const reaches = Object.entries(this.held?.version.listing.reaches ?? {});
      const found = permits.findings(
         (input) => readOf(input)?.sources ?? [],
         (input) => {
            const read = readOf(input);
            // The build of an extract writes its target's columns.
            if (!read || read.extractTarget) return [];
            return (
               (read.kind === "table" ? read.plainSources : read.sources) ?? []
            );
         },
      );
      return found.filter((finding) => {
         const { location, detail, severity } = finding;
         const name = location?.sourceName;
         if (severity !== "error" || !name) return true;
         const key = inputKey(
            String(detail?.connection),
            String(detail?.virtualName),
         );
         // More than one file may have a source of the name.
         const files = reaches.filter(([, by]) => by[name]?.includes(key));
         return (
            files.length === 0 ||
            files.some(([path]) =>
               readsWhatBroke(this.columnsReadIn(path, name, key))(finding),
            )
         );
      });
   }

   /** The columns that a source or query of a held version reads of a table; undefined: each counts. */
   private columnsReadIn(path: string, name: string, key: string) {
      return this.held?.version.listing.columnsRead?.[path]?.[name]?.[key];
   }

   /**
    * `load-nothing-servable` of a held version, found when its last input was
    * refused, or its last model file.
    */
   private nothingServedFinding({
      ofChecks = [],
      refused,
   }: InputsNow): LoadFinding[] {
      if (!this.held) return [];
      const found = [
         ...Array.from(refused.values(), ({ at }) => at),
         ...Array.from(
            this.refusedFiles.values(),
            ({ detectedAt }) => detectedAt,
         ),
      ].sort();
      if (found.length === 0 || !this.servesNothing(refused)) return [];
      return [
         finishFinding(
            nothingServable(),
            {
               environment: this.environmentName,
               package: this.packageName,
               versionId: this.getVersionId(),
            },
            new Date(found[found.length - 1]),
            ofChecks.some(
               ({ phase, severity }) =>
                  phase === "query" && severity === "error",
            )
               ? "query"
               : this.findingPhase,
         ),
      ];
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
    * holds it across copies (`Environment.problemsForStatus`).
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
      const declined = this.mz.binding.declinedDatabaseEntries();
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
    * recorded (docs/materialization.md), and `load-type-field-narrowed` where
    * they hold less: it serves as built, and reports it as an input's check
    * does.
    */
   private storedWidenedFindings(): LoadFinding[] {
      const tables = this.mz?.binding.widenedTables() ?? [];
      return tables.map((t) =>
         finishFinding(
            storedTableWidened(t),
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
      if (this.permits) {
         // The checks say how an input stands; the host only refuses over them.
         const refusals = new Map(this.inputVerdicts);
         for (const [key, verdict] of recorded) {
            if (verdict.verdict === "refused") refusals.set(key, verdict);
            else refusals.delete(key);
            if (verdict.reason === "healed") this.healedByHost.add(key);
            else this.healedByHost.delete(key);
         }
         this.inputVerdicts = refusals.size > 0 ? refusals : undefined;
         return true;
      }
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
      if (this.held) return new Set(this.refusedFiles.keys());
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
   public servesNothing(refused = this.refusedInputs()): boolean {
      if (this.held) {
         const sources = Object.values(
            this.held.version.listing.reaches,
         ).flatMap((reaches) => Object.keys(reaches));
         // A file that did not compile lists no source.
         if (sources.length === 0) {
            const { version } = this.held;
            return version.paths.some((path) => version.errorOf(path));
         }
         return this.refusedSources(refused).length >= sources.length;
      }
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
      return this.refusedSources(refused).length >= total;
   }

   /** Each input's verdict (docs/inputs.md, §3), by handle key; undefined when nothing is refused here. */
   public getInputVerdicts(): ReadonlyMap<string, InputVerdict> | undefined {
      return this.inputVerdicts;
   }

   /** See {@link MaterializationPackage.readsConnection}. */
   public async readsConnection(name: string): Promise<boolean> {
      const contract = this.getInputContract();
      if (contract?.inputs.some((input) => input.connectionName === name)) {
         return true;
      }
      const binder = extractBinderOf(this.malloyConfig);
      return (await binder?.bindsConnection(name).catch(() => false)) ?? false;
   }

   /** The connections that the version's inputs are on. */
   public readConnections(): string[] {
      return this.permits?.connectionNames() ?? [];
   }

   /** As {@link changedConnections}, once what has to be opened to tell it was. */
   public async changedConnectionsOnceOpen(): Promise<string[]> {
      return (await this.fit?.changedOnceOpen()) ?? [];
   }

   /** With no permits: the connections that no longer fit what it was loaded for. */
   public changedConnections(): string[] {
      return this.fit?.changed() ?? [];
   }

   /** Why files are refused for a connection's secret that cannot be decrypted. */
   public secretsUnreadable(): string[] {
      return (this.held?.version.paths ?? []).flatMap((path) => {
         const error = this.held?.errorOf(path);
         return error instanceof ConnectionSecretUnreadableError
            ? [error.message]
            : [];
      });
   }

   /** The handles of this copy bound to the refusal provider. */
   public refusedInputCount(refused = this.refusedInputs()): number {
      if (!this.storedContract) return refused.size;
      // By the contract in the store, as `GET …/inputs` lists them.
      return this.storedContract.inputs.filter((input) =>
         this.placesOfInput(input).some((place) =>
            refused.has(inputKey(input.connectionName, place)),
         ),
      ).length;
   }

   /**
    * Each input that refuses the sources reading it, by its key. `ofChecks` are
    * {@link findingsOfChecks} of now, where the caller has them already.
    */
   private refusedInputs(
      ofChecks?: readonly LoadFinding[],
   ): ReadonlyMap<string, InputVerdict> {
      const refused = new Map(
         [...(this.verdictsNow() ?? [])].filter(
            ([, { verdict }]) => verdict === "refused",
         ),
      );
      const { permits } = this;
      const contract = this.getInputContract();
      if (!permits || !contract) return refused;
      // Only an input with an error of its own is refused, so without one none is.
      const isSound = ofChecks ? !ofChecks.some(isError) : !permits.hasBroken();
      if (isSound) return refused;
      const broken = permits
         .withStanding(contract.inputs)
         .filter(
            ({ verdict, connectionName, handle }) =>
               verdict === "refused" &&
               !refused.has(inputKey(connectionName, handle)),
         );
      if (broken.length === 0) return refused;
      const errors = (ofChecks ?? this.findingsOfChecks(permits)).filter(
         isError,
      );
      for (const { connectionName, handle } of broken) {
         const findings = findingsOn(errors, { connectionName, handle });
         // No source of the version reads it.
         if (findings.length === 0) continue;
         refused.set(inputKey(connectionName, handle), {
            connectionName,
            handle,
            verdict: "refused",
            reason: "refused",
            findings,
            at: findings[0].detectedAt,
         });
      }
      return refused;
   }

   /**
    * Each source of this copy's models refused because an input it reads is
    * refused, as `/status` reports a degraded version: by model and source,
    * with the code that refused it.
    */
   public refusedSources(verdicts = this.refusedInputs()): {
      modelPath: string;
      sourceName: string;
      code: string;
      findingId: string;
   }[] {
      if (verdicts.size === 0) return [];
      const out: {
         modelPath: string;
         sourceName: string;
         code: string;
         findingId: string;
      }[] = [];
      const listed = this.held?.version.listing.reaches;
      const refusedIn: [string, ReadonlyMap<string, InputVerdict>][] = listed
         ? Object.entries(listed).map(([modelPath, reaches]) => [
              modelPath,
              new Map(
                 Object.entries(reaches).flatMap(([name, keys]) => {
                    const key = keys.find((one) => {
                       // A host's refusal is of every reader (`refusedByHost`).
                       const byHost = this.verdictsNow()?.get(one)?.verdict;
                       if (byHost === "refused") return true;
                       const read = this.columnsReadIn(modelPath, name, one);
                       return verdicts
                          .get(one)
                          ?.findings.some(readsWhatBroke(read));
                    });
                    return key ? [[name, verdicts.get(key)!]] : [];
                 }),
              ),
           ])
         : Array.from(this.models, ([modelPath, model]) => [
              modelPath,
              refusedSourcesOf(model.getModelDef()?.contents ?? {}, verdicts),
           ]);
      for (const [modelPath, refused] of refusedIn) {
         for (const [sourceName, verdict] of refused) {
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
   public degradedForStatus(refusedNow = this.refusedInputs()):
      | {
           refused: { source: string; code: string; findingId: string }[];
           hiddenRefused: number;
           refusedInputs: number;
        }
      | undefined {
      const refusedInputs = this.refusedInputCount(refusedNow);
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
      for (const r of this.refusedSources(refusedNow)) {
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

   private permits: VersionPermits | undefined;

   /**
    * Ask for a permit before a query or a build of this version runs, in place
    * of the verdicts of its load.
    */
   public usePermits(
      parts: Pick<
         VersionPermitsParts,
         | "checks"
         | "version"
         | "loadedAt"
         | "judgedBy"
         | "compiledFor"
         | "facts"
      >,
   ): void {
      this.permits = new VersionPermits({
         ...parts,
         environmentName: this.environmentName,
         connectionOf: (name) => this.getMalloyConnection(name),
         isStored: (connectionName, handle) =>
            this.isStoredRelation(connectionName, handle),
         isPublished: (...of) => this.isPublished(...of),
      });
      this.applyInputRefusalsToModels();
   }

   /**
    * Whether a compiled query's relation is a table that Publisher built: by
    * the handle that a read of a bound table names, or by the path that a save,
    * the author or a compile over the binding gives an extract's target.
    */
   private isStoredRelation(connectionName: string, handle: string): boolean {
      return (
         isBoundIn(this.mz.binding.servedSnapshot(), connectionName, handle) ||
         this.inputReads.some(
            (read) =>
               read.extractTarget &&
               read.connectionName === connectionName &&
               (read.handle === handle ||
                  savedTargetPath(read.handle) === handle),
         ) ||
         extractBinderOf(this.malloyConfig)?.answersAt(
            connectionName,
            handle,
         ) === true
      );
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

   /**
    * The publish or dry run that made this copy recorded its contract, and answers it
    * for a host to keep (docs/inputs.md, §2).
    */
   public answerContract(): void {
      this.answersContract = true;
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
         keepsUntyped: this.keepsUntyped,
         unknownKeys: this.unknownConnectionKeys,
      });
   }

   /**
    * The file manifest the published version it is was published with
    * (`versions.files`); none for a version published before it was kept,
    * whose sources fold its id.
    */
   private versionFiles: VersionFiles | undefined;

   /** See {@link dataFilesDigest}: none for a package that is no published version. */
   public versionDataFiles(): string | undefined {
      return this.getVersionId() === undefined
         ? undefined
         : dataFilesDigest(this.versionFiles);
   }

   /**
    * The version a load of it is, with its file manifest, for the load's
    * text addresses (`LoadPackageRequest.version`); none when unversioned.
    */
   public storedAddressVersion(): Pick<LoadPackageRequest, "version"> {
      const versionId = this.getVersionId();
      if (versionId === undefined) return {};
      return {
         version: {
            versionId,
            ...(this.versionFiles ? { files: this.versionFiles } : {}),
            keepsUntyped: this.keepsUntyped,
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
      if (this.held) {
         this.held.version.forgetPassedKeys(new Set(sourceEntityIds));
      } else {
         this.mz.binding.forgetKeyUniqueness(sourceEntityIds);
      }
   }

   /** The host port's `isCompiledOnKeysOf`. */
   public isCompiledOnKeysOf(sourceEntityIds: Iterable<string>): boolean {
      return (
         this.held?.version.isCompiledOnKeysOf(new Set(sourceEntityIds)) ??
         false
      );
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
      // No plan is not a package without extracts.
      if (this.mz.plan.extractPlanFailed) {
         throw new BuildPlanRefreshingError(
            `The extracts of package ${this.packageName} could not be planned. It is tried again. Retry shortly.`,
         );
      }
      return this.mz.plan.extractPlan;
   }

   /** See {@link MaterializationPackage.planUndecidedExtracts}. */
   public async planUndecidedExtracts(): Promise<void> {
      const binder = extractBinderOf(this.malloyConfig);
      if (!binder || this.released) return;
      if ((await this.replanMovedExtracts()).length > 0) return;
      await this.mz.plan.settleExtracts(
         () => this.planExtractsOver(binder),
         () => this.afterExtractPlan(),
      );
   }

   /**
    * What an extract over stored tables builds from (docs/extracts.md, "An
    * extract over a stored source"): its query routed over the stored
    * tables `entries` name (the run's own, and those it carries or was
    * handed), the SQL of the leg that answers and the tables it reads; or
    * why none answers. The query's own SQL, over its origin, only where a
    * stored table does not hold a field as that gives it (`isLive`).
    */
   public async storedReadOf(
      planned: PlannedExtract,
      entries: Record<string, ManifestEntry>,
   ): ReturnType<Model["routeOverStoredTables"]> {
      const { modelPath, queryExpression } = planned;
      const routed = await this.withModels([modelPath], async ([model]) => {
         if (!model || !queryExpression) {
            return {
               notAnswered: `its query cannot be routed: ${modelPath} serves no model it is declared in`,
            };
         }
         const snapshot = await this.mz.snapshotOver(entries, this.overBuilt);
         await this.mz.askStringsFor(model, snapshot);
         const answer = await model.routeOverStoredTables(
            // malloy-text: the extract's own query, token for token as declared
            `run: ${queryExpression}`,
            snapshot,
         );
         if (!("compiled" in answer) || !answer.compiled) return answer;
         const tables = new Set([
            ...Object.keys(snapshot.entries),
            ...snapshot.bindings.map((bound) => bound.virtualHandle),
         ]);
         return { ...answer, compiled: { ...answer.compiled, tables } };
      });
      // Its rows, as a persisted query's build SQL reads them: Postgres's
      // final stage (one JSON column per row) taken off.
      return "sql" in routed
         ? { ...routed, sql: unfinalizedPostgresSQL(routed.sql) }
         : routed;
   }

   /**
    * Why the plan refuses the extract into a target whatever generation is
    * bound (`withheldFrom`): for a stored upstream, or because its text does
    * not match what a live query reads. The last plan answers while a later
    * one is made; before the first, the text alone does, and what it cannot
    * clear is undecided. That plan is of the whole package and is made here,
    * so one answer serves each target of a list.
    */
   public storedUpstreamRefusals(): (
      target: string,
   ) => PlannedExtract["refusal"] | undefined {
      this.replanUndecided();
      const last = this.mz.plan.lastExtractPlan;
      if (last) {
         return (target) =>
            this.extractLedElsewhere(target) ?? withheldFrom(last, target);
      }
      const byText = extractBinderOf(this.malloyConfig)?.planByText();
      if (!byText) return (target) => this.extractLedElsewhere(target);
      const plan = this.mz.plan.joinedExtracts(byText);
      return (target) => {
         const refusal =
            this.extractLedElsewhere(target) ?? withheldFrom(plan, target);
         if (!refusal || decidedAgainst(refusal)) return refusal;
         return {
            code: "extract-origin-unreachable",
            message: "its package's extracts are not planned yet",
            undecided: "read",
         };
      };
   }

   /**
    * Why no reader is given the copy of the extract into `target`, where the connection
    * leads a table name of its query to another table. The copy's address is of the
    * project that the connection names now, so the one that is bound may be the copy of
    * that other table, built by another version.
    */
   private extractLedElsewhere(
      target: string,
   ): PlannedExtract["refusal"] | undefined {
      const fit = this.permits ?? this.fit;
      const binder = extractBinderOf(this.malloyConfig);
      if (!binder || !fit) return undefined;
      const asked = binder.tablesAskedFor(target) ?? [undefined];
      const stands = asked.flatMap((table) => fit.askedFor(table) ?? []);
      if (stands.length === 0) return undefined;
      return stands.every((each) => each === "outdated")
         ? {
              code: "extract-origin-unreachable",
              message:
                 "its version is being compiled for the table that its name leads to now",
              undecided: "read",
           }
         : {
              code: "load-table-resolves-elsewhere",
              message:
                 "a table name that its query uses leads to another table now",
           };
   }

   /** See {@link MaterializationPackage.buildRefusal}. */
   public buildRefusal(
      name: string,
      root: unknown,
      modelDef: unknown,
   ):
      | ReturnType<VersionPermits["refusalToBuild"]>
      | SourceRefusedError
      | undefined {
      if (this.permits) {
         const { contents, givens } = (modelDef ?? {}) as Partial<ModelDef>;
         // A build's manifest is strict.
         const form = { query: root, contents, givens, build: true };
         return this.permits.refusalToBuild(
            { built: form, written: form },
            { sourceName: name, modelPath: this.modelPathOf(root) },
         );
      }
      return this.refusalToBuild(name, root, modelDef, { build: true });
   }

   /** The model file that declares `source`; undefined for a query, which names none. */
   private modelPathOf(source: unknown): string | undefined {
      const { sourceID } = (source ?? {}) as { sourceID?: unknown };
      const url = parseSourceID(sourceID)?.url;
      return this.modelPaths().find(
         (modelPath) => compileURL(modelPath).href === url,
      );
   }

   private async refusalToBuild(
      name: string,
      root: unknown,
      modelDef: unknown,
      {
         writesTo,
         inputs,
         ...how
      }: {
         build?: boolean;
         writesTo?: Written;
         inputs?: readonly string[];
      } = {},
   ): Promise<SourceRefusedError | InputCheckPendingError | undefined> {
      const { contents } = (modelDef ?? {}) as Partial<ModelDef>;
      const fits = await this.fit?.ask(
         { query: root, contents, inputs, ...how },
         { sourceName: name, runs: true, isCompiledAgain: true, writesTo },
      );
      if (fits && "refused" in fits) {
         return new SourceRefusedError(name, fits.refused);
      }
      if (fits && "waiting" in fits) {
         return new InputCheckPendingError(name, fits.unread);
      }
      const contract = this.inputs?.contract;
      const refusals = this.verdictsNow();
      if (!contract || !refusals) return undefined;
      const refusal = refusalOf(
         root,
         contents,
         refusedToBuilds(
            refusals,
            new Set(
               this.inputReads
                  .filter((r) => r.extractTarget)
                  .map((r) => inputKey(r.connectionName, r.handle)),
            ),
         ),
         how,
      );
      if (!refusal) return undefined;
      const named = refusalFindingFor(refusal.verdict, name);
      return new SourceRefusedError(
         name,
         named?.finding ?? refusal.finding,
         undefined,
         named?.readThrough ?? true,
         refusal.verdict,
      );
   }

   /** See {@link MaterializationPackage.extractBuildRefusal}. */
   public extractBuildRefusal(
      planned: PlannedExtract,
      compiled?: {
         query: unknown;
         modelDef: unknown;
         tables?: ReadonlySet<string>;
      },
   ):
      | ReturnType<VersionPermits["refusalToBuild"]>
      | Promise<Awaited<ReturnType<VersionPermits["refusalToBuild"]>>>
      | InputCheckPendingError
      | SourceRefusedError
      | undefined {
      const name =
         planned.sourceName ?? planned.runTargetSource ?? planned.queryName;
      const unread = this.extractInputRefusal(name, planned);
      if (unread) return unread;
      if (planned.refusal?.undecided) {
         return extractNotBuilt(planned, planned.refusal, {
            environment: this.environmentName,
            package: this.packageName,
         });
      }
      const { permits } = this;
      if (permits) {
         const { modelPath, sql } = planned;
         if (!compiled && sql && !planned.inputs) {
            return new InputCheckPendingError(name);
         }
         // What the contract lacks has no check: `load-extract-unchecked` says so.
         const lacking = new Set(this.lackingInputs(planned));
         const inputs = planned.inputs?.filter((key) => !lacking.has(key));
         return this.withModels([modelPath], ([model]) => {
            const { contents, givens } = (model?.getModelDef() ??
               {}) as Partial<ModelDef>;
            // Over `conn.table(…)` itself, or another extract's target, no
            // source of the model has the name.
            const isTable =
               extractBinderOf(this.malloyConfig)?.isTargetTable(name) ||
               planned.inputs?.some((key) => {
                  const { connectionName, handle } = inputOfKey(key);
                  return name === `${connectionName}:${handle}`;
               });
            const written = {
               query: [
                  contents?.[planned.queryName],
                  ...(isTable && !contents?.[name] ? [] : [contents?.[name]]),
               ],
               contents,
               givens,
            };
            const routed = compiled?.modelDef as Partial<ModelDef> | undefined;
            return permits.refusalToBuild(
               {
                  built: compiled
                     ? { query: compiled.query, contents: routed?.contents }
                     : { ...written, inputs },
                  written,
               },
               {
                  sourceName: name,
                  modelPath,
                  isStored: (_, handle) =>
                     compiled?.tables?.has(handle) === true,
                  readsWhole: true,
                  writesTo: {
                     connectionName: planned.connection,
                     table: planned.target,
                  },
               },
            );
         });
      }
      const writesTo = {
         connectionName: planned.connection,
         table: planned.target,
      };
      if (compiled) {
         return this.refusalToBuild(name, compiled.query, compiled.modelDef, {
            writesTo,
         });
      }
      const { inputs } = planned;
      if (planned.sql && !inputs && this.fit?.isWhole() === false) {
         return new InputCheckPendingError(name);
      }
      return this.withModels([planned.modelPath], ([model]) => {
         const modelDef = model?.getModelDef();
         const contents = modelDef?.contents;
         return this.refusalToBuild(
            name,
            [contents?.[planned.queryName], contents?.[name]],
            modelDef,
            // The package's own copy of it is bound to its target, and says nothing of its origin.
            { writesTo, inputs },
         );
      });
   }

   /** The keys of what `planned`'s own query reads and the version's contract, once it has one, does not hold; undefined: not known. */
   private lackingInputs({ inputs }: PlannedExtract): string[] | undefined {
      const contract = this.inputs?.contract;
      if (!contract) return [];
      const held = new Set(
         contract.inputs.map((input) =>
            inputKey(input.connectionName, input.handle),
         ),
      );
      return inputs?.filter(
         (key) =>
            !held.has(key) && !namesExtractAddress(inputOfKey(key).handle),
      );
   }

   /**
    * What `planned`'s own query reads that nothing checks: `unread` when the
    * version's contract lacks a table for no stated reason, or what the query
    * reads is not known; else the first input the contract could not store.
    * An extract it reads is its binder's to check.
    */
   private uncheckedRead(
      planned: PlannedExtract,
   ): "unread" | InputName | undefined {
      const lacking = this.lackingInputs(planned);
      if (!lacking) return "unread";
      const unstorable = new Map(
         this.inputs?.contract?.unstorable?.map((input) => [
            inputKey(input.connectionName, input.handle),
            input,
         ]),
      );
      return lacking.every((key) => unstorable.has(key))
         ? unstorable.get(lacking[0])
         : "unread";
   }

   /**
    * The refusal of what the extract `name`'s own query reads, under a
    * contract that should hold it all and lacks some.
    */
   private extractInputRefusal(
      name: string,
      planned: PlannedExtract,
   ): SourceRefusedError | undefined {
      const contract = this.inputs?.contract;
      if (!contract || inputCheckMode() !== "enforce") return undefined;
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

   /** See {@link MaterializationPackage.extractUpstreamRefusal}. */
   public async extractUpstreamRefusal({
      target,
      ...copy
   }: {
      target: string;
      table: string;
      snapshot: number;
   }): Promise<SourceRefusedError | undefined> {
      return extractBinderOf(this.malloyConfig)?.refusalToBuildFrom(
         target,
         copy,
      );
   }

   /** See {@link MaterializationPackage.extractPlaces}. */
   public extractPlaces(): ExtractPlaces | undefined {
      return extractBinderOf(this.malloyConfig)?.places();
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

   /**
    * The addresses the plan in force gives extracts whose connections lead
    * elsewhere now, whatever the checks found since.
    */
   private async extractsReadingElsewhere(): Promise<string[]> {
      const addresses: string[] = [];
      for (const planned of this.mz.plan.lastExtractPlan ?? []) {
         if (await this.extractConnectionChanged(planned)) {
            addresses.push(planned.address);
         }
      }
      return addresses;
   }

   /** See {@link MaterializationPackage.replanMovedExtracts}. */
   public async replanMovedExtracts(): Promise<readonly string[]> {
      const moved = await this.extractsReadingElsewhere();
      if (moved.length === 0) return moved;
      const over = this.configuredConnections();
      const last = this.planning;
      const isBeingMade =
         last !== undefined &&
         last.over.length === over.length &&
         last.over.every((connection, i) => connection === over[i]) &&
         (!last.isAnswered || this.mz.plan.isExtractPlanPending);
      await (isBeingMade ? last.answer : this.refreshExtracts());
      return moved;
   }

   /**
    * Whether each of its extracts is planned, and nothing is refused, open or
    * reported of one: a load would not plan them better.
    */
   public hasGoodExtractPlan(): boolean {
      const binder = extractBinderOf(this.malloyConfig);
      const { plan } = this.mz;
      return (
         !binder ||
         (plan.isExtractPlanDecided &&
            !binder.planUndecided &&
            !binder.outlastsFinding &&
            plan.extractPlan.every((planned) => !planned.refusal))
      );
   }

   private configuredConnections(): readonly object[] {
      return extractBinderOf(this.malloyConfig)?.configuredConnections() ?? [];
   }

   /**
    * The last planning {@link refreshExtracts} started, and the connections it
    * is made over: whoever asks while it goes on joins it, as one started over
    * would never land while callers retry. `isAnswered` once its bound passed
    * or it ended.
    */
   private planning:
      | { over: readonly object[]; isAnswered: boolean; answer: Promise<void> }
      | undefined;

   /** See {@link MaterializationPackage.extractConnectionChanged}. */
   public async extractConnectionChanged(
      planned: PlannedExtract,
   ): Promise<string | undefined> {
      if (!planned.readsFrom) return undefined;
      return extractBinderOf(this.malloyConfig)?.connectionChanged(
         planned.readsFrom,
      );
   }

   /** An extract origin's columns as it describes them now: a staged build's types. */
   public readonly describeExtractOrigin: OriginDescribe = (
      connection,
      sql,
      options,
   ) => describeExtractColumns(connection, { sql, columns: [] }, options);

   /** Plan the package's extracts, and have their readers read what is bound. */
   private async serveExtracts({ dryRun }: { dryRun: boolean }): Promise<void> {
      const binder = extractBinderOf(this.malloyConfig);
      if (!binder) return;
      // The generation each extract's readers read, and its dataAsOf, from
      // the entries that are bound, read per statement
      // (extracts/extract_binding.ts).
      binder.setManifestEntries(() =>
         this.mz.boundTables().boundExtractEntries(),
      );
      if (!dryRun) binder.keepPlacesFor(() => this.getVersionId());
      // An extract whose stored upstream the build plan refused is refused
      // alone: its readers answer 409 naming that upstream.
      binder.setUpstreamRefusals(() => this.storedUpstreamRefusals());
      binder.setCopyChecks((declared) => this.copyCheckOf(declared));
      await this.refreshExtracts();
   }

   /** A build writes the columns that its origin has then: the copy is compared with those that the version was compiled over. */
   private copyCheckOf(declared: string) {
      const expected =
         this.held?.version.listing.copies?.[declared.toLowerCase()];
      if (!expected || !this.permits) return undefined;
      const { schema, hasRule } = expected;
      // What it would hold was not known when the version was compiled.
      const isUnknown = fieldsOf(schema).every(
         ({ name }) => name === REFUSED_STAND_IN_COLUMN,
      );
      if (isUnknown) return undefined;
      return {
         judge: (now: unknown) => copyRefusal(declared, schema, now),
         refuses: this.permits.refuses(hasRule),
      };
   }

   /**
    * Plan the extracts the served models declare again (each one's address,
    * destination, compiled query and refusal), and read their states again.
    * Never fails the load: an extract that cannot be planned is refused in
    * the plan, one whose planning outlasts its bound leaves the plan
    * pending, and one whose status cannot be read reports none.
    */
   public refreshExtracts(): Promise<void> {
      const planning = {
         over: this.configuredConnections(),
         isAnswered: false,
         answer: Promise.resolve(),
      };
      this.planning = planning;
      planning.answer = this.planExtractsAfresh().finally(() => {
         planning.isAnswered = true;
      });
      return planning.answer;
   }

   private async planExtractsAfresh(): Promise<void> {
      const binder = extractBinderOf(this.malloyConfig);
      if (!binder) return;
      await this.mz.plan.refreshExtractPlan(
         () => this.planExtractsOver(binder),
         () => this.extractPlanLanded?.(),
      );
      await this.refreshExtractStatuses();
   }

   /**
    * Set by the environment that serves the package: an extract plan is in
    * force that was made after the load, or that outlasted it. The warnings
    * of the package's access rules may then be others, and no read carries
    * them (`Environment.logAccessRuleWarnings`).
    */
   public extractPlanLanded: (() => void) | undefined;

   /** Whether the latest planning of its extracts outlasts the load's bound (extract_plan_state.ts). */
   public isPlanningExtracts(): boolean {
      return this.mz.plan.isExtractPlanPending;
   }

   /** What follows an extract plan that a background planning made. */
   private async afterExtractPlan(): Promise<void> {
      this.extractPlanLanded?.();
      await this.refreshExtractStatuses();
   }

   /**
    * `planned` with each extract refused that reads a column whose type no
    * database gives (inputs/untyped_reads.ts). A capture keeps what it read of
    * their tables, so a later load of the version asks no catalog.
    */
   private async withTypedReads(
      planned: PlannedExtract[],
   ): Promise<PlannedExtract[]> {
      if (this.keepsUntyped) return planned;
      const tables = new Map<string, UpstreamTable>();
      for (const read of planned.flatMap((p) => p.tableReads ?? [])) {
         const { connectionName, table } = read;
         tables.set(upstreamTableKey(read), { connectionName, table });
      }
      if (tables.size === 0) return planned;
      const readings = await this.readUpstreamSchemas(
         [...tables.values()],
         "load",
      );
      const contract = this.inputs?.contract;
      if (contract && this.capturedContract) {
         this.inputs = {
            ...this.inputs,
            contract: withUpstreamReadings(contract, readings),
         };
      }
      return withUntypedReads(planned, readings);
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
      const all = await this.withTypedReads(await binder.planExtracts());
      const declared = this.queryMetadataDeclarations();
      return all.map((planned) => {
         // Its own file's and source's, never another's: a query against
         // that source carries the same layers.
         const { modelPath, sourceName = planned.runTargetSource } = planned;
         const layer = (level: "model" | "source", subject?: string) =>
            declared.find(
               (one) =>
                  one.level === level &&
                  one.modelPath === modelPath &&
                  one.subject === subject,
            )?.queryMetadata;
         const modelQueryMetadata = layer("model");
         const sourceQueryMetadata = sourceName && layer("source", sourceName);
         return {
            ...planned,
            ...(modelQueryMetadata ? { modelQueryMetadata } : {}),
            ...(sourceQueryMetadata ? { sourceQueryMetadata } : {}),
         };
      });
   }

   /** Plan the extracts again in the background, while one is undecided or the last planning failed. */
   private replanUndecided(): void {
      const binder = extractBinderOf(this.malloyConfig);
      if (!binder || this.released) return;
      this.mz.plan.replanExtracts(
         binder.planUndecided,
         () => this.planExtractsOver(binder),
         () => this.afterExtractPlan(),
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

   /** Counts the dimensions whose upstreams the plan lists as unknown, by `reasons`. */
   private tellUnknownUpstreams(reasons: IndexUpstreamsUnknown[]): void {
      if (reasons.length === 0) return;
      logger.info("Package indexes whose upstreams are unknown", {
         packageName: this.packageName,
         reasons,
      });
      if (!this.dryRun) this.count(["upstreams", reasons]);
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
      const listing = this.held?.version.listing;
      if (listing) return [...listing.queryMetadata.declarations];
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
      const listing = this.held?.version.listing;
      if (listing) return [...listing.queryMetadata.effectiveMerges];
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
      if (this.held) return this.held.version.listing.classification;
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
    * `models` with each extract's target at its address, where a held version's
    * listing has the name its saves use. Without a schema where no address can be told.
    */
   public async entitiesAtAddresses(
      models: readonly ApiModelEntities[],
   ): Promise<ApiModelEntities[]> {
      const named = new Set(
         models.flatMap(({ fields }) =>
            (fields ?? []).flatMap(({ table }) =>
               table.schema === SAVED_TARGET_SCHEMA && table.connection
                  ? [table.connection]
                  : [],
            ),
         ),
      );
      const binder = extractBinderOf(this.malloyConfig);
      if (!binder || named.size === 0) return [...models];
      const declared = [];
      for (const name of named) {
         if (await binder.bindsConnection(name)) declared.push(name);
      }
      for (const name of declared) {
         // Its targets have an address once it is bound.
         await this.malloyConfig.connections
            .lookupConnection(name)
            .catch((error: unknown) =>
               logger.warn("An extract's address could not be told", {
                  packageName: this.packageName,
                  connectionName: name,
                  error,
               }),
            );
      }
      const targets = binder.queryTargets();
      const shown = (table: ApiEntityTable): ApiEntityTable => {
         if (table.schema !== SAVED_TARGET_SCHEMA) return table;
         const target = targets.find(
            (t) => t.connection === table.connection && t.table === table.name,
         );
         if (!target) return table;
         const [name, schema, catalog] = (target.address ?? target.table)
            .split(".")
            .reverse();
         return {
            connection: table.connection,
            ...(catalog && { catalog }),
            ...(schema && { schema }),
            name,
         };
      };
      return models.map((model) => ({
         ...model,
         ...(model.fields && {
            fields: model.fields.map((field) => ({
               ...field,
               table: shown(field.table),
            })),
         }),
      }));
   }

   private curationFiles(): string[] {
      const named = new Set(
         (this.packageMetadata.explores ?? []).map((e) => e.toLowerCase()),
      ).add(INDEX_MODEL_NAME);
      return [...this.models.keys()].filter((path) =>
         named.has(path.toLowerCase()),
      );
   }

   /** Of each model file, what its model GET shows. */
   private published(): VersionListing["published"] {
      return (
         this.held?.version.listing.published ??
         Object.fromEntries(
            Array.from(this.models, ([modelPath, model]) => {
               const names = model.getPublishedNames();
               return [
                  modelPath,
                  {
                     onSurface: model.isFileOnSurface(),
                     ...(names && { names: [...names] }),
                  },
               ];
            }),
         )
      );
   }

   /**
    * {@link entities} under the rules `GET …/models/{path}` applies: only the
    * files on the package's surface, and no source locked with
    * `#(authorize) false` (its fields and schema go with it), and of a join to
    * a source this leaves out, only what the join says. The whole set is for a
    * host that indexes, and asks for it. Made for each answer, not kept: the
    * cut of a large package is megabytes.
    */
   public async getSurfaceEntities(): Promise<ApiModelEntities[]> {
      const shown: ApiModelEntities[] = [];
      // One at a time: a version that keeps no model in memory reads each.
      for (const model of this.entitiesOnSurface()) {
         // Without a join there is nothing to cut, and no model to read.
         const joins = model.fields?.some(({ join }) => join);
         shown.push(joins ? await this.entitiesWithJoinsCut(model) : model);
      }
      return shown;
   }

   private entitiesWithJoinsCut(
      entities: ApiModelEntities,
   ): Promise<ApiModelEntities> {
      return this.withModelAt(entities.modelPath, async (model) => {
         // Nothing says what its joins point at, so none of it is shown.
         if (!model) return { modelPath: entities.modelPath };
         const hidden = await this.hiddenSources(
            model,
            model.joinTargets(),
            undefined,
            model.publishedSourceIds(),
         );
         return hidden.size === 0
            ? entities
            : entitiesWithoutHiddenTargets(entities, model.joinTrees(), (id) =>
                 hidden.has(id),
              );
      });
   }

   /**
    * Of the sources `ids` names (`name@file`), those discovery does not show
    * the caller: not exported by any file the package lists, nor among
    * `shown`, the ones the file being read shows itself (undefined: curation
    * is lifted for this read, and hides none); denied to everyone
    * (`#(authorize) false`); or locked for a caller who holds `givens`. Each is
    * judged in the file that declares it, whatever imports it; one that a cell
    * of a `.malloynb` declares, in `reader`, the model that names them. One that
    * neither declares counts as hidden.
    */
   public async hiddenSources(
      reader: Model,
      ids: Iterable<string>,
      givens: Record<string, GivenValue> | undefined,
      shown: ReadonlySet<string> | undefined,
   ): Promise<Set<string>> {
      const hidden = new Set<string>();
      const asked = new Map<string, { id: string; name: string }[]>();
      const judged = await this.judgeSources(reader, ids);
      for (const [id, { path, name, identity, denied }] of judged) {
         const listed =
            this.listedSources === undefined ||
            shown === undefined ||
            shown.has(id) ||
            (identity !== undefined && this.listedSources.has(identity));
         if (denied || !listed) hidden.add(id);
         else if (givens) {
            asked.set(path, [...(asked.get(path) ?? []), { id, name }]);
         }
      }
      for (const [path, wanted] of asked) {
         await this.withModelAt(path, async (model) => {
            const names = wanted.map(({ name }) => name);
            const locked =
               model && (await lockedForCaller(model, names, givens));
            for (const { id, name } of wanted) {
               if (!locked || locked.has(name)) hidden.add(id);
            }
         });
      }
      return hidden;
   }

   /** What {@link judgeSources} found; a package's files do not change after its load. */
   private readonly judgedSources = new Map<string, JudgedSource>();

   /** What holds of each of `ids` for every caller, each file read once. */
   private async judgeSources(
      reader: Model,
      ids: Iterable<string>,
   ): Promise<Map<string, JudgedSource>> {
      const found = new Map<string, JudgedSource>();
      const unread: string[] = [];
      for (const id of new Set(ids)) {
         const judged = this.judgedSources.get(id);
         if (judged) found.set(id, judged);
         else unread.push(id);
      }
      const judge = (
         model: Model | undefined,
         here: readonly string[],
         path: string,
         ofCells = false,
      ) => {
         const sources = new Map(
            model?.getSources(true)?.map((source) => [source.name, source]),
         );
         for (const id of here) {
            // A cell's source has an identity of this compile alone, which
            // only the model that holds it can name.
            const name = ofCells
               ? model?.nameOfSourceId(id)
               : parseSourceID(id)?.name;
            const source = name === undefined ? undefined : sources.get(name);
            const judged = {
               path,
               name: name ?? "",
               identity:
                  name === undefined
                     ? undefined
                     : model?.definitionIdentity(name),
               denied: !source || isUnconditionalDenyAuthorize(source),
            };
            found.set(id, judged);
            if (model && !ofCells) this.judgedSources.set(id, judged);
         }
      };
      const pathOf = unread.length > 0 ? this.pathByImportUrl() : undefined;
      const byPath = Map.groupBy(unread, (id) => {
         const url = parseSourceID(id)?.url;
         return url === undefined ? undefined : pathOf?.(url);
      });
      for (const [path, here] of byPath) {
         if (path !== undefined) {
            await this.withModelAt(path, (model) => judge(model, here, path));
            continue;
         }
         // `internal://` is what Malloy calls the text of a cell.
         const isOfCell = (id: string) =>
            parseSourceID(id)?.url.startsWith("internal://") === true;
         judge(reader, here.filter(isOfCell), reader.getPath(), true);
         judge(
            undefined,
            here.filter((id) => !isOfCell(id)),
            "",
         );
      }
      return found;
   }

   private entitiesOnSurface(): ApiModelEntities[] {
      const names = this.published();
      return (this.entities ?? []).flatMap((model) => {
         const file = names[model.modelPath];
         if (file && !file.onSurface) return [];
         // A source that the file imports or leaves unexported is not shown, nor
         // one locked with an unconditional deny.
         const published = file?.names && new Set(file.names);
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
            const model = this.modelNow(modelPath);
            if (!model) return !boundaryActive;
            return model.admitsSourceByName(sourceName);
         },
         isServedReport: (modelPath) => this.isServedReport(modelPath),
         servedSourceOf: (modelPath, sourceName) => {
            const model = this.modelNow(modelPath);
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
      const { results, findings, plannedHere } = await extractPackageEntities({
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
            this.count(["entities", findings.map((f) => f.reason)]);
         }
      }
      this.entities = Object.freeze(toApiEntities(results));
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
         const absolutePath = compileFile(modelPath);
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
    *
    * `shown.accessRuleWarnings`: whether `warnings` holds those of the
    * package's access rules (access_warnings.ts). They are for its author and
    * its operator, so they are left out unless the caller answers one of
    * those: a publish, a bind, `--check`, or a read of a package that watch
    * mode serves (`Environment.metadataForRead`). `accessRuleWarnings` says
    * which, and never whether there are any.
    */
   public getPackageMetadata(
      shown: { accessRuleWarnings?: boolean } = {},
   ): ApiPackage {
      const withAccessRules = shown.accessRuleWarnings === true;
      // A copy with the server-computed fields overlaid. `name` is the
      // registered name, which can differ from the one in publisher.json.
      const metadata: ApiPackage = {
         ...this.packageMetadata,
         name: this.packageName,
         accessRuleWarnings: withAccessRules ? "included" : "withheld",
      };
      const warnings = this.exploreWarnings();
      if (warnings.length > 0) {
         metadata.exploresWarnings = warnings;
      }
      // Every advisory finding shares one warnings array. Each must ride the
      // API because the load tolerates it, so otherwise only the log says so.
      const allWarnings = [
         ...this.renderTagWarnings,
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
         ...this.mz.warnings(
            this.annotationNearMissWarnings(),
            withAccessRules ? "included" : "left-out",
         ),
         ...this.planFailureWarnings(),
         ...this.definitionReplanWarnings(),
         // Not in exploresWarnings: an import-only file must not block publish.
         ...this.modelWarnings(),
         ...this.inputContractWarnings(),
         ...this.physicalTableReadWarnings(),
         ...this.duckDBOldSqlWarnings(),
         ...(this.held?.version.listing.warnings.authorSql ??
            this.authorSqlWarnings),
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
         // One can quote a compile's or a database's own text.
         metadata.warnings = allWarnings.map((warning) => ({
            ...warning,
            message: redactSecrets(warning.message),
         }));
      }
      return metadata;
   }

   /**
    * The warnings of the package's access rules alone, which its metadata
    * leaves out unless it is asked for them: for the server's log
    * (`Environment.logAccessRuleWarnings`).
    */
   public accessRuleWarnings(): ApiPackageWarning[] {
      return this.mz.warnings([], "alone");
   }

   private modelWarnings(): ApiPackageWarning[] {
      if (this.held) return this.held.version.listing.warnings.models;
      return [
         ...this.emptyDiscoveryWarnings(),
         ...deprecatedFormatWarnings(this.models),
         ...filterNoteWarnings(this.models),
         ...this.classificationWarningsMemoized(),
         ...this.joinBypassWarnings(),
         ...this.gateLoadWarnings(),
      ];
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
         servedRevision: this.getServedRevision(),
         sourceContentSha: this.sourceContentSha,
      };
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
   ): Promise<boolean> {
      const contradicted = this.mz.refusalsPlannedBy(planned);
      if (contradicted.length === 0) return false;
      if (!this.loadAgainForRun) return false;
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
      await this.loadAgainForRun();
      return true;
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
   ): Promise<boolean> {
      const inFlight = this.definitionReplan;
      if (inFlight) {
         for (const address of dispatched) inFlight.joined.add(address);
         return inFlight.promise;
      }
      const moved = this.plannedAddresses(dispatched);
      if (moved.length === 0) return Promise.resolve(false);
      if (!this.loadAgainForRun) return Promise.resolve(false);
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
            const derived = await this.rederiveForMoved(moved);
            const missed = derived ? derived.plannedAddresses([...joined]) : [];
            return missed.length > 0
               ? (await derived!.rederiveForMoved(missed)) !== undefined
               : derived !== undefined;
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
    * the same addresses may be tried again, or clearing the last one. Answers the
    * package whose plan is derived again.
    */
   private async rederiveForMoved(
      moved: string[],
   ): Promise<Package | undefined> {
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
      let failure: string;
      try {
         return await this.loadAgainForRun!();
      } catch (error) {
         failure = withheldFatalMessage(error) ?? errMessage(error);
      }
      const addresses = moved.join(" ");
      const before = this.definitionReplanFailure;
      const failures =
         before?.addresses === addresses ? before.failures + 1 : 1;
      this.definitionReplanFailure = {
         plan: this.mz.plan.servingPlan(),
         sources,
         error: callerVisibleText(redactSecrets(failure), this.packagePath),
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
      return undefined;
   }

   /**
    * The findings of a build plan that could not be derived, or that left
    * model files out, so neither reads as a package with nothing to build:
    *
    *  - `build-plan-unavailable` (`error`): there is no plan. `model` is
    *    the file it failed on, when the failure names one.
    *  - `build-plan-incomplete` (`warn`): the plan leaves out the files a
    *    version refused, in fixed words, since `inputFindings` reports each; or
    *    tables of the file that `model` names, as planning them failed.
    *
    * None names or quotes what the package does not publish
    * ({@link visiblePlanFailure}).
    */
   private planFailureWarnings(): ApiPackageWarning[] {
      const again =
         this.getVersionId() !== undefined
            ? "Fix the cause and publish a new version."
            : "Fix the cause and reload the package.";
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
      const { files = [], readAgain = [] } = this.mz.plan.unplanned ?? {};
      const unplanned = files.map((file): ApiPackageWarning => {
         const passes = readAgain.includes(file);
         const { model, text } = this.visiblePlanFailure(
            passes
               ? `${file}: the server had no free database session to read a table that they read`
               : `${file}: its stored tables could not be planned`,
         );
         return {
            ...(model !== undefined ? { model } : {}),
            code: BUILD_PLAN_INCOMPLETE_CODE,
            message:
               "The package's build plan leaves out stored tables of a " +
               `model file, and no build makes them: ${text}. Until it ` +
               "plans, a source of that file that declares " +
               'freshness.fallback="refuse", itself or for a rollup, view ' +
               "or query over it, answers 409 SOURCE_REFUSED, and any " +
               `other answers live. ${passes ? "The server reads the table again by itself." : again}`,
            severity: "warn",
         };
      });
      // Two that the package does not publish read the same.
      const failed = [
         ...new Map(unplanned.map((w) => [w.message, w])).values(),
      ];
      if (this.refusedModelPaths().size === 0) return failed;
      return [
         ...failed,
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
      const failed = this.modelPaths().find((modelPath) =>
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
         this.modelPaths().filter((p) => p.endsWith(MODEL_FILE_SUFFIX)),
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
   public formatExtractRefined(
      targets: readonly ExtractQueryTarget[] = extractBinderOf(
         this.malloyConfig,
      )?.queryTargets() ?? [],
   ): string[] {
      const root = path.resolve(this.packagePath);
      return extractRefinedLines(
         [...this.models.values()].map((m) => m.getModelDef()),
         targets,
         (url) => {
            let file: string;
            try {
               file = path.resolve(diskFile(root, url));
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
   public formatAuthorSqlRefusals(): Promise<string> {
      return this.judgeAuthorSql((authorSql) =>
         Package.authorSqlVerdict(authorSql, (connectionName) =>
            this.getMalloyConnection(connectionName),
         ),
      );
   }

   /** The refusals that `judge` gives; what it lets load with a warning is kept. */
   private async judgeAuthorSql(judge: JudgeAuthorSql): Promise<string> {
      const warnings = new Map<string, ApiPackageWarning>();
      const modelPathOf = this.pathByImportUrl();
      const { refusals, warned } = await judge(this.authorSqlOfModels());
      for (const [modelPath, { at, code, message }] of warned) {
         // An imported query is named in its own file, once.
         const written = (at && modelPathOf(at.url)) ?? modelPath;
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
      }
      this.authorSqlWarnings = [...warnings.values()];
      return refusals;
   }

   private authorSqlOfModels(): AuthorSqlOfModels {
      return Array.from(this.models, ([modelPath, model]) => [
         modelPath,
         model.authorSqlInventory(),
      ]);
   }

   /** What the last {@link judgeAuthorSql} let load with a warning. */
   private authorSqlWarnings: ApiPackageWarning[] = [];

   /**
    * {@link formatAuthorSqlRefusals} over each model's author SQL inventory
    * (author_sql_inventory.ts), which the load worker reads.
    */
   private static async authorSqlVerdict(
      authorSql: AuthorSqlOfModels,
      // Held to no scope: a connection's settings say that, and permits ask for it.
      connectionOf: (
         connectionName: string,
      ) => Promise<Connection> = async () => ({}) as Connection,
      signal?: AbortSignal,
   ): Promise<AuthorSqlVerdict> {
      const lines: string[] = [];
      const warned: AuthorSqlVerdict["warned"] = [];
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
               warn: (warning) => warned.push([modelPath, warning]),
               signal,
            })),
         );
      }
      // A definition each importer compiles is refused once.
      return { refusals: [...new Set(lines)].join("\n"), warned };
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
      if (this.held) return this.held.version.listing.refusals.join("\n");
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
   private physicalTableReads(): VersionListing["physicalTableReads"] {
      return (
         this.held?.version.listing.physicalTableReads ??
         Array.from(this.models, ([path, model]) => [
            path,
            model.physicalTableReads(),
         ])
      );
   }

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
      for (const [modelPath, reads] of this.physicalTableReads()) {
         for (const read of reads) {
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
      if (this.held) return this.held.version.listing.warnings.oldDuckDBSql;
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
      const unread = new Set<string>();
      const unstorable = new Map<string, InputName>();
      for (const planned of this.mz.extractPlanSoFar()) {
         const name = planned.sourceName ?? planned.queryName;
         if (planned.refusal) continue;
         const read = this.uncheckedRead(planned);
         if (read === "unread") unread.add(name);
         else if (read) unstorable.set(name, read);
      }
      return [
         ...[...unread].map((name) => {
            const { message, why } = findingWording(EXTRACT_UNCHECKED, name);
            return warning(name, `${message} ${outcome} ${why}`);
         }),
         ...[...unstorable].map(([name, read]) =>
            warning(
               name,
               `The extract "${name}" reads "${redactSecrets(read.handle)}" on connection "${redactSecrets(read.connectionName)}", which has a column whose type the release that published the version could not store in its input contract. ` +
                  "Its builds run without the check of that input, so a change to its columns would go unseen. " +
                  "The server adds the table to the contract once it can read it: make sure that its database answers and that the connection's login may describe the table.",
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
    * cannot route (`annotation-malformed-route`). Warnings only: a near miss
    * of a materialization route (`materialization-near-miss`), or of one that
    * governs access or classification (`annotation-access-near-miss`), fails the load instead (see {@link formatInvalidAnnotations}). Each model
    * reports only the notes in its own file, so a shared import is reported
    * once.
    */
   public annotationNearMissWarnings(): ApiPackageWarning[] {
      return this.nearMissWarnings().filter((w) => w.severity !== "error");
   }

   private nearMissWarnings(): ApiPackageWarning[] {
      if (this.held) return this.held.version.listing.warnings.nearMisses;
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
    * including ones that compiled. A load that finds this fails outright.
    *
    * Never a fallback to uncurated: falling open on a typo would expose what the
    * author curated away. This only explains the refusal.
    */
   public brokenSurfaceWarnings(): ApiPackageWarning[] {
      if (this.held) {
         return this.held.version.listing.warnings.brokenSurface.map(
            (warning) => ({
               ...warning,
               message: redactSecrets(warning.message),
            }),
         );
      }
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
                        redactSecrets(
                           model.getCompilationError()?.message ??
                              "unknown error",
                        ),
                  )
                  .join("; "),
         },
      ];
   }

   /**
    * The package's data files, each with its columns and row count. A raw
    * file may back a gated source, and its count is read with no model, so
    * no gate (rule K-1): it is withheld from every file when any model of
    * the package carries a gate, or cannot say whether it does.
    */
   public async listDatabases(): Promise<ApiDatabase[]> {
      const databases = this.held
         ? await this.databasesOfHeld()
         : this.databases;
      if (!this.anyModelMayGate()) return databases;
      return databases.map((database) => {
         if (!database.info) return database;
         const { rowCount: _withheld, ...info } = database.info;
         return { ...database, info };
      });
   }

   /** Read when they are first listed: the files stay as they are while this copy serves. */
   private databasesOfHeld(): Promise<ApiDatabase[]> {
      this.databasesRead ??= Package.readDatabases(
         this.packagePath,
         this.malloyConfig,
      ).catch((error: unknown) => {
         this.databasesRead = undefined;
         throw error;
      });
      return this.databasesRead;
   }

   /**
    * Whether any model carries a gate; true when one cannot say (fail
    * closed), a model that did not compile among them: its gates are unread.
    */
   private anyModelMayGate(): boolean {
      if (this.held) return this.held.version.listing.mayGate;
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

   /** Of a version that keeps no model in memory: how `withModel` reads them. Absent: {@link getModel} does. */
   public get modelsInUse():
      | Pick<ModelsInUse, "use" | "useAlone" | "useOne" | "inUse">
      | undefined {
      return this.held;
   }

   private async withModelAt<R>(
      modelPath: string,
      run: (model: Model | undefined) => R | Promise<R>,
   ): Promise<R> {
      return this.held
         ? this.held.useOne(modelPath, run)
         : run(this.getModel(modelPath));
   }

   private async withModels<R>(
      modelPaths: readonly string[],
      run: (models: (Model | undefined)[]) => R | Promise<R>,
   ): Promise<R> {
      return this.held
         ? this.held.use(modelPaths, run)
         : run(modelPaths.map((modelPath) => this.getModel(modelPath)));
   }

   /**
    * The file whose Model decides the gates of a /compile of `modelPath`: its
    * own, or for a path that the package has no Model of, any other's, solely
    * to evaluate gates carried by the compiled runnable's own ModelDef.
    */
   public gateModelPath(modelPath: string): string {
      const paths = this.modelPaths();
      return paths.includes(modelPath) ? modelPath : (paths[0] ?? modelPath);
   }

   public async getMalloyConnection(
      connectionName: string,
   ): Promise<Connection> {
      return this.malloyConfig.connections.lookupConnection(connectionName);
   }

   /**
    * See {@link BuildPlanPackage.readTargetContainers}. None is read for a
    * version loaded with its contract: they were read when it was published.
    */
   public async readTargetContainers(
      containers: TargetContainer[],
   ): Promise<TargetContainerReadings> {
      if (this.getInputContract() && !this.capturedContract) return {};
      return this.containersNow(containers);
   }

   private containersNow(
      containers: TargetContainer[],
   ): Promise<TargetContainerReadings> {
      return readTargetContainers({
         containers,
         connection: (name) =>
            catalogConnection(this.getMalloyConnection(name)),
      });
   }

   /**
    * Has the package warn of each stored table whose schema or dataset is not there.
    * For a publish and for the load of a package with no version: a start, a bind
    * and an edit of a connection do not ask.
    */
   public warnOfMissingContainers(): Promise<void> {
      return this.mz.readContainers((containers) =>
         this.containersNow(containers),
      );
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
         extractBoundView(await this.getMalloyConnection(name));
      if (use === "load") {
         // What the version's contract holds is never read again.
         return readingsThroughContract(
            this.inputs?.contract,
            tables,
            (missing) =>
               this.upstreamSchemaReader()({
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
         ? await this.upstreamSchemaReader()({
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

   /** See {@link MaterializationPackage.readLiveUpstreamTypes}. */
   public readLiveUpstreamTypes(planned: PlannedReads): Promise<UpstreamTypes> {
      return readLiveUpstreamTypes({
         ...readingTypes(this.keepsUntyped),
         planned,
         connection: (name) =>
            catalogConnection(this.getMalloyConnection(name)),
         extractBound: async (name) =>
            extractBoundView(await this.getMalloyConnection(name)),
         packageName: this.packageName,
      });
   }

   /**
    * Close this package's own connections (its DuckDB sandbox), freeing the
    * sandbox's native database once its last query settles
    * (duckdb_hard_close.ts). The environment's connections are not the
    * package's and stay open.
    */
   public releaseConnections(): Promise<void> {
      this.released = true;
      this.mz.dispose();
      return closeMalloyConfig(this.malloyConfig);
   }

   /**
    * Join the DuckDB sandbox of `replaced`, the copy that this one replaced, before
    * that copy lets go of it: the sandbox is in memory and closes with its last
    * holder, and the tables stored in it exist nowhere else. This copy opens its own
    * hold only when something reads it, which may be later. With no stored table that
    * it serves in it, it closes once idle.
    */
   public async keepSandboxOf(replaced: Package): Promise<void> {
      if (this.released || !ownsOpenDuckDBConnection(replaced.malloyConfig)) {
         return;
      }
      await this.getMalloyConnection(PACKAGE_SANDBOX_CONNECTION);
   }

   /**
    * Whether stored tables that it serves are in its own in-memory sandbox, so that
    * they are lost with it. A connection that is not known is taken to be that.
    */
   public servesTablesFromItsSandbox(): boolean {
      if (!this.mz.binding.hasBoundTableNameManifest()) return false;
      const connections = this.mz.plan.connectionNames();
      return (
         connections === null || connections.has(PACKAGE_SANDBOX_CONNECTION)
      );
   }

   public getMalloyConfig(): MalloyConfig {
      return this.malloyConfig;
   }

   /** See {@link BuildPlanPackage.getCompileConfig}. */
   public getCompileConfig(): MalloyConfig {
      const contract = this.getInputContract();
      return contract
         ? contractConfig(this.malloyConfig, contract, READ_LIVE_UNRECORDED)
         : this.malloyConfig;
   }

   /** See {@link BuildPlanPackage.boundTableContract}. */
   public readonly boundTableContract: BoundTableContract = (sourceID) =>
      this.mz.boundTables().boundTableContract(sourceID);

   public getPackagePath(): string {
      return this.packagePath;
   }

   public getModelPaths(): string[] {
      return [...this.modelPaths()];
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
      if (this.held) return true;
      for (const modelPath of this.models.keys()) {
         const files = this.compiledFrom.get(modelPath);
         // A notebook records no compile inputs; its file, and every file it
         // reads, were compared in the tree above.
         if (!files && modelPath.endsWith(NOTEBOOK_FILE_SUFFIX)) continue;
         if (!files) return false;
         for (const [url, digest] of files) {
            const text = await fs
               .readFile(diskFile(this.packagePath, url), "utf8")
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
               byPath.set(
                  canonicalPath(diskFile(this.packagePath, url)),
                  digest,
               );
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

   public async getModelFileText(modelPath: string): Promise<string> {
      const textOf = (model: Model | undefined) => {
         if (!model) throw new Error(`Model not found: ${modelPath}`);
         return model.getFileText(this.packagePath);
      };
      return this.held
         ? this.held.useOne(modelPath, textOf)
         : textOf(this.getModel(modelPath));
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
         this.modelPaths()
            .filter((modelPath) =>
               this.isListedModelPath(
                  modelPath,
                  options.includeHiddenFilesAndSources,
               ),
            )
            .map(async (modelPath) => {
               let error: string | undefined;
               const model = this.held ? undefined : this.models.get(modelPath);
               if (this.held) {
                  error = this.held.errorOf(modelPath)?.message;
               } else if (model?.getType() === "model") {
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
                  error: masked(error),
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
    * in the order it names them, a notebook's by any of its cells; empty when it
    * imports none (or is not a model here). A model read's `imports`.
    */
   public importedModelPaths(modelPath: string): string[] {
      const listing = this.held?.version.listing;
      if (listing) return listing.imports[modelPath] ?? [];
      const imports = this.models.get(modelPath)?.importsNamed() ?? [];
      const paths = new Set<string>();
      for (const imported of imports) {
         // Its path under the package, as a model of the package is keyed (a
         // file that did not compile included), never a path outside it.
         try {
            const relative = path.relative(
               this.packagePath,
               diskFile(this.packagePath, imported.importURL),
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
   private pathByImportUrl(
      paths = this.modelPaths(),
   ): (url: string) => string | undefined {
      const byUrl = new Map<string, string>();
      for (const modelPath of paths) {
         byUrl.set(compileURL(modelPath).href, modelPath);
      }
      // An import may spell the package's own absolute path.
      return (url) =>
         byUrl.get(fileKey(inCompileFolder(url, this.packagePath)));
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
      this.count(["discoveryMs", during, durationMs]);
      if (during === "compile" || this.dryRun) return;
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
      this.count(["discovery", summary]);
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
   private adoptOutcomeMetadata({
      packageMetadata: metadata,
      sourceContentSha,
   }: Pick<LoadPackageOutcome, "packageMetadata" | "sourceContentSha">): void {
      const { walk } = metadata.workflowsRead!;
      this.manifestFindings = metadata.manifestFindings ?? [];
      this.manifestWarnings = metadata.manifestWarnings ?? [];
      this.retrievalSettings = metadata.retrieval ?? DEFAULT_PACKAGE_RETRIEVAL;
      this.servedRevision = mintServedRevision();
      this.workflows = adoptWorkflows(this.packagePath, walk);
      this.packageSkills = advertisedSkills(this.workflows);
      this.sourceContentSha = sourceContentSha!;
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
      recordDeprecatedFormatUsage(
         this.held
            ? this.held.version.listing.warnings.models
            : deprecatedFormatWarnings(this.models),
      );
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
         const name = reportName(modelPath);
         let reading: ReportReading;
         try {
            reading = reportReadingOf(modelPath, tag, facts);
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
         if (reading.status === "none") continue;
         if (reading.status !== "served") {
            // The lint says why.
            files.set(modelPath, { status: reading.status, name, facts });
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
         const { layout } = reading;
         let manifest: (ServedReportManifest & { error?: string }) | undefined =
            reading.manifest;
         if (!manifest) {
            // Failed to compile: listed with its error, visibly broken, not absent.
            manifest = {
               name,
               layout,
               title: name,
               autorun: true,
               entryFile: modelPath,
               givens: [],
               error: masked(model.getCompilationError()?.message),
            };
         }
         // Served whatever the surface: it limits what tiles read, not listing.
         files.set(modelPath, {
            status: "served",
            name,
            facts,
            report: { path: modelPath, name, layout, manifest },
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
      const modelPathOf = this.pathByImportUrl();
      const index = this.models.get(INDEX_MODEL_NAME)?.getModelDef();
      const queue: [string, ModelDef][] = index
         ? [[INDEX_MODEL_NAME, index]]
         : [];
      while (queue.length > 0) {
         const [importer, def] = queue.shift()!;
         for (const imported of def.imports ?? []) {
            const modelPath = modelPathOf(imported.importURL);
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

   /** Whether the package lists this file, as a model or a report; every file where it hides none. */
   public publishesFile(modelPath: string): boolean {
      return (
         !this.exploreSet() ||
         this.isListedModelPath(modelPath) ||
         this.isServedReport(modelPath)
      );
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
      const { layout, title, description, error } = this.listedReport(report);
      return {
         resource: this.reportResource(report.path),
         packageName: this.packageName,
         path: report.path,
         name: report.name,
         layout,
         title: title ?? report.name,
         description,
         editable: report.path.endsWith(MODEL_FILE_SUFFIX),
         // A listing that was saved holds the message as the compile gave it.
         ...(error !== undefined && { error: redactSecrets(error) }),
      };
   }

   private listedReport({
      path,
      layout,
      manifest,
   }: ServedReport): ListedReport {
      const listed = this.held?.version.listing.reports.find(
         (report) => report.path === path,
      )?.report;
      if (listed) return listed;
      const model = this.models.get(path);
      const { title, description } =
         (layout === "linear" && model?.getNotebookListing()) || {};
      return {
         layout,
         manifest,
         title: manifest?.title ?? title,
         description: manifest?.description ?? description,
         error:
            layout === "linear"
               ? model?.getNotebookError()?.message
               : manifest?.error,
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
            // The read says who asks with no givens, so a source is withheld,
            // and a join to it cut, by the rules for every caller.
            notebook = await this.withModelAt(report.path, async (model) =>
               model?.getNotebook(
                  await this.hiddenSources(
                     model,
                     model.joinTargets(),
                     undefined,
                     model.publishedSourceIds(),
                  ),
                  await this.hiddenSources(
                     model,
                     model.notebookSourceIds(),
                     undefined,
                     undefined,
                  ),
               ),
            );
         } catch (err) {
            entry.error = redactSecrets(errMessage(err));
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
      /** Closes the sandbox while nothing uses it, unless this says it is needed. */
      sandboxIsNeeded?: () => boolean,
      /** Whether the work that it is for is over: nobody would close a sandbox built after it. */
      hasEnded?: () => boolean,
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
      // Read now, not at the lookup: a copy that is unloaded keeps to its own.
      const era = extracts?.environment.sandboxEra?.(packagePath);
      // One sandbox per package config, built on its first lookup.
      let sandbox: DuckDBConnection | undefined;
      const idle =
         sandboxIsNeeded &&
         new IdleClose({
            isNeeded: () =>
               sandbox !== undefined &&
               (duckDBCallsInFlight(sandbox) > 0 || sandboxIsNeeded()),
            close: () => {
               const unused = sandbox;
               sandbox = undefined;
               if (!unused || isDuckDBConnectionClosed(unused)) return;
               void retireEvictedDuckDBConnection(malloyConfig, unused, {
                  connection: PACKAGE_SANDBOX_CONNECTION,
                  origin: "package-sandbox",
                  reason: "idle",
               });
            },
         });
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
               idle?.used();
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
                     if (hasEnded?.()) throw new ConnectionsEndedError();
                     // In this package's isolation scope, by its configured path: two packages never share a sandbox, even through a symlink.
                     const built = withDuckDBIsolationScope(
                        {
                           owner: "package",
                           root: packagePath,
                           kind: "sandbox",
                           era,
                        },
                        () => buildPackageSandbox(packagePath),
                     );
                     sandbox = built;
                     // The package's own sandbox: releasing the package frees it.
                     ownDuckDBConnection(malloyConfig, built);
                     // Telemetry: what opened it, and whether it serves a query later.
                     notePackageSandboxBuilt(built, name, packagePath);
                     if (idle) onDuckDBCallStart(built, () => idle.used());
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

   /**
    * What the maker needs of the extracts that the package in `packagePath`
    * declares, scanned over `contract` alone: the texts it compiles in place of
    * the files' own, and each connection that answers an extract's target.
    * Reads no table. It opens the connection of each managed database that an
    * extract is into, which attaches its catalog. How long it waits for one that
    * does not answer, `waitingWithin` says (extract_binding.ts).
    */
   public static async extractsToMakeWith(
      {
         packageName,
         packagePath,
      }: { packageName: string; packagePath: string },
      connections: () => MalloyConfig,
      environment: ExtractEnvironment,
      contract: VersionContract,
   ): Promise<{
      extracts: {
         bound: { modelPath: string; sha256: string }[];
         rewrites: { modelPath: string; source: string }[];
         views: ReRootedView[];
      } & ExtractOwnQueries;
      connections: Map<string, Connection>;
      readerStored: readonly ExtractReaderStoredSource[];
      /** Ask once the files are compiled. */
      queryTargets(): readonly ExtractQueryTarget[];
   }> {
      let hasFailed = false;
      let hasEnded = false;
      const config = Package.buildPackageMalloyConfig(
         packagePath,
         connections,
         {
            packageName,
            environment: {
               ...withVersionExtracts(
                  { ...environment, comparedLater: true },
                  { contract, check: "later" },
                  "error",
               ),
               standIn: originStandIns(environment, contract),
            },
         },
         undefined,
         () => hasEnded,
      );
      try {
         const binder = extractBinderOf(config)!;
         const [bound, texts, views, own] = await Promise.all([
            binder.boundFiles(),
            binder.rerootedTexts(),
            binder.viewsReRooted(),
            binder.ownQueries(),
         ]);
         for (const [name, cause] of binder.awayFromTexts()) {
            if (await binder.bindsConnection(name)) {
               throw new ExtractConnectionAwayError(name, { cause });
            }
         }
         const answering = new Map<string, Connection>();
         for (const { name } of environment.connections?.() ?? []) {
            if (name && (await binder.bindsConnection(name))) {
               answering.set(
                  name,
                  await openedInTime(name, () =>
                     config.connections.lookupConnection(name),
                  ),
               );
            }
         }
         return {
            extracts: {
               bound,
               rewrites: [...texts].map(([modelPath, source]) => ({
                  modelPath,
                  source,
               })),
               views,
               ...own,
            },
            connections: answering,
            readerStored: await binder.readerStored(),
            queryTargets: () => binder.queryTargets(),
         };
      } catch (cause) {
         hasFailed = true;
         if (cause instanceof ExtractConnectionAwayError) throw cause;
         const lakes = (environment.connections?.() ?? []).flatMap(
            ({ name, type }) => (name && type === "ducklake" ? [name] : []),
         );
         // It may answer by now, and another that does not is not why.
         if (
            cause instanceof DescribeTimeoutError &&
            lakes.includes(cause.what)
         ) {
            throw new ExtractConnectionAwayError(cause.what, { cause });
         }
         // The scan opens it at several places, and does not say that it did.
         for (const name of lakes) {
            // Not known when the scan itself has failed.
            const binder = extractBinderOf(config)!;
            if (!(await binder.bindsConnection(name).catch(() => true))) {
               continue;
            }
            await openedInTime(name, () =>
               connections().connections.lookupConnection(name),
            ).catch(() => {
               throw new ExtractConnectionAwayError(name, { cause });
            });
         }
         throw cause;
      } finally {
         // Where one of the reads fails, the others go on, and nobody has what
         // they find. The connections answered by one that did not are used yet.
         hasEnded = hasFailed;
         await closeMalloyConfig(config);
      }
   }

   /**
    * What `run` makes of the connections of the package in `packagePath`, which
    * close after it: for a version with no loaded copy.
    */
   public static async withConnectionsOf<R>(
      {
         packageName,
         packagePath,
      }: { packageName: string; packagePath: string },
      connections: () => MalloyConfig,
      environment: ExtractEnvironment,
      run: (config: MalloyConfig) => Promise<R>,
   ): Promise<R> {
      let hasEnded = false;
      const config = Package.buildPackageMalloyConfig(
         packagePath,
         connections,
         { packageName, environment },
         undefined,
         () => hasEnded,
      );
      try {
         return await run(config);
      } finally {
         // Work that was stopped can have reads left that wait for their turn.
         hasEnded = true;
         await closeMalloyConfig(config);
      }
   }

   private static toMalloyConfig(
      input:
         | MalloyConfig
         | Map<string, Connection>
         | LookupConnection<Connection>,
   ): MalloyConfig {
      if (input instanceof MalloyConfig) {
         return input;
      }

      const malloyConfig = new MalloyConfig({ connections: {} });
      malloyConfig.wrapConnections(() =>
         input instanceof Map ? new FixedConnectionMap(input, "duckdb") : input,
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
               // connection's own reason, which names the package's files
               // package-relative and no other path.
               const readable = callerVisibleText(message, packagePath);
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
      // A load's probe stops with it: a large file's count is interrupted.
      const { fields, rowCount } = await rawTableFacts(
         conn,
         duckdbTablePathLiteral(normalizedPath),
         signal,
      );
      const schema = fields.map((field): ApiColumn => {
         return { type: field.type as ApiColumn["type"], name: field.name };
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

/** `error`, its message naming the files of the package in `folder` as a caller may read them. */
function callerVisibleError(error: Error, folder: string): Error {
   rewriteErrorMessage(error, (message) => callerVisibleText(message, folder));
   return error;
}

/** The model a notebook's cell runs in, with the query of the cell. */
function cellModelDef({
   cellModelDef: modelDef,
   cellQueryDef: query,
}: NonNullable<CompiledFile["notebookCells"]>[number]) {
   return query && modelDef ? { ...modelDef, queryList: [query] } : modelDef;
}

/** See {@link ExtractEnvironment.standIn}. A managed database is opened: an extract is built there. */
function originStandIns(
   { connections }: ExtractEnvironment,
   contract: VersionContract,
): NonNullable<ExtractEnvironment["standIn"]> {
   const dialects = dialectsIn(contract);
   return (name) => {
      const config = connections?.().find((one) => one.name === name);
      const dialect = dialects.get(name);
      if (!config?.type || config.type === "ducklake" || !dialect) return;
      return recordConnectionType(
         // A compile asks for no more.
         asNamed(name, dialect) as Connection,
         config.type,
         { config },
      );
   };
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
   /** What a read that the contract lacks gets. */
   onMiss: OnMiss = READ_LIVE_UNRECORDED,
   /** What its file says of them. */
   liveCheck?: KeptVerdicts,
): ExtractEnvironment {
   if (liveCheck?.check === LIVE_CHECK) {
      extracts = {
         ...extracts,
         compared: new Map(liveCheck.verdicts.map((each) => [each.id, each])),
      };
   }
   if (!inputs) return extracts;
   const { contract } = inputs;
   const version: ExtractEnvironment = {
      ...extracts,
      ...(contract ? { answered: contractAnswers(contract, onMiss) } : {}),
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
