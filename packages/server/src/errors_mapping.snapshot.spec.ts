// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   tableExpiredFinding,
   unplannedTableWhy,
} from "./service/inputs/binding_check";
import { MalloyError, type LogMessage } from "@malloydata/malloy";
import { beforeAll, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import * as errors from "./errors";
import {
   AccessDeniedError,
   WorkflowNotFoundError,
   BadRequestError,
   BuildPlanRefreshingError,
   VersionRegistryUnboundError,
   BuildPlanUnavailableError,
   SkillSetsUnavailableError,
   SkillSetNotFoundError,
   ChainedShapeNotCarriedError,
   ContractCaptureFailedError,
   CutSwapUnsettledError,
   FenceStaleError,
   SchemaIncompatibleError,
   DefinitionChangedError,
   ExtractOriginChangedError,
   UpstreamConnectionUnprovenError,
   ChainedUpstreamMissingError,
   CompileRefusedError,
   ConflictError,
   ConnectionAuthError,
   ConnectionSecretUnreadableError,
   ConnectionSetupCrashedError,
   ConnectionError,
   ConnectionFailedError,
   SessionLoginTimeoutError,
   ConnectionNotFoundError,
   ConnectionPoolExhaustedError,
   QueryResourcesExhaustedError,
   ConnectionSaveError,
   ResultShapeError,
   ResultTruncatedError,
   ReportNotFoundError,
   DestinationNotFoundError,
   ContainerNotFoundError,
   DatabaseBusyError,
   DryRunCapacityError,
   DuckDBInstanceReplacingError,
   DuckDBStreamStalledError,
   DuckDBInstanceUnrecoverableError,
   StoreUnrecoverableError,
   DuckLakeCatalogUnavailableError,
   EnvironmentNotFoundError,
   BuiltinEnvironmentError,
   FrozenConfigError,
   SimulationActiveError,
   RoleNotServingError,
   internalErrorToHttpError,
   InvalidArgumentError,
   InvalidModelPathError,
   InvalidQueryRequestError,
   InvalidStateTransitionError,
   MaterializationConflictError,
   IndexSourceUnbuiltError,
   ExtractRefinementRefusedError,
   VersionRefusedError,
   ExtractTargetRefusedError,
   ExtractTimezoneRefusedError,
   extractUnavailable,
   SourceRefusedError,
   InputsRefusedError,
   InputsGenerationStaleError,
   ModelRefusedError,
   VersionLoadRefusedError,
   MaterializationEligibilityError,
   MaterializedTableDropRefusedError,
   DestinationInUseError,
   TableOwnershipError,
   BuildInstructionsInvalidError,
   ContractLocationUnreadableError,
   ContractLocationNotAllowedError,
   ContractRequiredError,
   VersionContractNotFoundError,
   ContractUnavailableError,
   ExtractCatalogUnreadableError,
   InputCheckPendingError,
   ServerStartingError,
   PackageManifestUnavailableError,
   StoredTableUnavailableError,
   ExtractDeclarationsUnreadableError,
   ExtractDeclarationsRefusedError,
   ExtractDescribeOriginRefusedError,
   DuckDBQueryCrashedError,
   MaterializationNotFoundError,
   ModelCompilationError,
   ModelNotFoundError,
   NotQueryableError,
   OffSurfaceError,
   PackageAdmissionRefusedError,
   PackageManifestError,
   PackageNotFoundError,
   PackageFetchFailedError,
   PackageArchiveInvalidError,
   PackageVersionError,
   type PackageVersionErrorReason,
   PayloadTooLargeError,
   PublisherConfigError,
   QueryCompileError,
   QueryCancelledError,
   QueryTimeoutError,
   PackageLoadTimeoutError,
   RenderTagRefusedError,
   ResponseUnserializableError,
   ServerConfigurationError,
   ServiceUnavailableError,
   AdmissionRefusedError,
   SkillNotFoundError,
   StorageCatalogNotFoundError,
   StorageAccessDeniedError,
   StorageDestinationNotFoundError,
   StoredDataMissingError,
   TableNotFoundError,
   UnconfiguredConnectionError,
   UnparseableTextError,
   UnsupportedCatalogFormatError,
   ArchiveTooLargeError,
   VersionFilesMissingError,
   WriteConflictError,
   InstalledFromLocationError,
   WriteRollbackFailedError,
   WriteRolledBackError,
   ManifestBindFailedError,
   WriteVerifyError,
} from "./errors";
import { logger } from "./logger";
import { classifyToolError, mapQuerySetupError } from "./mcp/handler_utils";
import { AuthorizeGrammarError } from "./service/governance/authorize_grammar";

/**
 * Pins how every error the server throws reaches a caller, on both transports:
 *
 *  - REST: internalErrorToHttpError's status and body, and whether it logged.
 *  - MCP: classifyToolError's message and suggestions (and what it logged), and
 *    mapQuerySetupError, whose private setupIdentifier decides
 *    whether a setup failure is classified or reported as internal.
 *
 * One entry per exported error class in errors.ts (more where a field or the
 * message changes the answer: every PackageVersionError reason, each message
 * pattern getMalloyErrorDetails recognizes), plus the non-class inputs the
 * mappers branch on. The golden is the contract the error-table refactor must
 * leave byte-identical. Regenerate after an INTENDED change, then review its
 * diff:
 *
 *    UPDATE_GOLDEN=1 bun test src/errors_mapping.snapshot.spec.ts
 */
const GOLDEN_PATH = path.join(
   __dirname,
   "testdata",
   "errors_mapping.golden.json",
);

const ENV = "env";
const PKG = "pkg";
const MODEL = "m.malloy";
const IDENTIFIER = `${ENV}/${PKG}/${MODEL}`;
const OPERATION = "executeQuery";

function errno(code: string, syscall: string, filePath: string): Error {
   return Object.assign(
      new Error(`${code}: refused, ${syscall} '${filePath}'`),
      { code, syscall, path: filePath, errno: -13 },
   );
}

function problem(code: string, message: string): LogMessage {
   return {
      message,
      severity: "error",
      code,
      at: {
         url: "internal://query.malloy",
         range: {
            start: { line: 0, character: 6 },
            end: { line: 0, character: 12 },
         },
      },
   } as LogMessage;
}

// Typed exhaustively, so a new reason fails the typecheck until it has a case.
const VERSION_REASONS: Record<PackageVersionErrorReason, true> = {
   PACKAGE_VERSION_MISSING: true,
   PACKAGE_VERSION_INVALID: true,
   VERSION_ID_INVALID: true,
   VERSION_NOT_FOUND: true,
   VERSION_CONFLICT: true,
   PACKAGE_IS_VERSIONED: true,
   PACKAGE_NOT_VERSIONED: true,
   VERSION_IS_LATEST: true,
   VERSION_IS_LAST_ACTIVE: true,
   VERSION_BUILDING: true,
   VERSION_NOT_LATEST: true,
   VERSION_ARCHIVED: true,
   INVALID_REQUEST: true,
   PACKAGE_NAME_CASE_CONFLICT: true,
   DELETE_INCOMPLETE: true,
   ENVIRONMENT_FOLDER_SHARED: true,
   ENVIRONMENT_NAME_CASE_CONFLICT: true,
   PACKAGE_TREE_CHANGED: true,
};

const CASES: Array<[string, () => unknown]> = [
   ...(Object.keys(VERSION_REASONS) as PackageVersionErrorReason[]).map(
      (reason): [string, () => unknown] => [
         `PackageVersionError ${reason}`,
         () => new PackageVersionError(reason, `version refused: ${reason}`),
      ],
   ),
   [
      "BuildPlanUnavailableError",
      () => new BuildPlanUnavailableError("build plan could not be derived"),
   ],
   [
      "SkillSetsUnavailableError",
      () =>
         new SkillSetsUnavailableError(
            "Skill sets and workflows are unavailable: skill set directory 'sets/a' cannot be read (EACCES)",
         ),
   ],
   [
      "BuildPlanRefreshingError",
      () => new BuildPlanRefreshingError("build plan is being re-derived"),
   ],
   [
      "VersionRegistryUnboundError",
      () => new VersionRegistryUnboundError("acme"),
   ],
   ["BadRequestError", () => new BadRequestError("bad request")],
   [
      "BadRequestError view not found",
      () => new BadRequestError("View 'by_month' not found in source 'orders'"),
   ],
   [
      "BadRequestError source not found",
      () => new BadRequestError("Source 'orderz' not found"),
   ],
   [
      "BadRequestError query not found",
      () => new BadRequestError("Query 'top_ten' not found"),
   ],
   [
      "BadRequestError field not found",
      () => new BadRequestError("Field 'revenu' not found in source 'orders'"),
   ],
   [
      "BadRequestError undefined reference",
      () => new BadRequestError("Reference to undefined object 'revenu'"),
   ],
   [
      "BadRequestError syntax",
      () => new BadRequestError("no viable alternative at input 'run: ->'"),
   ],
   [
      "BadRequestError cannot connect",
      () => new BadRequestError("Cannot connect to database duckdb"),
   ],
   [
      "BadRequestError invalid query request",
      () =>
         new InvalidQueryRequestError(
            "Invalid query request. Query OR queryName must be defined",
         ),
   ],
   [
      "BadRequestError restricted by message",
      () =>
         new BadRequestError(
            "import statements cannot be used in a restricted query",
         ),
   ],
   [
      "InvalidArgumentError",
      () => new InvalidArgumentError("givens must be an object"),
   ],
   [
      "CompileRefusedError",
      () => new CompileRefusedError("append text may not declare a given"),
   ],
   [
      "InvalidModelPathError",
      () => new InvalidModelPathError("model path escapes the package"),
   ],
   [
      "RenderTagRefusedError",
      () => new RenderTagRefusedError("# link is refused in a document"),
   ],
   [
      "UnparseableTextError",
      () =>
         new UnparseableTextError("the text could not be parsed", "line 1:4"),
   ],
   [
      "EnvironmentNotFoundError",
      () => new EnvironmentNotFoundError("Environment env not found"),
   ],
   [
      "EnvironmentNotFoundError with lookup",
      () =>
         new EnvironmentNotFoundError("Environment env not found", {
            environmentName: ENV,
            availableEnvironments: ["examples", "other"],
         }),
   ],
   [
      "EnvironmentNotFoundError with empty lookup",
      () =>
         new EnvironmentNotFoundError("Environment env not found", {
            environmentName: ENV,
            availableEnvironments: [],
         }),
   ],
   [
      "PackageNotFoundError",
      () => new PackageNotFoundError("Package pkg not found"),
   ],
   [
      "PackageNotFoundError caused by EACCES",
      () =>
         new PackageNotFoundError("Package pkg not found", {
            cause: errno("EACCES", "open", "/srv/publisher_data/env/pkg"),
         }),
   ],
   [
      "PackageFetchFailedError (refused)",
      () =>
         new PackageFetchFailedError(
            "the location did not serve it",
            "refused",
         ),
   ],
   [
      "PackageFetchFailedError (unreachable)",
      () =>
         new PackageFetchFailedError(
            "the location could not be reached",
            "unreachable",
         ),
   ],
   [
      "PackageArchiveInvalidError",
      () => new PackageArchiveInvalidError("not a readable zip archive"),
   ],
   ["ModelNotFoundError", () => new ModelNotFoundError("Model not found")],
   ["ReportNotFoundError", () => new ReportNotFoundError("Report not found")],
   ["SkillNotFoundError", () => new SkillNotFoundError("Skill not found")],
   [
      "WorkflowNotFoundError",
      () => new WorkflowNotFoundError("Workflow not found"),
   ],
   [
      "WorkflowNotFoundError for a workflow the package refuses",
      () =>
         new WorkflowNotFoundError(
            "Workflow 'w' is not served: a reason. Fix: correct it.",
            "WORKFLOW_NOT_SERVED",
         ),
   ],
   [
      "WorkflowNotFoundError for a workflow the package does not declare",
      () =>
         new WorkflowNotFoundError(
            "No workflow named 'w' is declared in package 'pkg'.",
            "WORKFLOW_NOT_DECLARED",
         ),
   ],
   [
      "SkillSetNotFoundError for a file the set does not hold",
      () =>
         new SkillSetNotFoundError(
            "Skill file 'a/SKILL.md' not found in skill set 's' in package 'pkg'.",
         ),
   ],
   [
      "SkillSetNotFoundError for a set the package refuses",
      () =>
         new SkillSetNotFoundError(
            "Skill set 's' is not served: a reason. Fix: correct it.",
            "SKILL_SET_NOT_SERVED",
         ),
   ],
   [
      "SkillSetNotFoundError for a set the package does not declare",
      () =>
         new SkillSetNotFoundError(
            "No skill set named 's' is declared in package 'pkg'.",
            "SKILL_SET_NOT_DECLARED",
         ),
   ],
   ["ConflictError", () => new ConflictError("already exists")],
   [
      "ConnectionNotFoundError",
      () => new ConnectionNotFoundError("Connection pg not found"),
   ],
   [
      "TableNotFoundError",
      () => new TableNotFoundError('relation "orders" does not exist'),
   ],
   [
      "ConnectionError",
      () => new ConnectionError("connect ECONNREFUSED 10.0.0.5:5432"),
   ],
   [
      "ConnectionError callerSafe",
      () =>
         new ConnectionError("The connection is read-only.", {
            callerSafe: true,
         }),
   ],
   [
      "ConnectionFailedError",
      () => new ConnectionFailedError("getaddrinfo ENOTFOUND db.internal"),
   ],
   [
      "SessionLoginTimeoutError",
      () => new SessionLoginTimeoutError("pg", 10_000),
   ],
   ["UnconfiguredConnectionError", () => new UnconfiguredConnectionError("pg")],
   [
      "ConnectionPoolExhaustedError",
      () => new ConnectionPoolExhaustedError("The connection pool is full."),
   ],
   [
      "ConnectionPoolExhaustedError (a catalog read's pool)",
      () =>
         ConnectionPoolExhaustedError.forSessions({
            connection: "pg",
            class: "query",
            catalogConnection: true,
            cap: 4,
            inUse: 4,
            waiting: 2,
            waitedMs: 10_000,
            cause: "cap",
         }),
   ],
   [
      "ConnectionPoolExhaustedError (a build's pool)",
      () =>
         ConnectionPoolExhaustedError.forSessions({
            connection: "pg",
            class: "build",
            cap: 2,
            inUse: 2,
            waiting: 1,
            waitedMs: 10_000,
            cause: "queue_full",
         }),
   ],
   [
      "DuckDBInstanceUnrecoverableError",
      () => new DuckDBInstanceUnrecoverableError(),
   ],
   ["StoreUnrecoverableError", () => new StoreUnrecoverableError()],
   ["ResultTruncatedError", () => new ResultTruncatedError(50000, 99000)],
   [
      "QueryResourcesExhaustedError",
      () =>
         new QueryResourcesExhaustedError(
            "Query execution failed: this query needed more memory than the server allows.",
            { exhaustion: "spill_refused" },
         ),
   ],
   [
      "QueryResourcesExhaustedError (memory)",
      () =>
         new QueryResourcesExhaustedError(
            "Query execution failed: this query needed more memory than the server allows. Raise PUBLISHER_DUCKDB_MEMORY_LIMIT, or narrow the query.",
            { exhaustion: "memory" },
         ),
   ],
   ["ResultShapeError", () => new ResultShapeError()],
   [
      "DestinationNotFoundError",
      () => new DestinationNotFoundError("No destination named warehouse"),
   ],
   [
      "ContainerNotFoundError",
      () => new ContainerNotFoundError("No dataset named analytics"),
   ],
   [
      "StorageDestinationNotFoundError",
      () => new StorageDestinationNotFoundError("No storage destination"),
   ],
   [
      "StorageCatalogNotFoundError",
      () => new StorageCatalogNotFoundError("No storage catalog"),
   ],
   [
      "ConnectionAuthError",
      () =>
         new ConnectionAuthError(
            'password authentication failed for user "analytics"',
         ),
   ],
   [
      "ConnectionSecretUnreadableError",
      () => new ConnectionSecretUnreadableError("warehouse", "password"),
   ],
   [
      "StorageAccessDeniedError",
      () =>
         new StorageAccessDeniedError(
            "HTTP Error: HTTP GET error on 'https://storage.googleapis.com/bucket/org_1/db_2/t/data_0.parquet' (HTTP 403 Forbidden)",
            "trips",
         ),
   ],
   [
      "StoredDataMissingError",
      () =>
         new StoredDataMissingError("orders", {
            cause: new Error(
               'IO Error: Cannot open file "/data/lake/extracts/t/ducklake-1.parquet": No such file or directory',
            ),
         }),
   ],
   [
      "UnsupportedCatalogFormatError",
      () => new UnsupportedCatalogFormatError("iceberg is not supported"),
   ],
   [
      "ModelCompilationError",
      () => new ModelCompilationError({ message: "model does not compile" }),
   ],
   [
      "VersionFilesMissingError",
      () => new VersionFilesMissingError("version files are missing"),
   ],
   [
      "ArchiveTooLargeError",
      () => new ArchiveTooLargeError("past a fixed limit"),
   ],
   [
      "PackageManifestError",
      () => new PackageManifestError("publisher.json: version is not semver"),
   ],
   [
      "MaterializationEligibilityError",
      () =>
         new MaterializationEligibilityError({
            message: "source reads a given",
            reason: "reads_given",
         }),
   ],
   [
      "ChainedUpstreamMissingError",
      () =>
         new ChainedUpstreamMissingError(["orders"], "upstream orders missing"),
   ],
   [
      "ChainedShapeNotCarriedError",
      () => new ChainedShapeNotCarriedError("shape not carried"),
   ],
   [
      "ContractCaptureFailedError",
      () =>
         new ContractCaptureFailedError(
            "lake.orders_t",
            "its collations did not read",
         ),
   ],
   [
      "CutSwapUnsettledError",
      () =>
         new CutSwapUnsettledError("lake.orders_t", "its backup did not move"),
   ],
   [
      "DefinitionChangedError",
      () =>
         new DefinitionChangedError(
            "c_mat",
            "c_mat__ead66b000000",
            "c_mat__8cc09a000000",
         ),
   ],
   [
      "ExtractOriginChangedError",
      () => new ExtractOriginChangedError(["credible.x__ead66b000000"]),
   ],
   [
      "SchemaIncompatibleError",
      () =>
         new SchemaIncompatibleError(
            "'v' was not built over its upstream 'a''s table a_t in 'lake'",
         ),
   ],
   [
      "UpstreamConnectionUnprovenError",
      () =>
         new UpstreamConnectionUnprovenError(
            "daily",
            [
               {
                  name: "orders",
                  detail:
                     "'orders''s manifest entry names no connectionName, and another configured connection may share the digest of 'warehouse', so its address does not say which connection built it",
               },
            ],
            ["abc123"],
         ),
   ],
   [
      "PublisherConfigError",
      () =>
         new PublisherConfigError(
            "publisher.config.json",
            new SyntaxError("Unexpected token } in JSON"),
         ),
   ],
   [
      "ServerConfigurationError",
      () => new ServerConfigurationError("credentials path is a directory"),
   ],
   ["FrozenConfigError", () => new FrozenConfigError()],
   [
      "BuiltinEnvironmentError",
      () => new BuiltinEnvironmentError("logs", "deleting it"),
   ],
   [
      "SimulationActiveError",
      () => new SimulationActiveError("creating a materialization"),
   ],
   [
      "RoleNotServingError",
      () => new RoleNotServingError("GET", "/api/v0/environments"),
   ],
   ["AccessDeniedError", () => new AccessDeniedError("access refused")],
   [
      "AccessDeniedError row filter",
      () => AccessDeniedError.forSource("orders", "row_filter"),
   ],
   [
      "BuildInstructionsInvalidError",
      () =>
         new BuildInstructionsInvalidError(
            "Instruction references unknown sourceEntityId 'e9'",
         ),
   ],
   [
      "ContractLocationUnreadableError",
      () =>
         new ContractLocationUnreadableError(
            "No contract at gs://host/contracts/sales-1.0.0.json.",
         ),
   ],
   [
      "ContractLocationNotAllowedError",
      () =>
         new ContractLocationNotAllowedError(
            "`contractLocation` is in no configured object-store root: it must be under this server's package storage or a configured contractLocationRoots root.",
         ),
   ],
   [
      "ExtractDescribeOriginRefusedError",
      () =>
         new ExtractDescribeOriginRefusedError(
            "'lake' is a DuckDB connection, which can read files when it describes a query: an extract's origin through a publisher proxy is never a DuckDB, DuckLake or MotherDuck connection",
         ),
   ],
   ["InputCheckPendingError", () => new InputCheckPendingError("orders")],
   ["ServerStartingError", () => new ServerStartingError()],
   [
      "ContractLocationUnreadableError/why",
      () =>
         new ContractLocationUnreadableError(
            "The file at gs://host/c.json is no contract that this release can read.",
            "format_unsupported",
         ),
   ],
   [
      "VersionContractNotFoundError",
      () =>
         new VersionContractNotFoundError(
            "Version 1.0.0 has no contract yet.",
            [
               {
                  connectionName: "wh",
                  handle: "s.orders",
                  reason: "table_unreadable",
               },
            ],
         ),
   ],
   ["ContractRequiredError", () => new ContractRequiredError()],
   [
      "ContractUnavailableError",
      () =>
         new ContractUnavailableError(
            "The contract at gs://host/c.json could not be read now. Nothing was changed. Send the request again.",
            "storage_unavailable",
         ),
   ],
   [
      "StoredTableUnavailableError",
      () => new StoredTableUnavailableError("orders"),
   ],
   [
      "PackageManifestUnavailableError",
      () => new PackageManifestUnavailableError("orders"),
   ],
   [
      "StoredTableUnavailableError (an extract)",
      () => new StoredTableUnavailableError({ extract: "lake.orders" }),
   ],
   [
      "ExtractCatalogUnreadableError",
      () =>
         new ExtractCatalogUnreadableError(
            "credible.orders cannot be read now: the destination's catalog could not be read: metadata read timed out. Retry shortly",
         ),
   ],
   [
      "ExtractDeclarationsUnreadableError",
      () =>
         new ExtractDeclarationsUnreadableError(
            "The package's #(extract) declarations could not be read, so its routes on credible are refused until they can: reload the package once its models load.",
         ),
   ],
   [
      "ExtractDeclarationsRefusedError",
      () =>
         new ExtractDeclarationsRefusedError(
            "The package's #(extract) declarations cannot be bound:\nm.malloy:2: [extract-destination-unconfigured] lake.orders: lake is not a connection this environment configures",
            [
               {
                  code: "extract-destination-unconfigured",
                  modelPath: "m.malloy",
                  line: 2,
                  message:
                     "lake.orders: lake is not a connection this environment configures",
                  connection: "lake",
               },
            ],
         ),
   ],
   [
      "ConnectionSetupCrashedError",
      () => new ConnectionSetupCrashedError("INTERNAL", "lake"),
   ],
   [
      "DuckDBQueryCrashedError",
      () =>
         new DuckDBQueryCrashedError(
            "Query execution failed: this request crashed the connection's database engine (a DuckDB INTERNAL error); do not resend it unchanged.",
         ),
   ],
   [
      "TableOwnershipError owned elsewhere",
      () =>
         new TableOwnershipError(
            "table_owned_elsewhere",
            "another package holds analytics.orders",
         ),
   ],
   [
      "TableOwnershipError unverified",
      () =>
         new TableOwnershipError(
            "table_ownership_unverified",
            "who holds analytics.orders could not be read",
         ),
   ],
   [
      "AccessDeniedError authorize denial",
      () =>
         new AccessDeniedError(
            'Access denied for source "orders": its authorize gate was not satisfied.',
            { source: "orders" },
         ),
   ],
   [
      "QueryCompileError",
      () =>
         new QueryCompileError("query does not compile", [
            problem("field-not-found", "'revenu' is not defined"),
         ]),
   ],
   [
      "QueryCompileError restricted",
      () =>
         new QueryCompileError("query does not compile", [
            problem(
               "restricted-construct-forbidden",
               "import statements cannot be used in a restricted query",
            ),
            problem("field-not-found", "'x' is not defined"),
         ]),
   ],
   [
      "NotQueryableError",
      () => new NotQueryableError("No queryable source named orders"),
   ],
   [
      "OffSurfaceError",
      () =>
         new OffSurfaceError(
            "Model staging.malloy is not published by this package.",
         ),
   ],
   [
      "MaterializationNotFoundError",
      () => new MaterializationNotFoundError("No materialization m1"),
   ],
   [
      "MaterializationConflictError",
      () => new MaterializationConflictError("a build is running"),
   ],
   [
      "FenceStaleError",
      () => new FenceStaleError("epoch 3 is older than 4", 3, 4),
   ],
   [
      "IndexSourceUnbuiltError unbuilt",
      () => new IndexSourceUnbuiltError("orders", "awaiting_build"),
   ],
   [
      "IndexSourceUnbuiltError refused",
      () => new IndexSourceUnbuiltError("orders", "refused"),
   ],
   [
      "SourceRefusedError extract not built",
      () =>
         extractUnavailable(
            "EXTRACT_AWAITING_BUILD",
            "credible.orders",
            {
               queryName: "orders_extract",
               modelPath: "sales.malloy",
            },
            {
               id: "",
               scope: "source",
               cause: "origin",
               code: "load-table-unbuilt",
               severity: "error",
               message:
                  "No stored table of source credible.orders is built yet.",
               why: "It never answers live, and no table of it has been built or bound here yet. It answers once a build lands and passes its check.",
               phase: "query",
               detectedAt: new Date(0).toISOString(),
            },
         ),
   ],
   [
      "SourceRefusedError extract refused",
      () =>
         extractUnavailable(
            "EXTRACT_REFUSED",
            "credible.orders",
            { queryName: "orders_extract", modelPath: "sales.malloy" },
            {
               id: "",
               scope: "source",
               cause: "origin",
               code: "extract-type-unmapped",
               severity: "error",
               message:
                  "The extract credible.orders was refused when the package loaded.",
               why: "The finding's code says why; it answers once the package or its origin is fixed.",
               phase: "query",
               detectedAt: new Date(0).toISOString(),
            },
            "extract-type-unmapped: orders_extract.tags is array on pg; no DuckDB type holds it exactly",
            { findingCode: "extract-type-unmapped" },
         ),
   ],
   [
      "InputsRefusedError",
      () =>
         new InputsRefusedError([
            {
               id: "3f8966d3fcfcbad3",
               scope: "source",
               cause: "origin",
               code: "load-table-missing",
               severity: "error",
               message: "The input of a source does not exist.",
               why: "The table the version's contract is bound to was not found.",
               phase: "load",
               detectedAt: "2026-12-12T00:00:00.000Z",
            },
         ]),
   ],
   ["InputsGenerationStaleError", () => new InputsGenerationStaleError(7, 6)],
   [
      "SourceRefusedError",
      () =>
         new SourceRefusedError("orders", {
            id: "3f8966d3fcfcbad3",
            scope: "source",
            cause: "origin",
            code: "load-type-field-missing",
            severity: "error",
            message: "A source reads a column its input no longer has.",
            why: "A column in the version's contract is absent from the table it is bound to.",
            phase: "load",
            detectedAt: "2026-12-12T00:00:00.000Z",
         }),
   ],
   [
      "ModelRefusedError",
      () =>
         new ModelRefusedError("broken.malloy", {
            id: "5b1e0c2a9d4f7e31",
            scope: "model",
            cause: "model_text",
            code: "load-model-refused",
            severity: "error",
            message:
               "Model file broken.malloy did not compile, so it is refused.",
            why: "'no_such_field' is not defined",
            location: { sourceName: "broken.malloy" },
            phase: "load",
            detectedAt: "2026-12-12T00:00:00.000Z",
         }),
   ],
   [
      "VersionLoadRefusedError",
      () =>
         new VersionLoadRefusedError([
            {
               id: "9a0c3d1e2b4f5a67",
               scope: "model",
               cause: "model_text",
               code: "load-curation-refused",
               severity: "error",
               message:
                  "The version's curation file index.malloy did not compile, so the version is refused.",
               why: "'no_such_field' is not defined",
               location: { sourceName: "index.malloy" },
               phase: "load",
               detectedAt: "2026-12-12T00:00:00.000Z",
            },
         ]),
   ],
   [
      "VersionRefusedError",
      () =>
         new VersionRefusedError(
            "The version is not loaded. Its files are refused.",
         ),
   ],
   [
      "ExtractRefinementRefusedError",
      () =>
         new ExtractRefinementRefusedError(
            "it does not compile against orders -> by_name's outputs: 'no_such_field' is not defined",
            {
               target: "credible.by_name",
               sourceName: "orders",
               viewName: "by_name",
               modelPath: "sales.malloy",
            },
         ),
   ],
   [
      "ExtractRefinementRefusedError where",
      () =>
         new ExtractRefinementRefusedError(
            "its where: names revenue, which orders_q outputs as something other than orders's revenue (a measure, its own definition, or another value under that name), so it would filter the stored output where live filters orders's rows; filter in a later stage (orders_q -> { where: … }) instead",
            {
               target: "credible.orders_q",
               queryName: "orders_q",
               modelPath: "sales.malloy",
            },
         ),
   ],
   [
      "ExtractRefinementRefusedError no target",
      () =>
         new ExtractRefinementRefusedError(
            "A query may not name __publisher_x…: those names are the extracts compile's own",
         ),
   ],
   [
      "ExtractTimezoneRefusedError",
      () =>
         new ExtractTimezoneRefusedError(
            {
               target: "credible.daily",
               sourceName: "daily",
               modelPath: "sales.malloy",
            },
            "day",
         ),
   ],
   [
      "ExtractTargetRefusedError",
      () =>
         new ExtractTargetRefusedError(
            "extract-target-introspection: credible table credible.main.orders is refused in package sales, which declares it an extract target: the package reads it only from its extract, and the database's own table of that name is not the extract.",
         ),
   ],
   [
      // An extract past its freshness bound: EXTRACT_EXPIRED is retired, and
      // its `extract` object (since 0.26.0) tells it from a stored table's.
      "SourceRefusedError load-table-expired",
      () =>
         errors.extractExpired(
            "credible.orders",
            { queryName: "orders_extract", modelPath: "sales.malloy" },
            tableExpiredFinding(
               "credible.orders",
               { environment: "prod", package: "sales" },
               new Date("2026-12-12T00:00:00.000Z"),
            ),
         ),
   ],
   [
      // A stored table past its bound, with a refusing fallback: no extract.
      "SourceRefusedError load-table-expired stored table",
      () =>
         new SourceRefusedError(
            "orders",
            tableExpiredFinding(
               "orders",
               { environment: "prod", package: "sales" },
               new Date("2026-12-12T00:00:00.000Z"),
            ),
         ),
   ],
   [
      // A `refuse` table that is planned and not built yet: a retry is advised.
      "SourceRefusedError load-table-unbuilt stored table",
      () =>
         new SourceRefusedError(
            "orders",
            tableExpiredFinding(
               "orders",
               { environment: "prod", package: "sales" },
               new Date("2026-12-12T00:00:00.000Z"),
               undefined,
               "load-table-unbuilt",
            ),
         ),
   ],
   [
      // A `refuse` table that can never be built as its model is written: no retry.
      "SourceRefusedError load-table-unbuilt never built",
      () =>
         new SourceRefusedError(
            "orders",
            {
               ...tableExpiredFinding(
                  "orders",
                  { environment: "prod", package: "sales" },
                  new Date("2026-12-12T00:00:00.000Z"),
                  undefined,
                  "load-table-unbuilt",
               ),
               why: unplannedTableWhy("reads_given"),
            },
            undefined,
            false,
            undefined,
            true,
         ),
   ],
   [
      "MaterializedTableDropRefusedError in use",
      () =>
         new MaterializedTableDropRefusedError(
            "TABLE_IN_USE",
            "a committed run names analytics.orders",
         ),
   ],
   [
      "MaterializedTableDropRefusedError owned elsewhere",
      () =>
         new MaterializedTableDropRefusedError(
            "TABLE_OWNED_ELSEWHERE",
            "another package marked analytics.orders",
         ),
   ],
   [
      "MaterializedTableDropRefusedError unverified",
      () =>
         new MaterializedTableDropRefusedError(
            "TABLE_OWNERSHIP_UNVERIFIED",
            "nothing proves analytics.orders is this package's",
         ),
   ],
   [
      "DestinationInUseError",
      () =>
         new DestinationInUseError(
            ["lake"],
            [{ packageName: "sales", versionId: "1.0.0" }],
         ),
   ],
   ["WriteConflictError", () => new WriteConflictError("file changed")],
   [
      "WriteConflictError (FILE_EXISTS)",
      () => new WriteConflictError("file exists", "FILE_EXISTS"),
   ],
   [
      "InstalledFromLocationError",
      () =>
         new InstalledFromLocationError(
            "installed from gs://b/p.zip; a reload would discard the change",
         ),
   ],
   [
      "WriteRolledBackError",
      () =>
         new WriteRolledBackError("the reload failed; restored", {
            cause: new Error("compile failed"),
         }),
   ],
   [
      "ManifestBindFailedError",
      () =>
         new ManifestBindFailedError(
            "s3://bucket/manifest.json",
            new Error("fetch failed"),
            false,
         ),
   ],
   [
      "ManifestBindFailedError (not found)",
      () =>
         new ManifestBindFailedError(
            "s3://bucket/manifest.json",
            new Error("No build manifest at s3://bucket/manifest.json"),
            false,
            "not_found",
         ),
   ],
   [
      "ManifestBindFailedError (refused fetch)",
      () =>
         new ManifestBindFailedError(
            "s3://bucket/manifest.json",
            new Error("HTTP 403"),
            false,
            undefined,
            false,
            "refused",
         ),
   ],
   [
      "ManifestBindFailedError (unreachable fetch)",
      () =>
         new ManifestBindFailedError(
            "s3://bucket/manifest.json",
            new Error("ECONNRESET"),
            false,
            undefined,
            false,
            "unreachable",
         ),
   ],
   [
      "ManifestBindFailedError (transient)",
      () =>
         new ManifestBindFailedError(
            "s3://bucket/manifest.json",
            new Error("sorry, too many clients already"),
            false,
            undefined,
            true,
         ),
   ],
   [
      "ManifestBindFailedError (invalid)",
      () =>
         new ManifestBindFailedError(
            "s3://bucket/manifest.json",
            new Error("not a JSON object"),
            false,
            "invalid",
         ),
   ],
   [
      "WriteRollbackFailedError",
      () => new WriteRollbackFailedError("the restore failed"),
   ],
   [
      "ConnectionSaveError",
      () =>
         new ConnectionSaveError(
            'Environment "env" was updated, but the server could not save connection(s) "pg".',
            ["pg"],
         ),
   ],
   ["WriteVerifyError", () => new WriteVerifyError("written text differs")],
   [
      "InvalidStateTransitionError",
      () => new InvalidStateTransitionError("cannot go from built to pending"),
   ],
   [
      "ServiceUnavailableError",
      () =>
         new ServiceUnavailableError(
            "Theme storage is still initializing. Retry shortly.",
         ),
   ],
   [
      "AdmissionRefusedError",
      () => new AdmissionRefusedError("memory limit reached"),
   ],
   [
      "PackageAdmissionRefusedError",
      () => new PackageAdmissionRefusedError("package load refused"),
   ],
   [
      "DatabaseBusyError",
      () =>
         new DatabaseBusyError(
            "pg",
            "Connection 'pg' has no free database session: this server opens at most 10 at a time for it, and none came free within 30 s. Retry once fewer queries are running on this connection.",
         ),
   ],
   ["DuckDBInstanceReplacingError", () => new DuckDBInstanceReplacingError()],
   ["DuckDBStreamStalledError", () => new DuckDBStreamStalledError(600_000)],
   [
      "DuckLakeCatalogUnavailableError",
      () => new DuckLakeCatalogUnavailableError("lake"),
   ],
   [
      "DryRunCapacityError",
      () => new DryRunCapacityError("dry-run capacity reached"),
   ],
   [
      "PayloadTooLargeError",
      () => new PayloadTooLargeError("result exceeds the byte cap", "bytes"),
   ],
   [
      "PayloadTooLargeError request body",
      () => new PayloadTooLargeError("`files` holds 501 files"),
   ],
   [
      "ResponseUnserializableError",
      () => new ResponseUnserializableError("result cannot be serialized"),
   ],
   ["QueryTimeoutError", () => new QueryTimeoutError("query timed out")],
   [
      "QueryCancelledError",
      () => new QueryCancelledError("Query cancelled: client disconnected"),
   ],
   [
      "PackageLoadTimeoutError at the load's deadline",
      () =>
         new PackageLoadTimeoutError(
            "sales",
            "waiting for a package-load worker",
            "packageLoad.timeoutMs",
            240000,
         ),
   ],
   [
      "PackageLoadTimeoutError after a request recorded something",
      () =>
         new PackageLoadTimeoutError(
            "sales",
            "compiling",
            "packageLoad.jobTimeoutMs",
            240000,
            "version 1.0.0's manifest location gs://b/m.json was recorded before the load, and stays",
         ),
   ],
   [
      "PackageLoadTimeoutError past the compile budget",
      () =>
         new PackageLoadTimeoutError(
            "sales",
            "compiling",
            "packageLoad.jobTimeoutMs",
            240000,
         ),
   ],
   // Not classes of errors.ts, but inputs the mappers branch on.
   [
      "AuthorizeGrammarError (service/governance/authorize_grammar.ts)",
      () => new AuthorizeGrammarError("compound_boolean", "authorize: or"),
   ],
   [
      "MalloyError",
      () =>
         new MalloyError("model error", [
            problem("field-not-found", "'x' is not defined"),
         ]),
   ],
   ["Error", () => new Error("something broke at /srv/secret/path")],
   ["Error EACCES", () => errno("EACCES", "mkdir", "/srv/publisher_data/env")],
   [
      "body-parser entity.too.large",
      () =>
         Object.assign(new Error("request entity too large"), {
            type: "entity.too.large",
            status: 413,
            expose: true,
         }),
   ],
   ["non-Error value", () => "a thrown string"],
];

type Logged = Array<[string, string]>;

/** Runs `fn`, returning what it logged at warn and error, by summary. */
async function capturingLogs<T>(
   fn: () => T | Promise<T>,
): Promise<{ value: T; logs: Logged }> {
   const logs: Logged = [];
   const warn = spyOn(logger, "warn").mockImplementation(((summary: string) => {
      logs.push(["warn", summary]);
      return logger;
   }) as never);
   const error = spyOn(logger, "error").mockImplementation(((
      summary: string,
   ) => {
      logs.push(["error", summary]);
      return logger;
   }) as never);
   try {
      return { value: await fn(), logs };
   } finally {
      warn.mockRestore();
      error.mockRestore();
   }
}

async function mapError(make: () => unknown) {
   const sample = make();
   let http: unknown = null; // internalErrorToHttpError takes an Error only
   if (sample instanceof Error) {
      let logged = false;
      const { value, logs } = await capturingLogs(() =>
         internalErrorToHttpError(make() as Error, {
            onLogged: () => (logged = true),
         }),
      );
      http = { ...value, logged, logs };
   }
   const mcp = await capturingLogs(() =>
      classifyToolError(OPERATION, IDENTIFIER, make()),
   );
   const setup = await capturingLogs(() =>
      mapQuerySetupError(make(), {
         environmentName: ENV,
         packageName: PKG,
         modelPath: MODEL,
      }),
   );
   return {
      class: sample instanceof Error ? sample.constructor.name : null,
      http,
      mcp: { ...mcp.value, logs: mcp.logs },
      mcpSetup: { ...setup.value, logs: setup.logs },
   };
}

describe("error mapping snapshot", () => {
   let rendered: string;
   let snapshot: Record<string, Awaited<ReturnType<typeof mapError>>>;

   beforeAll(async () => {
      snapshot = {};
      // ADMISSION_REFUSED's Retry-After is jittered from 5 to 10 seconds
      // (admissionRetryAfterSeconds); the golden records its floor.
      const random = spyOn(Math, "random").mockReturnValue(0);
      try {
         for (const [name, make] of CASES) {
            expect(snapshot[name]).toBeUndefined();
            snapshot[name] = await mapError(make);
         }
      } finally {
         random.mockRestore();
      }
      rendered = `${JSON.stringify(snapshot, null, 2)}\n`;
      if (process.env.UPDATE_GOLDEN === "1") {
         fs.mkdirSync(path.dirname(GOLDEN_PATH), { recursive: true });
         fs.writeFileSync(GOLDEN_PATH, rendered);
      }
   });

   it("matches the committed golden", () => {
      const golden = fs
         .readFileSync(GOLDEN_PATH, "utf8")
         .replace(/\r\n/g, "\n");
      expect(rendered).toBe(golden);
   });

   it("documents every reason it answers, in the v0 spec and the docs table", () => {
      const repo = path.join(import.meta.dir, "..", "..", "..");
      const spec = fs.readFileSync(path.join(repo, "api-doc.yaml"), "utf8");
      const known = spec.slice(spec.indexOf("Known values:"));
      const docs = fs.readFileSync(
         path.join(repo, "docs", "api-overview.md"),
         "utf8",
      );
      const answered = new Set(
         Object.values(snapshot).flatMap((s) => {
            const http = s.http as { json?: { reason?: string } } | null;
            const reason = http?.json?.reason;
            return reason ? [reason] : [];
         }),
      );
      const undocumented = [...answered].filter(
         (reason) =>
            !new RegExp(`\\b${reason}\\b`).test(
               known.slice(0, known.indexOf("problems:")),
            ) || !docs.includes(`| \`${reason}\``),
      );
      expect(undocumented).toEqual([]);
   });

   it("covers every error class errors.ts exports", () => {
      const exported = Object.entries(errors).filter(
         ([, value]) =>
            typeof value === "function" &&
            (value as { prototype?: unknown }).prototype instanceof Error,
      );
      expect(exported.length).toBeGreaterThan(50);
      const covered = new Set(
         CASES.map(([, make]) => make())
            .filter((e): e is Error => e instanceof Error)
            .map((e) => e.constructor),
      );
      // A new class needs a CASES entry (and a regenerated golden) here.
      const missing = exported
         .filter(([, cls]) => !covered.has(cls as ErrorConstructor))
         .map(([name]) => name);
      expect(missing).toEqual([]);
   });

   it("gives every exported error class its own kind and table row", () => {
      // The typecheck holds the table to the kinds; this holds the classes to
      // the kinds. A subclass that does not override `kind` would silently
      // answer from its parent's row.
      const registered = new Map<unknown, string>(
         Object.entries(errors.ERROR_CLASSES_FOR_TESTS).map(([kind, cls]) => [
            cls,
            kind,
         ]),
      );
      const problems: string[] = [];
      for (const [name, value] of Object.entries(errors)) {
         if (
            typeof value !== "function" ||
            !((value as { prototype?: unknown }).prototype instanceof Error)
         ) {
            continue;
         }
         const kind = registered.get(value);
         const own = Object.getOwnPropertyDescriptor(value.prototype, "kind");
         if (kind === undefined) problems.push(`${name}: not registered`);
         else if (!own?.get) problems.push(`${name}: no own kind`);
         else if (own.get.call(value.prototype) !== kind) {
            problems.push(`${name}: kind is not ${kind}`);
         } else if (!(kind in errors.ERROR_TABLE)) {
            problems.push(`${name}: no row for ${kind}`);
         }
      }
      expect(problems).toEqual([]);
      for (const [, make] of CASES) {
         const error = make();
         const kind = errors.errorKind(error);
         // A refused filesystem access on the cause chain answers from its
         // own row, whatever the error's class.
         if (
            error instanceof Error &&
            registered.has(error.constructor) &&
            !errors.filesystemAccessFailure(error)
         ) {
            expect(kind as string).toBe(registered.get(error.constructor)!);
         }
      }
   });
});
