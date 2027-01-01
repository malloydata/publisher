// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Materialization's one public entry: what the rest of the server may import
 * from this module, besides the shared vocabulary in `domain/`.
 *
 * The package facade (`PackageMaterialization`), the run's services
 * (`MaterializationService`, `Reclaimer`, `MaterializationScheduler`) and the
 * host port's types. Callers outside the module still reach past it into the
 * layers; each is listed in the import-direction allowlist with the
 * step that moves it here, and the list only shrinks.
 *
 * Re-exports only.
 */

export { PackageMaterialization } from "./package_materialization";
export { BUILD_PLAN_REFRESH_WAIT_MS } from "./plan_lifecycle";
export type {
   BindFrom,
   BindReads,
   BindVersion,
   BoundVersion,
   ConnectionNow,
} from "./bind_version";
export { addressesNow, boundVersion, withoutPassedKeys } from "./bind_version";
export {
   askStringsLogged,
   bindVersion,
   noteEntriesWithoutGeneration,
   logBindOutcome,
   columnsForBind,
} from "./binding_lifecycle";
export { containersToRead, containerWarnings } from "./plan/container_warnings";
export {
   type WrittenModel,
   withoutThoseOnKeysOf,
   writtenModelsOf,
} from "./written_models";
export {
   fieldsStoredIn,
   type PreviewTables,
   previewTablesOf,
} from "./preview_tables";
export type { CopiesAsIfBuilt } from "./serve_verdicts";
export { withNameProblems } from "./plan/load_gate_text";
export { plansAnyTable } from "./domain/one_plan";
export { sourceChain } from "./text/source_map";
export { withheldKeysOf } from "./plan/addressing";
export { connectionMismatch, connectionsByAddress } from "./serve/bind";
export {
   type AskedStrings,
   keepingLastStrings,
   type StringAnswer,
   stringCapabilitiesFrom,
   stringQuestions,
   stringsAreRead,
} from "./serve/string_answers";
export { addressMoved } from "./domain/binding";
export type { MaterializationConfigInput } from "./plan/materialization_config_validation";
export type { Snapshot, WrittenSaves } from "./domain/binding";
export type { FreshnessManifest } from "./domain/types";
export type { CopyReport } from "./serve/copy_report";
export { unknownUpstreams } from "./plan/index_upstreams";
export { reportAdoptedPlan, reportPlanMade } from "./run/run_telemetry";
export type { StoredTables } from "./plan/stored_tables";
export type { BuildModels } from "./plan/build_models";
export type { BuildPlanInputs } from "./plan/build_plan_compile";
export type { PackageToRun } from "./run/run_plan";
export { loadVerdictOfPlan } from "./package_warnings";
export {
   materializationSummary,
   type MaterializationSummary,
} from "./materialization_summary";
export {
   applyLoadSessionSettings,
   CommitOutcomeUnknownError,
   createLocalDataPaths,
   inTransaction,
   isCatalogDestination,
   type IsolatedSessionConnection,
   lockDownDestinationSession,
   lostCreateRace,
   pinSessionToUTC,
   removeStaleBuildDirs,
   withIsolatedSession,
} from "./run/materialization_build_session";
export { readDuckLakeTableStats } from "./run/ducklake_table_stats";
export { MaterializationService } from "./run/materialization_service";
// A sync's schema is made in the catalog its destination writes.
export { createStorageSchemas } from "./run/storage_admin";
export { keptTablesResolverFor, Reclaimer } from "./run/reclaimer";
export { runStoreBindingResolverFor } from "./run/run_history";
// The extract binding confirms a generation's snapshot as its build does.
export { snapshotsChangingTables } from "./run/extract_catalog";
// The package supplies the describe a staged extract build reads.
export type { OriginDescribe } from "./host";
export {
   fetchManifestEntries,
   isUsableTableName,
   LocationNotAFileError,
   LocationTooLargeError,
   readLocationBounded,
   readManifestBytes,
} from "./run/manifest_loader";
export type { FetchedManifest, ManifestPreread } from "./domain/types";
// The admin API answers a table's mark, and refuses a write into a table a build marked as its own.
export {
   parseOwnedTableComment,
   startsAsOwnedTableMark,
} from "./run/table_mark_sql";
export { MaterializationScheduler } from "./run/materialization_scheduler";
export { CronEvaluator } from "./run/cron_evaluator";
// The live-source index window rule, read by the index refresh.
export { resolveIndexFreshness } from "./plan/freshness_checks";
// The statements the raw-SQL route tries, in order (Postgres needs row_to_json).
export {
   driverStatements,
   field as resultField,
   wrappedRows,
} from "./run/warehouse_sql";
export { fromSubselect } from "./subselect";
// A DuckLake table's column types, for the admin loads and a DuckDB describe.
export {
   ducklakeColumnType,
   ducklakeColumnValue,
   selectAsStored,
} from "./ducklake_column_types";
export {
   readUpstreamSchemas,
   type UpstreamReadFailure,
} from "./run/upstream_schema_read";
// The read of a version's inputs asks the catalogs as a load's plan does.
export { readTableColumns } from "./run/database_column_read";
export { readLiveUpstreamTypes } from "./run/live_upstream_types";
export { readTargetContainers } from "./run/target_container_read";
export type * from "./host";
export type { SynthesizedRuntimeFactory } from "./text/generated_files";
export { SimulationCache, simulateBuild } from "./simulated_build";
export { simulationNoteMessage } from "./simulation_facts";
export {
   readColumnCollations,
   readTableStats,
   statsCountRows,
   type ColumnCollations,
   type TableStats,
} from "./run/table_metadata_read";
// An extract's describe (`service/extracts/`): the dry run and its canary,
// and Malloy's Postgres SQL without its JSON wrapper.
export { catalogIO } from "./serve/collation/catalog_io";
export {
   canaryPassed,
   DRY_RUN_CANARY_SQL,
   dryRunResult,
} from "./serve/collation/bigquery";
export { unfinalizedPostgresSQL } from "./domain/collation";
export { typeDeclaration } from "./serve/served_copy";
export type { ServedColumn } from "./serve/served_copy";
export { columnsCarried } from "./reads/access_terms";
