// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { dropProjectsSchema } from "./0001_drop_projects_schema";
import { environmentsPackagesConnections } from "./0002_environments_packages_connections";
import { materializations } from "./0003_materializations";
import { materializationsManifest } from "./0004_materializations_manifest";
import { themes } from "./0005_themes";
import { entityEmbeddings } from "./0006_entity_embeddings";
import { storageDestinations } from "./0007_storage_destinations";
import { incrementalLedger } from "./0008_incremental_ledger";
import { incrementalLedgerByTable } from "./0009_incremental_ledger_by_table";
import { incrementalLedgerByDestination } from "./0010_incremental_ledger_by_destination";
import { entityEmbeddingsFacet } from "./0011_entity_embeddings_facet";
import { keyphrasesAndSummaries } from "./0012_keyphrases_and_summaries";
import { packageVersions } from "./0013_package_versions";
import { retrievalCatalog } from "./0014_retrieval_catalog";
import { workloadLog } from "./0015_workload_log";
import { versionsHostOwned } from "./0016_versions_host_owned";
import { dimensionValueReads } from "./0017_dimension_value_reads";
import { dropWorkloadLog } from "./0018_drop_workload_log";
import { versionsRestoreStatus } from "./0019_versions_restore_status";
import { materializationLeases } from "./0020_materialization_leases";
import { incrementalLedgerMarkRule } from "./0021_incremental_ledger_mark_rule";
import { versionContracts } from "./0022_version_contracts";
import { revisions } from "./0023_revisions";
import { rowsWithoutApiJson } from "./0024_rows_without_api_json";
import { versionLineage } from "./0025_version_lineage";
import { versionSeqUnique } from "./0026_version_seq_unique";
import { runControlColumns } from "./0027_run_control_columns";
import { settingsAndSecrets } from "./0028_settings_and_secrets";
import { versionsOwner } from "./0029_versions_owner";
import { syncs } from "./0030_syncs";
import { versionFiles } from "./0031_version_files";
import { materializationTargets } from "./0032_materialization_targets";
import { emptyRetiredTables } from "./0033_empty_retired_tables";
import { materializationHostFence } from "./0034_materialization_host_fence";
import { emptyRetrievalCopies } from "./0035_empty_retrieval_copies";
import { ownerAndRunColumns } from "./0036_owner_and_run_columns";
import { storedGenerationMarks } from "./0037_stored_generation_marks";
import { packageListColumns } from "./0038_package_list_columns";
import { versionInputChecks } from "./0039_version_input_checks";
import { materializationTargetStartedAt } from "./0040_materialization_target_started_at";
import { bindingsContractsObservations } from "./0041_bindings_contracts_observations";
import { dropRetiredTables } from "./0042_drop_retired_tables";
import { dropRetiredColumns } from "./0043_drop_retired_columns";
import { dropVersionsIndexes } from "./0044_drop_versions_indexes";
import { dropVersionsColumns } from "./0045_drop_versions_columns";
import { refuseBefore0310 } from "./0046_refuse_before_0310";
import { schemaClaims } from "./0047_schema_claims";
import { credentials } from "./0048_credentials";
import { emptySyncs } from "./0049_empty_syncs";
import type { Migration } from "./migration";

/**
 * Every migration this build knows, in id order. A new one is appended here
 * with the next id; one that has shipped in a release is never edited or
 * removed (docs/migrations.md). 0001 to 0019 are the schema's history up to
 * 0.18.10, one migration per change, each idempotent because a store from
 * before the ledger may already hold any prefix of it.
 */
export const MIGRATIONS: readonly Migration[] = [
   dropProjectsSchema,
   environmentsPackagesConnections,
   materializations,
   materializationsManifest,
   themes,
   entityEmbeddings,
   storageDestinations,
   incrementalLedger,
   incrementalLedgerByTable,
   incrementalLedgerByDestination,
   entityEmbeddingsFacet,
   keyphrasesAndSummaries,
   packageVersions,
   retrievalCatalog,
   workloadLog,
   versionsHostOwned,
   dimensionValueReads,
   dropWorkloadLog,
   versionsRestoreStatus,
   materializationLeases,
   incrementalLedgerMarkRule,
   versionContracts,
   revisions,
   rowsWithoutApiJson,
   versionLineage,
   versionSeqUnique,
   runControlColumns,
   settingsAndSecrets,
   versionsOwner,
   syncs,
   versionFiles,
   materializationTargets,
   emptyRetiredTables,
   materializationHostFence,
   emptyRetrievalCopies,
   ownerAndRunColumns,
   storedGenerationMarks,
   packageListColumns,
   versionInputChecks,
   materializationTargetStartedAt,
   bindingsContractsObservations,
   dropRetiredTables,
   dropRetiredColumns,
   dropVersionsIndexes,
   dropVersionsColumns,
   refuseBefore0310,
   schemaClaims,
   credentials,
   emptySyncs,
];
