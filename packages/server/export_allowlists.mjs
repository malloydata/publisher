// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The seed lists export_ratchet.spec.ts holds the server's source to. Each
 * list only shrinks: an entry whose export is gone, or now has the importer it
 * lacked, fails the spec (delete the entry), and so does an export no entry
 * names (fix it: drop the `export`, delete the code, or import it).
 */

/** The patch gate holds storage/migrations/ unchanged in a patch release. */
const MIGRATIONS = "storage/migrations/ changes only in a minor release";

/**
 * "<path under src/>#<name>": why. An export nothing imports, not even a
 * spec. Most are a module's surface its README names; drop the `export`
 * from anything else.
 */
export const UNIMPORTED_EXPORTS = {
   "service/connections/managed_catalog_scope.ts#sqlReferencesInParse":
      "what fills a model file's AuthorSqlFact will read",
   "deprecations/deprecation_notes.ts#deprecationWarning": "unused: delete",
   "retrieval/search/value_match.ts#cosine": "unused: delete",
   "retrieval/shared.ts#round4": "unused: delete",
   "routes/server-old.ts#LegacyControllerSet":
      "legacy /projects routes, kept whole until db-publisher moves",
   "service/address/address_spelling.ts#ADDRESS_SPELLING_VERSION":
      "unused: delete",
   "service/address/annotation_key_classes.ts#AnnotationKeyClass":
      "named in service/address/README.md",
   "service/address/source_column_reads.ts#ReadKind":
      "named in service/address/README.md",
   "service/address/source_column_reads.ts#SourceReadWalker":
      "named in service/address/README.md",
   "service/address/stored_identity.ts#STORED_IDENTITY_VERSION":
      "named in service/address/README.md",
   "service/admin/catalog_admin.ts#Arrival": "the admin split trims it",
   "service/admin/catalog_admin.ts#Catalog": "the admin split trims it",
   "service/admin/catalog_admin.ts#CatalogAdminConfig":
      "the admin split trims it",
   "service/admin/catalog_admin.ts#CatalogSnapshot": "the admin split trims it",
   "service/admin/catalog_admin.ts#CatalogTable": "the admin split trims it",
   "service/admin/catalog_admin.ts#CatalogTableListing":
      "the admin split trims it",
   "service/admin/catalog_admin.ts#CatalogTableSummary":
      "the admin split trims it",
   "service/admin/catalog_admin.ts#CompactionRead": "the admin split trims it",
   "service/admin/catalog_admin.ts#LoadRead": "the admin split trims it",
   "service/admin/catalog_admin.ts#TableLock": "the admin split trims it",
   "service/compile/compile_document.ts#DocumentCell":
      "named in service/compile/README.md",
   "service/compile/compile_document.ts#DocumentGates":
      "named in service/compile/README.md",
   "service/core/annotations/annotation_facts.ts#indexedFieldsOf":
      "named in service/core/annotations/README.md",
   "service/core/annotations/annotation_reader.ts#EXTRACT_KEYS":
      "named in service/core/annotations/README.md",
   "service/core/annotations/annotations.ts#NotePosition":
      "named in service/core/annotations/README.md",
   "service/core/identity.ts#ModelPath": "named in service/core/README.md",
   "service/core/identity.ts#PackageRef": "named in service/core/README.md",
   "service/core/query_text.ts#closesBlock": "unused: delete",
   "service/duckdb/duckdb_instance_memory.ts#DuckDBMemorySnapshot":
      "named in service/duckdb/README.md",
   "service/duckdb/duckdb_memory_budget.ts#DuckDBMemoryCommitment":
      "named in service/duckdb/README.md",
   "service/duckdb/duckdb_memory_budget.ts#DuckDBMemoryOvercommit":
      "named in service/duckdb/README.md",
   "service/duckdb/package_sandbox_use.ts#PackageSandboxOpenTrigger":
      "named in service/duckdb/README.md",
   "service/entities/extract.ts#EntitiesFinding":
      "named in service/entities/README.md",
   "service/entities/extract.ts#resolveModelEntities":
      "named in service/entities/README.md",
   "service/environment/binding/bindable.ts#BindableBinding":
      "named in service/environment/binding/README.md",
   "service/environment/binding/bindable.ts#BindableMaterialization":
      "named in service/environment/binding/README.md",
   "service/environment/binding/bindable.ts#messageOf": "unused: delete",
   "service/environment/binding/binding_coordinator.ts#ApplyOptions":
      "named in service/environment/binding/README.md",
   "service/environment/binding/binding_coordinator.ts#BindSkip":
      "named in service/environment/binding/README.md",
   "service/environment/binding/binding_coordinator.ts#BindingPorts":
      "named in service/environment/binding/README.md",
   "service/environment/binding/binding_coordinator.ts#TierApply":
      "named in service/environment/binding/README.md",
   "service/environment/binding/binding_sources.ts#SourcedEntries":
      "named in docs/design/server-domain.md",
   "service/environment/version_slot.ts#LEGAL_FROM":
      "named in docs/design/server-domain.md",
   "service/environment/version_slot.ts#VersionPhase":
      "named in docs/design/server-domain.md",
   "service/extracts/describe_extract.ts#OriginDescriber":
      "named in service/extracts/README.md",
   "service/governance/classification.ts#Ceiling":
      "named in service/governance/README.md",
   "service/governance/classification.ts#SourceLineage":
      "named in service/governance/README.md",
   "service/governance/query_governor.ts#GovernDecision":
      "named in service/governance/README.md",
   "service/locks/index.ts#LockKind": "named in service/locks/README.md",
   "service/logs/log_store_exporter.ts#MAX_HELD_ROWS":
      "named in service/logs/README.md",
   "service/materialization/domain/binding.ts#HandleEntry":
      "named in service/materialization/domain/README.md",
   "service/materialization/domain/binding.ts#PinnedStore":
      "named in service/materialization/domain/README.md",
   "service/materialization/domain/index_upstreams.ts#INDEX_UPSTREAMS_UNKNOWN":
      "read only as a type (`typeof`)",
   "service/materialization/domain/types.ts#SOURCE_FAILURE_CODES":
      "read only as a type (`typeof`)",
   "service/materialization/domain/vocabulary.ts#RESULT_LEGS":
      "read only as a type (`typeof`)",
   "service/materialization/reads/read_walk.ts#WalkPolicy":
      "named in service/materialization/reads/README.md",
   "service/materialization/run/inline_uniqueness.ts#CollationReader":
      "named in service/materialization/serve/collation/README.md",
   "service/materialization/serve/scope_facts.ts#RecordedScopeFacts":
      "named in service/materialization/serve/README.md",
   "service/model/ir/compiled_model.ts#stageZonedTruncations": "unused: delete",
   "service/model/ir/extract_view_reads.ts#ViewRead":
      "named in service/model/ir/README.md",
   "service/model/ir/source_graph.ts#SourceBaseEdge":
      "named in service/model/ir/README.md",
   "service/package/package_lifecycle.ts#PackagePhase":
      "named in service/package/README.md",
   "service/package_sources/index.ts#GitPackageSource":
      "named in service/package_sources/README.md",
   "service/package_sources/index.ts#isAzureBlobURL":
      "named in service/package_sources/README.md",
   "service/package_sources/index.ts#isGCSURL":
      "named in service/package_sources/README.md",
   "service/package_sources/index.ts#isHttpsArchiveURL":
      "named in service/package_sources/README.md",
   "service/package_sources/index.ts#isS3URL":
      "named in service/package_sources/README.md",
   "service/reports/notebook_lint.ts#NotebookLintFinding":
      "named in service/reports/README.md",
   "service/reports/notebook_lint.ts#REPORT_TEXT_LINT_CODES":
      "named in service/reports/README.md",
   "service/server_root/environment_node.ts#EnvironmentNode":
      "named in docs/design/server-domain.md",
   "service/sessions/broker.ts#PoolClass":
      "named in service/sessions/README.md",
   "service/sessions/broker.ts#Reservation":
      "named in service/sessions/README.md",
   "service/sessions/broker.ts#connectionKey":
      "named in service/sessions/README.md",
   "service/skills/frontmatter.ts#Frontmatter":
      "named in service/skills/README.md",
   "service/versions/version_cache.ts#NotLoadedCause":
      "named in docs/design/server-domain.md",
   "service/versions/version_file_hashes.ts#VersionFileStore": "unused: delete",
   "service/versions/version_owner.ts#OwnerPolicy":
      "named in docs/design/server-domain.md",
   "service/versions/version_service.ts#promoteOnPublish":
      "named in service/versions/README.md",
   "settings/settings.ts#ShadowedValue":
      "the inferred type of settings/index.ts's `settings` names it (TS4023)",
   "storage/duckdb/schema.ts#ConstraintRow": "unused: delete",
   "test_helpers/contract_fixture.ts#describedContract": "unused: delete",
   "test_helpers/contract_fixture.ts#withContracts": "unused: delete",
   "test_helpers/fcj_fixture.ts#FCJ_PEERS_FILES": "unused: delete",
   "test_helpers/host_manifest.ts#withRecordedTypes": "unused: delete",
   "test_helpers/incremental_test_harness.ts#TEST_MODEL_URL": "unused: delete",
   "test_helpers/string_capability.ts#planRefusalsOnceRead": "unused: delete",
   "storage/migrations/file_checksums.ts#ChecksumMerge": MIGRATIONS,
   "storage/migrations/file_checksums.ts#MIGRATION_FILE": MIGRATIONS,
   "storage/migrations/file_checksums.ts#PreviousChecksums": MIGRATIONS,
   "storage/migrations/file_checksums.ts#fileChecksum": MIGRATIONS,
   "storage/migrations/introspect.ts#Queries": MIGRATIONS,
   "storage/migrations/runner.ts#LedgerRow": MIGRATIONS,
   "storage/migrations/runner.ts#MigrateResult": MIGRATIONS,
   "storage/migrations/runner.ts#assertDeclaredShape": MIGRATIONS,
};

const SPEC_ONLY = "imported only by test code, and unused in its own file";
const MODEL_CACHE =
   "the query path over saved models, a later change, imports it";
const SAVES =
   "the code that compiles and saves models, a later change, imports it";
const START =
   "the new start of the server, a later change, calls it before ready";

/**
 * "<path under src/>#<name>": why. An export only test code imports and its
 * own file does not use: production code kept alive by its specs. Move it to
 * test_helpers/, delete it, or name it as a seam (`…ForTests`, guarded by
 * test_seam.ts). materialization/ is held by layer_rules.spec.ts's H4 instead.
 */
export const SPEC_ONLY_EXPORTS = {
   // What asks before a query runs calls it, and comes next.
   "service/inputs/own_files.ts#OwnFiles": SPEC_ONLY,
   "service/inputs/own_files.ts#isFileToCheck": SPEC_ONLY,
   // A model's serving host calls these to ask for a permit, and comes next.
   "service/inputs/permit.ts#askPermit": SPEC_ONLY,
   "service/inputs/query_reads.ts#liveReads": SPEC_ONLY,
   "service/address/connection_identity.ts#connectionIdentity": SPEC_ONLY,
   "service/address/connection_identity.ts#sameDestination": SPEC_ONLY,
   // Added before their first caller, the job that compiles a version (0.31.0, row C4).
   "service/inputs/read_inputs.ts#typesBefore031": SPEC_ONLY,
   "service/inputs/capture_requests.ts#asPublished": SPEC_ONLY,
   "service/inputs/capture_requests.ts#completedFileHash": SPEC_ONLY,
   "service/inputs/capture_requests.ts#REQUESTS_OF_NEW_PUBLISH": SPEC_ONLY,
   "service/compile/saves/version_capture.ts#captureVersion": SPEC_ONLY,
   "service/inputs/capture_tries.ts#CaptureTries": SPEC_ONLY,
   "service/inputs/explanation.ts#callerFinding": SPEC_ONLY,
   "service/inputs/input_state.ts#inputStateOf": SPEC_ONLY,
   "constants.ts#TEMP_DIR_PATH": SPEC_ONLY,
   "deprecations/deprecation_notes.ts#markDeprecated": SPEC_ONLY,
   "deprecations/expiry.ts#dueAt": SPEC_ONLY,
   "deprecations/expiry.ts#entryProblems": SPEC_ONLY,
   "driver_errors.ts#isObjectStoreRefusal": SPEC_ONLY,
   "errors.ts#ERROR_CLASSES_FOR_TESTS": SPEC_ONLY,
   "errors.ts#extractExpired": SPEC_ONLY,
   "materialization_metrics.ts#BIND_OUTCOMES": SPEC_ONLY,
   "materialization_metrics.ts#BIND_SCOPES": SPEC_ONLY,
   "materialization_metrics.ts#TABLE_READ_OUTCOMES": SPEC_ONLY,
   "mcp/handler_utils.ts#BACK_PRESSURE_SUGGESTIONS": SPEC_ONLY,
   "redaction.ts#REDACTION_PASSES_FOR_TESTS": SPEC_ONLY,
   "retrieval/index/source_summaries.ts#countSummarizableSources": SPEC_ONLY,
   "retrieval/index/source_summaries.ts#sourceSummaryInputsDigest": SPEC_ONLY,
   "retrieval/llm/embedding_provider.ts#EmbeddingProvider": SPEC_ONLY,
   "retrieval/llm/embedding_provider.ts#EmbeddingRequestError": SPEC_ONLY,
   "retrieval/llm/embedding_provider.ts#EmbeddingRetryPolicy": SPEC_ONLY,
   "retrieval/llm/embedding_provider.ts#MAX_EMBED_BATCH_SIZE": SPEC_ONLY,
   "retrieval/llm/embedding_provider.ts#MAX_EMBED_INPUT_CHARS": SPEC_ONLY,
   "retrieval/llm/embedding_provider.ts#withEmbeddingRetry": SPEC_ONLY,
   "retrieval/model/package_entities.ts#MALLOY_RESERVED_WORDS": SPEC_ONLY,
   "retrieval/model/package_entities.ts#docText": SPEC_ONLY,
   "retrieval/search/value_match.ts#filterStem": SPEC_ONLY,
   "retrieval/service.ts#NO_CATALOG": SPEC_ONLY,
   "routes/authorize_bypass_header.ts#BYPASS_AUTHORIZE_PREVIOUS_SECRET_ENV":
      SPEC_ONLY,
   "routes/authorize_bypass_header.ts#BYPASS_AUTHORIZE_SECRET_ENV": SPEC_ONLY,
   "routes/frame_ancestors.ts#FRAME_ANCESTORS_ENV": SPEC_ONLY,
   "service/address/annotation_key_classes.ts#MATERIALIZE_CONTENT_KEYS":
      SPEC_ONLY,
   "service/address/annotation_key_classes.ts#MATERIALIZE_KEY_CLASSES":
      SPEC_ONLY,
   "service/address/annotation_key_classes.ts#PERSIST_KEY_CLASSES": SPEC_ONLY,
   "service/address/annotation_key_classes.ts#ROLLUP_KEY_CLASSES": SPEC_ONLY,
   "service/compile/saves/kept_versions.ts#makeKeptVersions": START,
   "service/compile/saves/models_in_memory.ts#ModelsInMemory": MODEL_CACHE,
   "service/compile/saves/version_file.ts#emptySavesIfAsked": SAVES,
   "service/compile/saves/version_record.ts#VersionRecord": MODEL_CACHE,
   "service/connections/connection_public_view.ts#PUBLIC_FIELDS_BY_INLINE_PATH":
      SPEC_ONLY,
   "service/connections/connection_public_view.ts#PUBLIC_FIELDS_BY_SCHEMA":
      SPEC_ONLY,
   "service/connections/connection_type.ts#recordConnectionsAsForConformanceHarness":
      SPEC_ONLY,
   "service/connections/same_catalog_tables.ts#sameCatalogTablesReadable":
      SPEC_ONLY,
   "service/connections/types/ducklake_version.ts#isCatalogFormatSupportedByEngine":
      SPEC_ONLY,
   "service/core/annotations/annotation_placement.ts#deprecatedRouteCodes":
      SPEC_ONLY,
   "service/core/annotations/annotation_placement.ts#invalidCodes": SPEC_ONLY,
   "service/core/annotations/annotation_placement.ts#ownedTagCodes": SPEC_ONLY,
   "service/core/bounded_sql.ts#boundedRows": SPEC_ONLY,
   "service/core/lexer_corpus.ts#LEXER_CORPUS": SPEC_ONLY,
   "service/duckdb/duckdb_hard_close.ts#hardCloseOutcome": SPEC_ONLY,
   "service/duckdb/duckdb_hard_close.ts#pendingDuckDBReleases": SPEC_ONLY,
   "service/duckdb/duckdb_memory_release.ts#squeezeNativeInstance": SPEC_ONLY,
   "service/duckdb/duckdb_spill.ts#markDuckDBSpillRefusal": SPEC_ONLY,
   "service/entities/field_helpers.ts#FileURLReader": SPEC_ONLY,
   "service/governance/authorize.ts#malformedAuthorizeAttemptPattern":
      SPEC_ONLY,
   "service/governance/filter_binding_guard.ts#INHERITED_FILTER_REASONS":
      SPEC_ONLY,
   "service/governance/filter_binding_guard.ts#ownCompileProofCount": SPEC_ONLY,
   "service/governance/gate_dimension.ts#containsNegatedMembership": SPEC_ONLY,
   "service/governance/given_type.ts#givenTypeIsList": SPEC_ONLY,
   "service/inputs/refusal.ts#BindingReason": SPEC_ONLY,
   "service/locks/index.ts#checkLockOrder": SPEC_ONLY,
   "service/locks/index.ts#heldLocks": SPEC_ONLY,
   "service/model/model_cache.ts#serverModelCache": MODEL_CACHE,
   "service/model/probe_compiler.ts#currentTimeCalls": SPEC_ONLY,
   "service/model/translator_warm_up.ts#warmUpTranslator": START,
   "service/package/classification_report.ts#classificationFindingsBySource":
      SPEC_ONLY,
   "service/package/model.ts#BigqueryConnection": SPEC_ONLY,
   "service/package/model.ts#PackageModelPolicy": SPEC_ONLY,
   "service/package/model.ts#PostgresConnection": SPEC_ONLY,
   "service/package/model.ts#SnowflakeConnection": SPEC_ONLY,
   "service/package/model.ts#TrinoConnection": SPEC_ONLY,
   "service/package/stored_address_port.ts#configuredStoredIdentity": SPEC_ONLY,
   "service/package_sources/index.ts#CloneProgressReporter": SPEC_ONLY,
   "service/package_sources/index.ts#GIT_CLONE_OPTIONS": SPEC_ONLY,
   "service/package_sources/index.ts#cloneProgressLabel": SPEC_ONLY,
   "service/package_sources/index.ts#stripGitProgressNoise": SPEC_ONLY,
   "service/package_sources/index.ts#unzipEnvironment": SPEC_ONLY,
   "service/query/live_float4.ts#float4AsLiveExact": SPEC_ONLY,
   "service/reports/notebook.ts#artifactNoteOfText": SPEC_ONLY,
   "service/sessions/postgres_sessions.ts#postgresGroupKeyCount": SPEC_ONLY,
   "service/sessions/sqlserver_sessions.ts#sqlserverGroupKeyCount": SPEC_ONLY,
   "service/skills/package_skills.ts#SkillFileRead": SPEC_ONLY,
   "service/versions/package_content_hash.ts#hashPackageTree": SPEC_ONLY,
   "settings/index.ts#derivedEnvName": SPEC_ONLY,
   "settings/index.ts#derivedFlagName": SPEC_ONLY,
   "settings/settings.ts#flagsTakingAValue": SPEC_ONLY,
   "storage/DatabaseInterface.ts#ManifestEntry": SPEC_ONLY,
   "storage/duckdb/schema.ts#ColumnShape": SPEC_ONLY,
   "storage/duckdb/schema.ts#constrainedColumnsOf": SPEC_ONLY,
   "storage/duckdb/schema.ts#createCatalogTables": SPEC_ONLY,
   "storage/duckdb/schema.ts#createSourceSummariesTable": SPEC_ONLY,
   "storage/duckdb/schema.ts#planColumnReconcile": SPEC_ONLY,
   "utils.ts#compiledImports": SPEC_ONLY,
   "utils.ts#packageTextReader": SPEC_ONLY,
};
