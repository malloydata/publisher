// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import path from "path";
import {
   inputCheckModeSetting,
   strictPublishDefault,
} from "../service/inputs/binding_check";
import { configuredBearerTokens, metricsOpen } from "../listener_auth";
import { reportAppOrigin } from "../mcp/tools/report_app_tools";
import {
   BYPASS_AUTHORIZE_HEADER,
   readBypassAuthorize,
} from "../routes/authorize_bypass_header";
import {
   assertDuckDBResourceConfig,
   getDefaultQueryRowLimit,
   getDuckDBBulkDeallocationFlushThreshold,
   getDuckDBDestinationCacheValidation,
   getDuckDBDestinationMemoryLimit,
   getDuckDBDestinationThreads,
   getDuckDBMemoryLimit,
   getModelCacheMaxBytes,
   getDuckDBThreads,
   getDuckDBTempDirectory,
   getDuckLakeRowGroupSizeBytes,
   getDuckLakeTargetFileSizeBytes,
   getEmbeddingConfig,
   getExtensionFetchPolicy,
   getInstanceTheme,
   getLlmSettings,
   getMaterializationSchedulerConfig,
   getMaxConcurrentQueries,
   getMaxQueryRows,
   getMaxResponseBytes,
   getMcpCorsOrigins,
   getMemoryGovernorConfig,
   getModelPageMode,
   getSnowflakeApplicationName,
   getPublisherConfig,
   getQueryMetadataMode,
   getQueryTimeoutMs,
   getRetrievalConfig,
   runShutdownWaits,
   getAzureCredentialChainPolicy,
   getS3CredentialChainPolicy,
   getServerApiSettings,
   getUnresolvedPublisherConfigPath,
   getVersionPromotionMode,
   isDuckDBMemoryLimitDisabled,
   isDuckdbSetupSqlAllowed,
   isMcpIncludeHiddenFilesAndSources,
   isRestIncludeHiddenFilesAndSources,
   isPublisherConfigFrozen,
   schemaEmbeddingEnabled,
} from "../config";
import { parseFrameAncestors } from "../routes/frame_ancestors";
import { mcpConfigEnabled } from "../boot/mcp_config";
import {
   getPackageLoadJobsAfterReady,
   getPackageLoadSchemaCacheBytes,
   getPackageLoadWorkerCount,
} from "../service/package/load/package_load_pool";
import {
   getDimensionValueSettings,
   loadedRetrievalConfig,
   setRetrievalConfig,
   type RetrievalLlmConfig,
} from "../settings/retrieval_config";
import { EMBEDDING_BATCH_TIMEOUT_MS } from "../settings/registry/retrieval_defaults";
import { callerHeaderName } from "../service/governance/access_record";
import { catalogAdminConfig } from "../service/admin/catalog_admin";
import { sessionsPerDestination } from "../service/duckdb/destination_sessions";
import { formatReadinessLine } from "../service/server_root/environment_store";
import { allowUnverifiedHostKey } from "../service/connections/proxy";
import { brokerLimitsFromSettings } from "../service/sessions/instance";
import { laneSettingsSQL } from "../service/sessions/postgres_sessions";
import { settings } from "../settings";
import { keyring } from "../storage/secret_cipher";
import type { SettingsContext } from "./settings_env";

/**
 * How the contract table observes each setting: the code that reads it,
 * called the way the server calls it. Where the read is inline in a module
 * that cannot be imported in a test (main_server.ts starts listeners), the
 * probe is the setting itself, which that module reads.
 *
 * The table's rows (contract.spec.ts) say what each case gives. These probes
 * are the only part that follows the code as reads move into the registry.
 */
export const PROBES: Record<string, (context: SettingsContext) => unknown> = {
   frozenConfig: () => isPublisherConfigFrozen(),
   role: () => getServerApiSettings().role,
   adminApiEnabled: () => getServerApiSettings().adminApiEnabled,
   port: () => readiness().port,
   host: () => settings.get("host"),
   rateLimit: () => settings.get("rateLimit"),
   contractLargeColumns: () => settings.get("contractLargeColumns"),
   "inputs.checkIntervalSeconds": () =>
      settings.get("inputs.checkIntervalSeconds"),
   "inputs.policy": () => settings.get("inputs.policy"),
   refuseOnDrift: () => inputCheckModeSetting() === "enforce",
   strictPublish: () => strictPublishDefault(),
   contractLocationRoots: () => settings.get("contractLocationRoots"),
   frameAncestors: () => parseFrameAncestors(settings.get("frameAncestors")),
   callerHeader: () => callerHeaderName(),
   versionPromotion: () => getVersionPromotionMode(),
   modelPage: () => getModelPageMode(),
   theme: ({ serverRoot }) => getInstanceTheme(serverRoot),
   environments: ({ serverRoot }) =>
      getPublisherConfig(serverRoot).environments.map(
         (environment) => environment.name,
      ),

   root: () => settings.get("root"),
   config: ({ serverRoot }) => {
      const unresolved = getUnresolvedPublisherConfigPath(serverRoot);
      return unresolved?.explicit ? unresolved.path : undefined;
   },
   // No config in the root and none named, so the bundled one is used or none.
   useBundledDefault: ({ serverRoot }) =>
      getUnresolvedPublisherConfigPath(serverRoot) === null,
   initializeStorage: () => settings.get("initializeStorage"),
   watchEnvironments: () => settings.get("watchEnvironments"),
   check: () => settings.get("check"),
   checkFailOnWarnings: () => settings.get("checkFailOnWarnings"),

   "logs.enabled": () => settings.get("logs.enabled"),
   "logs.retentionDays": () => settings.get("logs.retentionDays"),
   "logs.package.enabled": () => settings.get("logs.package.enabled"),
   "logs.toolArguments.enabled": () =>
      settings.get("logs.toolArguments.enabled"),

   "mcp.port": () => readiness().mcpPort,
   "mcp.host": () => settings.get("mcp.host"),
   "mcp.corsOrigins": () => getMcpCorsOrigins(),
   "mcp.configFileEnabled": () => mcpConfigEnabled(),
   "mcp.includeHiddenFilesAndSources": () =>
      isMcpIncludeHiddenFilesAndSources(),
   "rest.includeHiddenFilesAndSources": () =>
      isRestIncludeHiddenFilesAndSources(),
   "mcp.trace": () => settings.get("mcp.trace") === "retrieval",
   "mcp.appOrigin": () => reportAppOrigin(),

   "admin.port": () => settings.get("admin.port") ?? null,
   "admin.host": () => settings.get("admin.host"),
   "admin.allowedHosts": () => settings.get("admin.allowedHosts"),
   "admin.requestTimeoutMs": () => settings.get("admin.requestTimeoutMs"),
   "admin.loadSlots": () => catalogAdminConfig()?.loadSlots ?? null,
   "admin.memoryLimit": () => {
      assertDuckDBResourceConfig();
      return settings.get("admin.memoryLimit");
   },
   "admin.maxTempDirectorySize": () => {
      assertDuckDBResourceConfig();
      return settings.get("admin.maxTempDirectorySize");
   },
   "admin.catalogDatabase": () => catalogAdminConfig()?.catalogDatabase ?? null,
   "admin.storage.provider": adminStorage,
   "admin.storage.keyId": adminStorage,
   "admin.storage.secret": adminStorage,
   "admin.storage.region": adminStorage,
   "admin.storage.endpoint": adminStorage,
   "admin.storage.accountName": adminStorage,

   "query.maxRows": () => getMaxQueryRows(),
   "query.maxResponseBytes": () => getMaxResponseBytes(),
   "query.defaultRowLimit": () => getDefaultQueryRowLimit(),
   "query.timeoutMs": () => getQueryTimeoutMs(),
   "query.maxTimeoutMs": () => settings.get("query.maxTimeoutMs"),
   "query.maxConcurrent": () => getMaxConcurrentQueries(),
   "query.metadataEnabled": () => getQueryMetadataMode(),
   "sessions.queryPoolSize": () => brokerLimitsFromSettings().queryPoolSize,
   "sessions.buildPoolSize": () => brokerLimitsFromSettings().buildPoolSize,
   "sessions.total": () => brokerLimitsFromSettings().total,
   "sessions.waitMs": () => brokerLimitsFromSettings().waitMs,
   "sessions.queueMax": () => brokerLimitsFromSettings().queueMax,
   "sessions.idleMs": () => brokerLimitsFromSettings().idleMs,
   "sessions.maxLifetimeMs": () => brokerLimitsFromSettings().maxLifetimeMs,
   "sessions.loginsPerSecond": () => brokerLimitsFromSettings().loginsPerSecond,
   "sessions.loginBurst": () => brokerLimitsFromSettings().loginBurst,
   "sessions.breaker": () => brokerLimitsFromSettings().breaker,
   "sessions.queryStatementTimeoutMs": () =>
      laneSettingsSQL("query", "probe", undefined),
   "sessions.buildStatementTimeoutMs": () =>
      settings.get("sessions.buildStatementTimeoutMs"),
   "sessions.metadataStatementTimeoutMs": () =>
      laneSettingsSQL("metadata", "probe", undefined),
   "snowflake.applicationName": () => getSnowflakeApplicationName(),
   "dlt.command": () => settings.get("dlt.command") ?? null,
   "dlt.stagingMaxBytes": () => settings.get("dlt.stagingMaxBytes"),
   // The default resolves against the process's cwd, so it is shown relative to it.
   "dlt.workDir": () =>
      settings.isSet("dlt.workDir")
         ? settings.get("dlt.workDir")
         : path.relative(path.resolve("."), settings.get("dlt.workDir")),
   "memory.maxBytes": () => getMemoryGovernorConfig()?.maxMemoryBytes ?? null,
   "memory.highWaterFraction": () =>
      getMemoryGovernorConfig()?.highWaterFraction,
   "memory.lowWaterFraction": () => getMemoryGovernorConfig()?.lowWaterFraction,
   "memory.checkIntervalMs": () => getMemoryGovernorConfig()?.checkIntervalMs,
   "memory.backpressureEnabled": () =>
      getMemoryGovernorConfig()?.backpressureEnabled,
   "memory.stuckReadinessAfterMs": () =>
      getMemoryGovernorConfig()?.stuckReadinessAfterMs,
   "memory.stuckExitAfterMs": () => getMemoryGovernorConfig()?.stuckExitAfterMs,
   "packageLoad.workers": () => getPackageLoadWorkerCount(),
   "packageLoad.jobsAfterReady": () => getPackageLoadJobsAfterReady(),
   "packageLoad.jobTimeoutMs": () => settings.get("packageLoad.jobTimeoutMs"),
   "packageLoad.timeoutMs": () => settings.get("packageLoad.timeoutMs"),
   "packageLoad.rebuildCompiledModels": () =>
      settings.get("packageLoad.rebuildCompiledModels"),
   "packageLoad.schemaCacheBytes": () => getPackageLoadSchemaCacheBytes(),
   "packageLoad.modelCacheMaxBytes": () => getModelCacheMaxBytes(),

   "duckdb.extensionFetchPolicy": () => getExtensionFetchPolicy(),
   "duckdb.memoryLimit": () => {
      assertDuckDBResourceConfig();
      return isDuckDBMemoryLimitDisabled() ? "off" : getDuckDBMemoryLimit();
   },
   "duckdb.memoryBudgetInstances": () => getDuckDBMemoryLimit(),
   "duckdb.threads": () => {
      assertDuckDBResourceConfig();
      return getDuckDBThreads();
   },
   "duckdb.sessionsPerDestination": () => sessionsPerDestination(),
   "duckdb.destinationMemoryLimit": () => {
      assertDuckDBResourceConfig();
      return getDuckDBDestinationMemoryLimit();
   },
   "duckdb.destinationThreads": () => getDuckDBDestinationThreads(),
   "duckdb.destinationCacheValidation": () =>
      getDuckDBDestinationCacheValidation(),
   "duckdb.bulkDeallocationFlushThreshold": () => {
      assertDuckDBResourceConfig();
      return getDuckDBBulkDeallocationFlushThreshold();
   },
   "store.onUnusable": () => settings.get("store.onUnusable"),
   // As the store's places read it: blank keeps the store in the server root.
   "store.directory": () => settings.get("store.directory") || undefined,
   "store.backend": () => settings.get("store.backend"),
   // As EnvironmentStore reads it: blank keeps the catalog in publisher.db.
   "store.postgresUrl": () => settings.get("store.postgresUrl") || undefined,
   "store.secretsKey": () => keyring().current?.id,
   "store.secretsKeyPrevious": () => [...keyring().byId.keys()].sort(),
   "duckdb.tempDirectory": () => {
      assertDuckDBResourceConfig();
      return getDuckDBTempDirectory();
   },
   "ducklake.rowGroupSizeBytes": () => {
      assertDuckDBResourceConfig();
      return getDuckLakeRowGroupSizeBytes();
   },
   "ducklake.targetFileSizeBytes": () => {
      assertDuckDBResourceConfig();
      return getDuckLakeTargetFileSizeBytes();
   },
   "ducklake.newCatalogFormat": () => settings.get("ducklake.newCatalogFormat"),
   "duckdb.storageReadStats": () => settings.get("duckdb.storageReadStats"),
   "duckdb.streamStallTimeoutMs": () =>
      settings.get("duckdb.streamStallTimeoutMs"),
   "materialize.simulate": () => settings.get("materialize.simulate"),
   "materialization.schedulerEnabled": () =>
      getMaterializationSchedulerConfig() !== null,
   "materialization.schedulerIntervalMs": () =>
      getMaterializationSchedulerConfig()?.tickIntervalMs,
   "materialization.schedulerMaxRuns": () =>
      getMaterializationSchedulerConfig()?.maxRuns,
   "materialization.runTimeoutSeconds": () =>
      settings.get("materialization.runTimeoutSeconds"),
   "materialization.resumeOnBoot": () =>
      settings.get("materialization.resumeOnBoot"),

   "allow.proxyConnections": () => settings.get("allow.proxyConnections"),
   "allow.duckdbSetupSql": () => isDuckdbSetupSqlAllowed(),
   // Read twice today: leniently where a tunnel connects (proxy.ts), and
   // strictly when a connection's config loads (connection_config.ts:548).
   "allow.unverifiedSshHostKey": () => ({
      atConnect: allowUnverifiedHostKey(),
      atConfigLoad: acceptedOrRefused(() =>
         settings.get("allow.unverifiedSshHostKey"),
      ),
   }),
   "allow.s3CredentialChain": () => getS3CredentialChainPolicy(),
   "allow.azureCredentialChain": () => getAzureCredentialChainPolicy(),
   "auth.bearerTokens": () => configuredBearerTokens(),
   "auth.metricsOpen": () => metricsOpen(),
   "authorize.bypassSecret": () =>
      readBypassAuthorize({
         headers: { [BYPASS_AUTHORIZE_HEADER]: "s3cret" },
      }) === true,
   "authorize.bypassSecretPrevious": () =>
      readBypassAuthorize({
         headers: { [BYPASS_AUTHORIZE_HEADER]: "old" },
      }) === true,
   "logging.level": () => settings.get("logging.level"),
   "logging.responseBodiesEnabled": () =>
      settings.get("logging.responseBodiesEnabled"),
   "tracing.sqlStatementsEnabled": () =>
      settings.get("tracing.sqlStatementsEnabled"),
   "shutdown.drainDurationSeconds": () =>
      settings.get("shutdown.drainDurationSeconds"),
   "shutdown.gracefulCloseTimeoutSeconds": () =>
      settings.get("shutdown.gracefulCloseTimeoutSeconds"),
   "shutdown.runDrainSeconds": () => runShutdownWaits().drainMs,
   "shutdown.runCancelSeconds": () => runShutdownWaits().cancelMs,

   "retrieval.embedding.apiKey": (context) =>
      embedding(context)?.apiKey ?? null,
   "retrieval.embedding.model": (context) => embedding(context)?.model,
   "retrieval.embedding.baseUrl": (context) => embedding(context)?.baseUrl,
   "retrieval.embedding.dimensions": (context) =>
      embedding(context)?.dimensions,
   "retrieval.embedding.minSimilarity": (context) =>
      embedding(context)?.minSimilarity,
   "retrieval.embedding.connectionSchemaIndexingEnabled": () =>
      schemaEmbeddingEnabled(),
   "retrieval.llm.apiKey": () =>
      getLlmSettings({ provider: "openai", model: "gpt" } as RetrievalLlmConfig)
         ?.apiKey ?? null,
   // The block's other leaves, from the block startup assembles and
   // validates. It throws on a block that does not validate, so a row fails.
   "retrieval.llm.provider": (context) => llm(context)?.provider ?? null,
   "retrieval.llm.model": (context) => llm(context)?.model ?? null,
   "retrieval.llm.baseUrl": (context) => llm(context)?.baseUrl ?? null,
   "retrieval.llm.projectId": (context) => llm(context)?.projectId ?? null,
   "retrieval.llm.location": (context) => llm(context)?.location ?? null,
   "retrieval.llm.timeoutMs": (context) => llm(context)?.timeoutMs ?? null,
   "retrieval.llm.concurrency": (context) => llm(context)?.concurrency ?? null,
   "retrieval.llm.maxCallsPerSync": (context) =>
      llm(context)?.maxCallsPerSync ?? null,
   "retrieval.llm.maxCallsPerRequest": (context) =>
      llm(context)?.maxCallsPerRequest ?? null,
   "retrieval.embedding.provider": (context) =>
      getRetrievalConfig(context.serverRoot)?.embedding?.provider ?? null,
   "retrieval.embedding.projectId": (context) =>
      getRetrievalConfig(context.serverRoot)?.embedding?.projectId ?? null,
   "retrieval.embedding.location": (context) =>
      getRetrievalConfig(context.serverRoot)?.embedding?.location ?? null,
   "retrieval.embedding.credentialFile": (context) =>
      getRetrievalConfig(context.serverRoot)?.embedding?.credentialFile ?? null,
   "retrieval.llm.credentialFile": (context) =>
      llm(context)?.credentialFile ?? null,
   "retrieval.embedding.queryPrefix": (context) =>
      getRetrievalConfig(context.serverRoot)?.embedding?.queryPrefix ?? "",
   "retrieval.embedding.documentPrefix": (context) =>
      getRetrievalConfig(context.serverRoot)?.embedding?.documentPrefix ?? "",
   "retrieval.embedding.timeoutMs": (context) =>
      getRetrievalConfig(context.serverRoot)?.embedding?.timeoutMs ??
      EMBEDDING_BATCH_TIMEOUT_MS,
   "retrieval.dimensionValues.enabled": (context) =>
      inForce(context, () => getDimensionValueSettings().enabled),
   "retrieval.dimensionValues.givens": (context) =>
      inForce(context, () => getDimensionValueSettings().givens),
};

/** The `retrieval.llm` block startup assembles and validates. */
function llm({ serverRoot }: SettingsContext) {
   return getRetrievalConfig(serverRoot)?.llm;
}

/** `read`, with the `retrieval` block startup assembles installed, as main_server.ts installs it. */
function inForce<T>({ serverRoot }: SettingsContext, read: () => T): T {
   const saved = loadedRetrievalConfig();
   setRetrievalConfig(getRetrievalConfig(serverRoot));
   try {
      return read();
   } finally {
      setRetrievalConfig(saved);
   }
}

/** The ports the readiness line reports, which repeat main_server.ts's reads. */
function readiness(): { port: number; mcpPort: number } {
   const line = formatReadinessLine({
      environments: 0,
      packages: 0,
      loadErrors: 0,
   });
   const port = /url=http:\/\/\S*:([^:\s]*) /.exec(line)?.[1];
   const mcpPort = /mcp=http:\/\/\S*:([^:\s]*) /.exec(line)?.[1];
   return { port: Number(port), mcpPort: Number(mcpPort) };
}

function adminStorage(): unknown {
   return catalogAdminConfig()?.storage;
}

/**
 * The embedding settings as main_server.ts resolves them at boot, where a
 * rejected `retrieval` block leaves retrieval on its defaults.
 */
function embedding({ serverRoot }: SettingsContext) {
   let block: ReturnType<typeof getRetrievalConfig>;
   try {
      block = getRetrievalConfig(serverRoot);
   } catch {
      block = undefined;
   }
   return getEmbeddingConfig(block?.embedding);
}

/** Whether a read that throws on a bad value accepts this one. */
function acceptedOrRefused(read: () => unknown): "accepted" | "refused" {
   try {
      read();
      return "accepted";
   } catch {
      return "refused";
   }
}
