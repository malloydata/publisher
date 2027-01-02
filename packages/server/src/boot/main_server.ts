// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The composition root of the main API and MCP: what `server.ts` starts when
// `role` is not `admin`, after it has checked the Node version, applied the
// command line and checked which APIs the config enables. The admin listener
// starts here too when the config leaves `adminApiEnabled` on and its port is
// set.
//
// Importing this module does nothing. `buildApp(settings)` validates the boot
// settings, builds every service once and the REST, MCP and admin apps over
// them; `listen()` on what it returns binds the ports. `startMainServer` does
// both and installs the SIGTERM handler, which is what server.ts runs.
import { markStarting } from "../starting";
import type express from "express";
import * as fs from "fs";
import * as http from "http";
import * as path from "path";
import { fileURLToPath } from "url";
import { CompileController } from "../controller/compile.controller";
import { ConnectionController } from "../controller/connection.controller";
import { DatabaseController } from "../controller/database.controller";
import { MaterializationController } from "../controller/materialization.controller";
import { ModelController } from "../controller/model.controller";
import { PackageController } from "../controller/package.controller";
import { QueryController } from "../controller/query.controller";
import { ReportController } from "../controller/report.controller";
import { SkillController } from "../controller/skill.controller";
import { ThemeController } from "../controller/theme.controller";
import { VersionController } from "../controller/version.controller";
import { WatchModeController } from "../controller/watch-mode.controller";
import {
   drainAndShutdown,
   exitStuckProcess,
   onShutdownBegin,
   registerSignalHandlers,
   whenListening,
   setCatalogReachableProbe,
   setMemoryStuckProbe,
   setTelemetryShutdown,
   type StoreCloser,
} from "../service/server_root/health";
import { logListening, longTimeouts, querySocketTimeoutMs } from "./listen";
import { configuredBearerTokens, logListenerAuthState } from "../listener_auth";
import { getPrometheusMetricsHandler, shutdownSDK } from "./instrumentation";
import { collectGarbage } from "../heap_used";
import { logger } from "../logger";
import {
   assertDuckDBResourceConfig,
   getDuckDBDestinationCacheValidation,
   getDuckDBDestinationMemoryLimit,
   getDuckDBDestinationThreads,
   getDuckDBMemoryLimit,
   getDuckDBTempDirectory,
   getEmbeddingSettings,
   getExtensionFetchPolicy,
   getLlmSettings,
   getMaterializationSchedulerConfig,
   getMemoryGovernorConfig,
   duckDBMemoryLimitSource,
   memoryCeiling,
   getQueryMetadataMode,
   embeddingStartupNotices,
   getRetrievalConfig,
   runShutdownWaits,
} from "../config";
import { setRetrievalConfig } from "../settings/retrieval_config";
import { checkHeapConfiguration } from "./heap_check";
import {
   meterQuerySlots,
   QuerySlots,
} from "../service/query/query_concurrency";
import { RetrievalRegistry } from "../retrieval/registry";
import { nativePoolSize } from "../service/duckdb/statement_timing";
import { RetrievalService } from "../retrieval/service";
import { QueryUseCase } from "../usecases/query";
import { QUERY_SETUP_WORDING } from "../mcp/handler_utils";
import {
   addCommand,
   addCommandWithToken,
   ensureMcpConfig,
   logMcpConfigOutcome,
   MCP_CONFIG_FILENAME,
   TOKEN_VARIABLE,
   mcpConfigEnabled,
   mcpEndpoint,
   resolveClientHost,
} from "./mcp_config";
import { observePackageStates } from "../service/server_root/package_state_metrics";
import {
   observeDuckDBAbandonedInstances,
   observeDuckDBInstances,
   observeDuckDBMemory,
} from "../duckdb_instance_metrics";
import { readDuckDBMemory } from "../service/duckdb/duckdb_instance_memory";
import {
   dbDuckDBInternalsMatch,
   openDuckDBInstancesByOwner,
} from "../service/duckdb/duckdb_instance_sharing";
import { abandonedDuckDBInstanceCount } from "../service/duckdb/duckdb_hard_close";
import {
   removeAbandonedInstanceDirectories,
   removeRetiredSharedSecretDirectory,
} from "../service/duckdb/duckdb_lockdown";
import { EnvironmentStore } from "../service/server_root/environment_store";
import { removeStaleBuildDirs } from "../service/materialization";
import { MaterializationScheduler } from "../service/materialization/run/materialization_scheduler";
import {
   simulationActive,
   simulationWatchFailure,
   simulationWatchRefusal,
} from "../service/core/simulation";
import type { Environment } from "../service/environment/environment";
import {
   environmentKeyOf,
   type EnvironmentKey,
} from "../service/core/registry_keys";
import { MaterializationService } from "../service/materialization/run/materialization_service";
import {
   flushDuckDBAllocator,
   openSqueezeTargets,
   releaseDuckDBMemory,
   startPeriodicDuckDBFlush,
} from "../service/duckdb/duckdb_memory_release";
import {
   backgroundWorkInFlight,
   trackBackgroundWork,
   trackBackgroundWorkAfter,
} from "../service/core/background_work";
import { locks } from "../service/locks";
import {
   currentPackageLoadPool,
   getPackageLoadPool,
   getPackageLoadWorkerCount,
} from "../service/package/load/package_load_pool";
import {
   inFlightProbe,
   PackageMemoryGovernor,
} from "../service/package/package_memory_governor";
import { ResourceSampler } from "../service/server_root/resource_sampler";
import { RootDiskSampler } from "../storage/root_disk_metrics";
import { configuredStorePlaces } from "../storage/store_directory";
import { ThemeStore } from "../service/server_root/theme_store";
import { holdVersions } from "../service/start/server_versions";
import { createAdminApp, resolveAdminAllowedHosts } from "../routes/admin";
import {
   CatalogAdmin,
   catalogAdminConfig,
} from "../service/admin/catalog_admin";
import { createMainApp } from "../routes/main_app";
import { createMcpApp } from "../routes/mcp";
import type { AppServices } from "../routes/app_services";
import { externalEnv, type Settings } from "../settings";
import { initFailedLine } from "../redaction";
import { acceptBundledExperimentalDialects } from "../service/model/experimental_dialects";
import { countModelCompiles, exportCompileCounts } from "../model_compiles";

/** How often the search indexes are looked at for a build that is due. */
const INDEX_CHECK_INTERVAL_MS = 60_000;

/** What each `role` runs, in the words the startup log uses. */
const PROCESS_ROLE_SUMMARY: Record<"serve" | "build" | "admin", string> = {
   serve: "serve (the main API, MCP and the Console; the admin API too, on its own port, once PUBLISHER_ADMIN_PORT is set)",
   build: "build (only the routes a build host drives; no MCP or Console)",
   admin: "admin (only the admin API: catalogs, tables, loads; no serving, MCP or Console, and it grants nothing over serve)",
};

/** The settings the root reads directly; the config getters it calls read the installed ones. */
export type AppSettings = Pick<Settings, "get">;

/** The main server, built and not yet listening. */
export interface BuiltApp {
   /** The one instance of each service, shared by the REST and MCP adapters. */
   services: AppServices;
   environmentStore: EnvironmentStore;
   /** The main API (REST, the Console, data apps). */
   rest: express.Express;
   /** Null for a `build` process, which serves no MCP. */
   mcp: express.Express | null;
   /** The admin API, or null when no admin port is configured. */
   admin: express.Express | null;
   /**
    * Bind the REST, MCP and (when configured) admin listeners. A port that
    * fails to bind logs one line, closes the sibling and exits the process.
    */
   listen(): RunningServers;
}

/** The listeners `listen()` bound, and the shutdown SIGTERM runs. */
export interface RunningServers {
   rest: http.Server;
   mcp: http.Server | null;
   admin: http.Server | null;
   /** Drain, close every listener, the OTel SDK and the worker pool, then exit, as on SIGTERM. */
   shutdown(): Promise<void>;
}

/**
 * The ready gate a simulating server boots behind: every watched environment
 * loaded, and watch mode running for the first. A failure prints
 * PUBLISHER_INIT_FAILED, never PUBLISHER_READY, and exits 1.
 */
async function startSimulationWatch(
   watched: readonly string[],
   environments: ReadonlyMap<EnvironmentKey, Environment>,
   watchModeController: WatchModeController,
): Promise<void> {
   let failure = simulationWatchRefusal(watched, [...environments.keys()]);
   if (failure === undefined) {
      const first = watched[0];
      try {
         await watchModeController.ensureWatching(
            first,
            environments.get(environmentKeyOf(first)),
         );
      } catch (error) {
         failure = simulationWatchFailure(first, error);
      }
   }
   if (failure === undefined) return;
   logger.error(failure);
   process.stderr.write(initFailedLine(failure));
   process.exit(1);
}

/**
 * Start the standalone materialization scheduler, or return null when
 * `PUBLISHER_MATERIALIZATION_SCHEDULER_ENABLED` is off (the default, so an
 * orchestrated deployment never runs it), or when simulated materialization
 * is on, which makes no materialization write. A function so tests can drive
 * the real env-var path; buildApp calls it once.
 */
export function startMaterializationSchedulerFromEnv(
   store: EnvironmentStore,
   service: MaterializationService,
   /** Where the scheduler's stop is registered; health.ts's, but for a spec. */
   whenShutdownBegins: (hook: () => void) => void = onShutdownBegin,
): MaterializationScheduler | null {
   const config = getMaterializationSchedulerConfig();
   if (!config) return null;
   if (simulationActive()) {
      logger.warn(
         "The materialization scheduler is enabled but does not start: simulated materialization is on (PUBLISHER_MATERIALIZE_SIMULATE), and it makes no materialization write.",
      );
      return null;
   }
   const scheduler = new MaterializationScheduler(store, service, config);
   // A move of a package's `latest` re-arms its package-scoped schedule.
   // Listeners run under the move's lock, so this one only marks the
   // scheduler's in-memory state and returns (fire-and-forget).
   store.addLatestMovedListener((environmentName, packageName) => {
      scheduler.latestMoved(environmentName, packageName);
   });
   scheduler.start();
   store.attachMaterializationScheduler(scheduler);
   // No scheduled fire may start a build a shutdown would cut, whatever began
   // the shutdown: SIGTERM, shutdown(), or a stuck memory governor's exit.
   whenShutdownBegins(() => scheduler.stop());
   // Nor may one once another process holds the store: each would be refused.
   store.storageManager.onStoreTakenOver(() => scheduler.stop());
   return scheduler;
}

function prometheusMetricsHandler() {
   try {
      const handler = getPrometheusMetricsHandler();
      logger.info("Prometheus metrics endpoint registered at /metrics");
      return handler;
   } catch (error) {
      logger.warn("Failed to register Prometheus metrics endpoint", { error });
      return undefined;
   }
}

/**
 * The data-app runtime served at /sdk/publisher.js: beside the bundle in
 * dist/, and in src/runtime/ for a run from source, where this module is in
 * src/boot/.
 */
function dataAppRuntimePath(here: string): string {
   const candidates = [
      path.join(here, "runtime", "publisher.js"),
      path.join(here, "..", "runtime", "publisher.js"),
   ];
   return candidates.find((p) => fs.existsSync(p)) ?? candidates[0];
}

/**
 * What every boot that loads packages does first, the server's and check
 * mode's alike: read the settings whose getters throw on an invalid value, so
 * a typo fails startup instead of later requests (package metadata,
 * publishes, and for the query-metadata mode every query and build); and,
 * before any compile on this thread, accept the bundled experimental
 * dialects, without which a package load on the main thread would refuse a
 * SQL Server model, and start counting model compiles.
 */
export function prepareBoot(): void {
   getQueryMetadataMode();
   acceptBundledExperimentalDialects();
   countModelCompiles();
   exportCompileCounts();
}

/**
 * Build the main server from `settings`: validate the boot settings (a bad
 * value throws here, before anything binds), log the posture it boots with,
 * build the environment store and every service once, wire the store's hooks,
 * and build the REST, MCP and admin apps over those instances. Binds nothing.
 */
export async function buildApp(settings: AppSettings): Promise<BuiltApp> {
   prepareBoot();
   // Every shutdown path below stops the SDK last (health.ts).
   setTelemetryShutdown(shutdownSDK);
   const buildHost = settings.get("role") === "build";

   const PUBLISHER_PORT = settings.get("port");
   const PUBLISHER_HOST = settings.get("host");
   const MCP_PORT = settings.get("mcp.port");
   // The MCP endpoint is unauthenticated and exposes every tool, so it binds
   // loopback by default; `mcp.host`'s default follows an explicit `host` (so
   // `--host` moves both listeners).
   const MCP_HOST = settings.get("mcp.host");
   // The admin listener (routes/admin.ts) is off unless a port is given. Read
   // here so a malformed port fails startup before anything binds.
   const ADMIN_PORT = settings.get("admin.port") ?? null;
   const ADMIN_HOST = settings.get("admin.host");
   // Resolved here so a bad entry fails startup before storage opens.
   const ADMIN_ALLOWED_HOSTS =
      ADMIN_PORT === null
         ? []
         : resolveAdminAllowedHosts(
              ADMIN_HOST,
              settings.get("admin.allowedHosts"),
           );
   // The catalog database the admin API finds catalogs in, read here so a malformed
   // storage setting fails startup. Null leaves the catalog routes answering 503.
   const ADMIN_CATALOG_CONFIG =
      ADMIN_PORT === null ? null : catalogAdminConfig();
   // Resolved here, not in the listen callback: it throws on a typo,
   // and a throw there would be an uncaughtException after both ports are bound.
   const MCP_CONFIG_ENABLED = mcpConfigEnabled();
   const SHUTDOWN_DRAIN_DURATION_SECONDS = settings.get(
      "shutdown.drainDurationSeconds",
   );
   const SHUTDOWN_GRACEFUL_CLOSE_TIMEOUT_SECONDS = settings.get(
      "shutdown.gracefulCloseTimeoutSeconds",
   );
   const RUN_SHUTDOWN_WAITS = runShutdownWaits();
   // The app directory sits next to this bundled file, under ESM and under npx.
   const __filename_esm = fileURLToPath(import.meta.url);
   const ROOT = path.join(path.dirname(__filename_esm), "app");
   const SERVER_ROOT = path.resolve(process.cwd(), settings.get("root"));
   const isDevelopment = externalEnv("NODE_ENV") === "development";

   // Advisory only: warns when --max-old-space-size looks low for the default
   // row/byte caps, so operators check that before chasing OOMKills.
   checkHeapConfiguration({
      loadWorkerHeapUsedBytes: () => getPackageLoadPool().workerHeapUsedBytes(),
   });
   const environmentStore = new EnvironmentStore(SERVER_ROOT);
   const versions = holdVersions(environmentStore, {
      // Asked for at each call: a server that stops ends its pool.
      pool: {
         makeSaves: (request) => getPackageLoadPool().makeSaves(request),
         jobsAfterReady: () => getPackageLoadPool().jobsAfterReady(),
      },
      workers: getPackageLoadWorkerCount(),
      timeoutMs: settings.get("packageLoad.timeoutMs"),
   });
   onShutdownBegin(() => versions.stop());
   const ADMIN_CATALOGS = ADMIN_CATALOG_CONFIG
      ? new CatalogAdmin(ADMIN_CATALOG_CONFIG, environmentStore)
      : null;
   const watchModeController = new WatchModeController(environmentStore);
   const connectionController = new ConnectionController(environmentStore);
   const modelController = new ModelController(environmentStore);
   // Validated at boot so a typo fails startup rather than the first DuckDB
   // query, which matters most to an operator relying on `local-only` for a
   // no-network guarantee. The log records the posture the server booted with.
   // `admin` reads like a privilege level; the line says it is the admin API alone.
   logger.info(`Process role: ${PROCESS_ROLE_SUMMARY[settings.get("role")]}`);
   logger.info(`DuckDB extension-fetch policy: ${getExtensionFetchPolicy()}`);
   // Validated (and the spill directory created) at boot: the health probes never
   // touch DuckDB, so a bad limit or directory would otherwise leave a pod
   // reporting ready while every query failed. `SET temp_directory` accepts a
   // missing directory and fails only at the first spill.
   assertDuckDBResourceConfig();
   removeRetiredSharedSecretDirectory();
   removeAbandonedInstanceDirectories();
   const duckDBMemoryLimit = getDuckDBMemoryLimit();
   if (duckDBMemoryLimitSource() === "derived") {
      // Derived rather than left to DuckDB, which sizes each instance at about
      // 80% of the container on its own, so N instances overcommit N-fold.
      const ceiling = memoryCeiling();
      logger.info(
         `DuckDB session limits: memory_limit=${duckDBMemoryLimit} (derived: half the ` +
            `${Math.round(ceiling.bytes / (1024 * 1024))} MiB memory ceiling from ${ceiling.source}, ` +
            `split across duckdb.memoryBudgetInstances=${settings.get("duckdb.memoryBudgetInstances")}; ` +
            `set PUBLISHER_DUCKDB_MEMORY_LIMIT to choose it) ` +
            `temp_directory=${getDuckDBTempDirectory() ?? "<duckdb default>"}`,
      );
      if (ceiling.source === "host" && process.platform === "linux") {
         // On Linux a container or a systemd unit normally bounds the process;
         // finding neither, the derived limit assumes the whole host.
         logger.warn(
            "No cgroup memory limit bounds this process and memory.maxBytes is unset: " +
               "the derived DuckDB memory_limit splits the host's whole memory. " +
               "Set PUBLISHER_MEMORY_MAX_BYTES (or PUBLISHER_DUCKDB_MEMORY_LIMIT) " +
               "if the process shares the host.",
            { hostMemoryBytes: ceiling.bytes },
         );
      }
   } else {
      logger.info(
         `DuckDB session limits: memory_limit=${duckDBMemoryLimit ?? "off (explicitly disabled)"} ` +
            `temp_directory=${getDuckDBTempDirectory() ?? "<duckdb default>"}`,
      );
   }
   // A storage destination's instance can be bounded apart from the rest.
   const destinationLimits = [
      settings.get("duckdb.destinationMemoryLimit") !== undefined
         ? `memory_limit=${getDuckDBDestinationMemoryLimit()}`
         : undefined,
      getDuckDBDestinationThreads() !== undefined
         ? `threads=${getDuckDBDestinationThreads()}`
         : undefined,
      getDuckDBDestinationCacheValidation() !== undefined
         ? `validate_external_file_cache=${getDuckDBDestinationCacheValidation()}`
         : undefined,
   ].filter((part) => part !== undefined);
   if (destinationLimits.length > 0) {
      // A destination's instance is told apart by the isolation scope
      // duckdb_instance_sharing.ts records, which it skips when db-duckdb's
      // internals changed shape: destinations then take the general limits.
      if (dbDuckDBInternalsMatch()) {
         logger.info(
            `DuckDB storage destination limits: ${destinationLimits.join(" ")}`,
         );
      } else {
         logger.warn(
            `DuckDB storage destination limits are set but not applied: @malloydata/db-duckdb's internals changed shape, so a storage destination's instance cannot be told apart and takes the general limits (${destinationLimits.join(" ")} ignored)`,
         );
      }
   }
   // Every blocking DuckDB call waits on this one process-wide pool, so it
   // caps how many statements run at once across every instance.
   logger.info(
      `Native worker pool: ${nativePoolSize()} (UV_THREADPOOL_SIZE=${
         externalEnv("UV_THREADPOOL_SIZE") ?? "unset"
      }, GOMAXPROCS=${externalEnv("GOMAXPROCS") ?? "unset"}, ${
         process.versions.bun ? "Bun" : "Node"
      })`,
   );
   // Retrieval and embedding settings are resolved once at boot, so a bad value
   // fails loudly with its fix rather than on the first question. The provider
   // getters read them back from module state. Logs name the host, never the key.
   //
   // A config file that cannot be read or parsed has already failed startup in
   // server.ts. What can still fail here must not kill the process: an unset
   // `${VAR}` in the environments, which the environment store reports as
   // `initError` / PUBLISHER_INIT_FAILED with the server kept up so /status can
   // name it, and a rejected `retrieval` block, which leaves retrieval at its
   // defaults. So this read logs and carries on.
   let retrievalConfig: ReturnType<typeof getRetrievalConfig>;
   try {
      retrievalConfig = getRetrievalConfig(SERVER_ROOT);
   } catch (error) {
      retrievalConfig = undefined;
      logger.error(
         `Could not read the retrieval settings; retrieval runs with its defaults until this is fixed and the server restarted. ${
            error instanceof Error ? error.message : String(error)
         }`,
      );
   }
   setRetrievalConfig(retrievalConfig);
   const embeddingConfig = getEmbeddingSettings(retrievalConfig?.embedding);
   if (embeddingConfig) {
      logger.info(
         `Semantic get_context enabled: ${embeddingConfig.provider} model ${embeddingConfig.model}` +
            (embeddingConfig.baseUrl
               ? ` at ${new URL(embeddingConfig.baseUrl).host}`
               : ""),
      );
   }
   for (const notice of embeddingStartupNotices(retrievalConfig?.embedding)) {
      logger[notice.level](notice.message);
   }
   const llmSettings = getLlmSettings(retrievalConfig?.llm);
   if (llmSettings) {
      logger.info(
         `Retrieval LLM enabled: ${llmSettings.provider} model ${llmSettings.model}`,
      );
   } else if (retrievalConfig?.llm) {
      logger.warn(
         `retrieval.llm names provider "${retrievalConfig.llm.provider}" but PUBLISHER_RETRIEVAL_LLM_API_KEY is not set, so every LLM feature is off. ` +
            `Fix: set PUBLISHER_RETRIEVAL_LLM_API_KEY in the server's environment.`,
      );
   }
   const memoryGovernorConfig = getMemoryGovernorConfig();
   const memoryGovernor = memoryGovernorConfig
      ? new PackageMemoryGovernor(memoryGovernorConfig, undefined, {
           duckdbInstances: openDuckDBInstancesByOwner,
           loadWorkerHeapUsed: () =>
              getPackageLoadPool().lastWorkerHeapUsedBytes,
        })
      : null;
   memoryGovernor?.start();
   environmentStore.setMemoryGovernor(memoryGovernor);
   // `/status` resourceUsage: its own unref'd timer, whether or not the
   // governor runs. The high-water mark is reported only where back-pressure
   // can start: not in the governor's monitoring-only mode.
   const resourceSampler = new ResourceSampler(
      memoryGovernorConfig?.backpressureEnabled
         ? memoryGovernor?.getStatus().highWaterBytes
         : undefined,
   );
   resourceSampler.start();
   onShutdownBegin(() => resourceSampler.stop());
   // Only Linux builds of DuckDB have an allocator to flush.
   if (process.platform === "linux") {
      onShutdownBegin(startPeriodicDuckDBFlush());
   }
   environmentStore.setResourceSampler(resourceSampler);
   // Not stopped when a shutdown begins: scrapes go on through the drain, and
   // its unref'd timer holds no exit.
   new RootDiskSampler(
      SERVER_ROOT,
      {},
      configuredStorePlaces(SERVER_ROOT).directory,
   ).start();
   setMemoryStuckProbe(memoryGovernor ? () => memoryGovernor.isStuck() : null);
   setCatalogReachableProbe(() =>
      environmentStore.storageManager.catalogReachable(),
   );
   observePackageStates(environmentStore);
   observeDuckDBAbandonedInstances(abandonedDuckDBInstanceCount);
   observeDuckDBInstances(openDuckDBInstancesByOwner);
   observeDuckDBMemory(readDuckDBMemory);
   // The one query-slot pool: every gated REST route, the MCP tools that take a
   // slot, the query use case and retrieval's value lookups share it, so the
   // cap bounds the process's aggregate query load.
   const querySlots = new QuerySlots();
   meterQuerySlots(querySlots);
   // Build each package's search index as it loads, not on the first question.
   // This only queues the build. The build runs with or without an embedding
   // provider: without one it still builds the catalog, the keyword index and
   // the value index of #(index) dimensions, and skips only the vectors.
   const retrievalRegistry = new RetrievalRegistry({
      querySlots,
      // A gated value lookup words a refused model the way execute_query does.
      setupWording: QUERY_SETUP_WORDING,
   });
   const retrieval = new RetrievalService(
      environmentStore,
      environmentStore.storageManager,
      retrievalRegistry,
   );
   // A deleted package or environment takes what retrieval derived from it along.
   environmentStore.setPackageDeletedHook((environmentName, packageName, tx) =>
      retrieval.purge(environmentName, packageName, tx),
   );
   environmentStore.setEnvironmentDeletedHook((environmentName, tx) =>
      retrieval.purge(environmentName, undefined, tx),
   );
   const packageController = new PackageController(environmentStore, retrieval);
   const reportController = new ReportController(environmentStore);
   const skillController = new SkillController(environmentStore);
   const databaseController = new DatabaseController(environmentStore);
   // One query use case, shared by the REST route (QueryController) and MCP's
   // execute_query, so the two transports run one sequence.
   const queryUseCase = new QueryUseCase(environmentStore, querySlots);
   const queryController = new QueryController(queryUseCase);
   const compileController = new CompileController(environmentStore);
   const materializationService = new MaterializationService(environmentStore);
   // A standalone run a crash or a shutdown interrupted resumes, once, when
   // its package next loads; simulated materialization makes no run.
   materializationService.configureResume({
      enabled:
         settings.get("materialization.resumeOnBoot") && !simulationActive(),
   });
   // Under pressure the governor gives memory back before its refusals have
   // to hold: drop idle compiled models, collect the garbage, stop idle load workers,
   // flush, squeeze idle DuckDB instances.
   memoryGovernor?.setReleaser(() =>
      releaseDuckDBMemory({
         dropIdleModels: () => versions.dropIdleModels(),
         collectGarbage,
         stopIdleLoadWorkers: async () =>
            (await currentPackageLoadPool()?.stopIdleWorkers()) ?? 0,
         flush: flushDuckDBAllocator,
         squeezeTargets: openSqueezeTargets,
      }),
   );
   // The work the memory governor's stuck rule waits on: while any of it runs,
   // memory may still be in use or about to be freed. A query that begins
   // under back-pressure counts only once it has run a second: admission
   // refuses most of them within milliseconds.
   querySlots.deferRunningWhile(
      () => memoryGovernor?.isBackpressured() ?? false,
   );
   memoryGovernor?.setStartingProbe(() => querySlots.starting);
   memoryGovernor?.setInFlightProbe(
      inFlightProbe({
         queries: () => querySlots.running,
         packageLoads: () => environmentStore.packageLoadsInFlight(),
         adminTableLoads: () => ADMIN_CATALOGS?.slots.active ?? 0,
         materializationRuns: () => materializationService.runsInFlight,
         backgroundWork: backgroundWorkInFlight,
         retrievalJobs: () => retrievalRegistry.embeddingSyncQueue.running,
      }),
   );
   if (!buildHost) {
      retrieval.startBegins();
      onShutdownBegin(() => retrieval.stop());
      environmentStore.setPackageServingHook((environment, pkg) =>
         retrieval.beforePackageServes(environment, pkg),
      );
      const indexCheck = setInterval(
         () => retrieval.checkIndexes(),
         INDEX_CHECK_INTERVAL_MS,
      );
      indexCheck.unref();
      onShutdownBegin(() => clearInterval(indexCheck));
   }
   environmentStore.setPackageLoadedHook((environmentName, pkg) => {
      // A build host serves no query, so nothing would read the index.
      if (!buildHost) retrieval.onPackageLoaded(environmentName, pkg);
      // A load derived the package's build plan: what its swept runs owe
      // goes, once every environment has loaded, so each loaded copy can
      // say which tables it is bound to.
      // Counted for the memory governor until its drops settle.
      trackBackgroundWorkAfter(environmentStore.finishedInitialization, () =>
         materializationService.reclaimSweptRunTables(
            environmentName,
            pkg.getPackageName(),
         ),
      );
   });
   const materializationController = new MaterializationController(
      materializationService,
      environmentStore,
   );
   const versionController = new VersionController(environmentStore);
   // Archiving a version reclaims the tables it alone owns, in the background.
   environmentStore.setVersionArchivedHook(
      (environmentName, packageName, versionId) => {
         // Counted for the memory governor until its drops settle.
         locks.detach(() =>
            trackBackgroundWork(() =>
               materializationService.reclaimer.reclaimVersionTables(
                  environmentName,
                  packageName,
                  versionId,
               ),
            ),
         );
      },
   );
   // Deleting or unloading a package aborts its running builds first.
   environmentStore.setPackageRetiringHook((environmentName, packageName) =>
      materializationService.abortPackageRuns(environmentName, packageName),
   );
   // Deleting a package (or an environment, package by package) drops the
   // tables its auto-runs built before anything of it goes, and fails the
   // delete with the package intact when any is left (SD-N7, SD-A7).
   environmentStore.setPackageReclaimHook((environment, packageName) =>
      materializationService.reclaimer.reclaimDeletingPackage(
         environment,
         packageName,
      ),
   );
   // Moving `latest` stops the builds of the package's shared tables for
   // every other version (SD-F9(ii)).
   environmentStore.addLatestMovedListener(
      (environmentName, packageName, latest) =>
         materializationService.abortNonLatestPackageBuilds(
            environmentName,
            packageName,
            latest,
         ),
   );
   // Deleting a version stops its builds and reclaims those tables, in the
   // background, once its row is gone.
   environmentStore.setVersionDeletedHook(
      (environmentName, packageName, versionId) => {
         locks.detach(() =>
            trackBackgroundWork(() =>
               materializationService.reclaimer.cleanUpDeletedVersion(
                  environmentName,
                  packageName,
                  versionId,
               ),
            ),
         );
      },
   );
   // An unarchive first re-checks the destination tables the version's kept
   // runs name: a host may have dropped one while it was archived.
   environmentStore.setVersionUnarchivedHook(
      (environment, packageName, versionId) =>
         materializationService.reclaimer.recheckUnarchivedVersion(
            environment,
            packageName,
            versionId,
         ),
   );
   // A publish of a version id a delete freed first reclaims what the deleted
   // version still owes, if that delete's cleanup has not run yet.
   environmentStore.setOwedReclaimHook((environment, packageName, versionId) =>
      materializationService.reclaimer.reclaimOwedNow(
         environment,
         packageName,
         versionId,
      ),
   );
   // A reclaim that a crash cut short is finished once the environments have
   // loaded: nothing else would start it again.
   // Counted for the memory governor until its drops settle.
   trackBackgroundWorkAfter(environmentStore.finishedInitialization, () =>
      materializationService.reclaimer.reclaimArchivedVersions(),
   );
   // The search indexes of what the start loaded, once it compiles no more.
   // Under simulation, every watched environment must have loaded and watch
   // mode must be running before the server reads as ready: otherwise it
   // would serve, authoring nothing. A failure exits with
   // PUBLISHER_INIT_FAILED in place of PUBLISHER_READY.
   environmentStore.setReadyGate(async (environments) => {
      await retrieval.indexWhatStarted();
      if (simulationActive()) {
         await startSimulationWatch(
            settings.get("watchEnvironments"),
            environments,
            watchModeController,
         );
      }
   });
   // Every hook is installed: open storage and load the environments.
   markStarting();
   void environmentStore.start();

   // The sweep timer is unref'd, so it never keeps the process alive; the
   // scheduler stops itself as a shutdown begins.
   startMaterializationSchedulerFromEnv(
      environmentStore,
      materializationService,
   );
   const themeStore = new ThemeStore(
      environmentStore.storageManager,
      SERVER_ROOT,
   );
   const themeController = new ThemeController(themeStore);

   // One instance of each service, shared by the REST and MCP adapters.
   const appServices: AppServices = {
      environmentStore,
      themeStore,
      retrieval,
      queryUseCase,
      themeController,
      watchModeController,
      connectionController,
      packageController,
      modelController,
      skillController,
      reportController,
      databaseController,
      queryController,
      compileController,
      materializationController,
      versionController,
      querySlots,
   };

   const bearerTokens = configuredBearerTokens();
   const BEARER_AUTH_ON = bearerTokens.length > 0;
   logListenerAuthState(bearerTokens, "the REST, MCP and admin listeners");
   const mcpApp = buildHost
      ? null
      : createMcpApp(appServices, bearerTokens, MCP_HOST);

   const app = createMainApp({
      controllers: appServices,
      bindHost: PUBLISHER_HOST,
      role: settings.get("role"),
      dataAppRuntimePath: dataAppRuntimePath(path.dirname(__filename_esm)),
      // In development the Console is proxied to the Vite dev server instead;
      // a build process has none.
      consoleRoot: isDevelopment || buildHost ? undefined : ROOT,
      proxyConsoleToDevServer: isDevelopment && !buildHost,
      frameAncestors: settings.get("frameAncestors"),
      // Opt-in (`rateLimit`).
      rateLimitPerMinute: settings.get("rateLimit"),
      metricsHandler: prometheusMetricsHandler(),
      bearerTokens,
   });

   // Constructed eagerly so a misconfigured PACKAGE_LOAD_WORKERS (e.g. 0) fails
   // the boot rather than the first package load, possibly hours later.
   getPackageLoadPool();

   // The admin API (admin-api-doc.yaml): the DuckLake catalogs in the configured
   // catalog database, and controls of this process an operator uses.
   const adminApp =
      ADMIN_PORT === null
         ? null
         : createAdminApp(ADMIN_CATALOGS, watchModeController, {
              loadProblems: () => environmentStore.getLoadProblems(),
              unrecoverable: () => environmentStore.getUnrecoverable(),
              allowedHosts: ADMIN_ALLOWED_HOSTS,
              bearerTokens,
           });
   // Persist builds and storage cleanup open build sessions too, so sweep whether or not the admin listener is on.
   removeStaleBuildDirs();

   function listen(): RunningServers {
      // A query may ask for up to query.maxTimeoutMs: its socket stays open
      // that long, and a margin, past the ten minutes every listener keeps.
      const querySocketMs = querySocketTimeoutMs(
         settings.get("query.maxTimeoutMs"),
      );
      const mainServer = longTimeouts(
         http.createServer({ maxHeaderSize: 262144 }, app),
         undefined,
         { requestTimeoutMs: querySocketMs },
      );

      // The .mcp.json write waits on this, so a process whose REST port fails to
      // bind never leaves a .mcp.json pointing at a server about to exit.
      let resolveRestBound: () => void = () => {};
      const restBound = new Promise<void>((resolve) => {
         resolveRestBound = resolve;
      });

      mainServer.listen(PUBLISHER_PORT, PUBLISHER_HOST, async () => {
         resolveRestBound();
         logListening(
            "Publisher server",
            mainServer,
            PUBLISHER_HOST,
            PUBLISHER_PORT,
         );
         if (isDevelopment) {
            logger.info(
               "Running in development mode - proxying to React dev server at http://localhost:5173",
            );
         }
         // `--watch-env` / PUBLISHER_WATCH: those envs' packages are served
         // from their source directories, so the watcher sees source edits.
         const watchEnvList = settings.get("watchEnvironments");
         if (watchEnvList.length > 0) {
            // WatchModeController holds one watcher, so only the first env
            // auto-reloads; the rest are still served from their sources.
            if (watchEnvList.length > 1) {
               logger.warn(
                  `Multiple watch environments requested (${watchEnvList.join(
                     ", ",
                  )}); watch mode auto-reloads one at a time. Watching "${
                     watchEnvList[0]
                  }". The others are served from their source directories (their source is live) but will not auto-reload. Pass a single --watch-env (or one PUBLISHER_WATCH_ENVIRONMENTS value) to silence this.`,
               );
            }
            const envName = watchEnvList[0];
            try {
               await environmentStore.finishedInitialization;
               await watchModeController.ensureWatching(envName);
               logger.info(
                  `Watch mode active for environment "${envName}" (served from source, source-edit live reload).`,
               );
            } catch (error) {
               // Under simulation the ready gate started it, or exited.
               logger.error(
                  `Failed to start watch mode for environment "${envName}"`,
                  { error },
               );
            }
         }
      });
      const mcpServer = mcpApp?.listen(
         MCP_PORT,
         MCP_HOST,
         function (this: import("net").Server) {
            // The bind address, deliberately not resolveClientHost, and the port
            // read back rather than MCP_PORT: `--mcp-port 0` binds an ephemeral one.
            const boundPort = logListening(
               "MCP server",
               this,
               MCP_HOST,
               MCP_PORT,
            );
            // Checked before process.cwd(), which can throw: someone who turned the
            // feature off should not get a warning about it.
            if (MCP_CONFIG_ENABLED) {
               // Deferred until REST has also bound: the file is never rewritten
               // once created, so one pointing at a process that then died on
               // EADDRINUSE would break the next agent session.
               const boundAddress = this.address();
               void restBound.then(() => {
                  // ensureMcpConfig cannot throw, but its arguments can
                  // (process.cwd() raises ENOENT once the directory is removed), so
                  // they are built inside the try.
                  try {
                     // Not `localhost`: it resolves to both loopback families while
                     // the server binds one, so another process could get the traffic.
                     const endpoint = mcpEndpoint(
                        resolveClientHost(boundAddress, MCP_HOST),
                        boundPort,
                     );
                     if (BEARER_AUTH_ON) {
                        // The file lands beside code that may be committed,
                        // so it could hold no token, and a client it pointed
                        // here with none would only get 401s: none is written.
                        // One already here (from a run without tokens) is
                        // left alone, and named, since it now gets 401s.
                        const existing = fs.existsSync(
                           path.join(process.cwd(), MCP_CONFIG_FILENAME),
                        );
                        logger.info(
                           `Token authentication is on (auth.bearerTokens), so no ${MCP_CONFIG_FILENAME} was written: a file here would have to name the token, or a variable the client expands, and Publisher writes neither.${existing ? ` The ${MCP_CONFIG_FILENAME} already here sends no token unless you added one, so a client it connects is answered 401.` : ""} To connect an agent, set ${TOKEN_VARIABLE} to one of the tokens and run: ${addCommandWithToken(endpoint)}`,
                        );
                        return;
                     }
                     // cwd, not server_root: the file is for whoever opens an agent here.
                     logMcpConfigOutcome(
                        ensureMcpConfig({
                           dir: process.cwd(),
                           endpoint,
                           requestedPort: MCP_PORT,
                           boundPort,
                        }),
                     );
                  } catch (error) {
                     logger.info(
                        `Could not set up ${MCP_CONFIG_FILENAME} (${error instanceof Error ? error.message : String(error)}). To connect an agent, run: ${addCommand(mcpEndpoint(resolveClientHost(boundAddress, MCP_HOST), boundPort))}`,
                     );
                  }
               });
            }
         },
      );

      // Safe to attach now: 'error' is emitted on a later tick, never from listen().
      mainServer.on(
         "error",
         fatalListenError("REST", PUBLISHER_PORT, "--port", mcpServer),
      );
      mcpServer?.on(
         "error",
         fatalListenError("MCP", MCP_PORT, "--mcp-port", mainServer),
      );

      // MCP execute_query takes timeoutMs too.
      if (mcpServer)
         longTimeouts(mcpServer, undefined, {
            requestTimeoutMs: querySocketMs,
         });

      const adminServer =
         adminApp === null || ADMIN_PORT === null
            ? null
            : adminApp.listen(
                 ADMIN_PORT,
                 ADMIN_HOST,
                 function (this: import("net").Server) {
                    logListening("Admin server", this, ADMIN_HOST, ADMIN_PORT);
                 },
              );
      if (adminServer) {
         adminServer.on(
            "error",
            fatalListenError("Admin", ADMIN_PORT!, "--admin-port", mainServer),
         );
         longTimeouts(adminServer, settings.get("admin.requestTimeoutMs"));
      }

      const otherServers = adminServer ? [adminServer] : [];
      // A shutdown interrupts the materialization runs in this process, and
      // waits for them to unwind, before the store closes: whatever began it.
      onShutdownBegin(() =>
         materializationService.stopRunsForShutdown(RUN_SHUTDOWN_WAITS),
      );
      // A stuck memory governor's exit takes the shutdown SIGTERM takes, minus
      // the drain (readiness has been failing for memory.stuckExitAfterMs), so
      // access records and telemetry are flushed and the store is closed.
      // Armed once every listener has bound, so the shutdown closes them all.
      void whenListening([
         mainServer,
         ...(mcpServer ? [mcpServer] : []),
         ...otherServers,
      ]).then(() =>
         memoryGovernor?.setExit((code) =>
            exitStuckProcess(
               code,
               // The runs' waits come before the graceful-close wait.
               SHUTDOWN_GRACEFUL_CLOSE_TIMEOUT_SECONDS +
                  (RUN_SHUTDOWN_WAITS.drainMs + RUN_SHUTDOWN_WAITS.cancelMs) /
                     1000,
               () =>
                  // The scheduler stops as the shutdown begins (onShutdownBegin).
                  drainAndShutdown(
                     mainServer,
                     mcpServer ?? null,
                     0,
                     SHUTDOWN_GRACEFUL_CLOSE_TIMEOUT_SECONDS,
                     otherServers,
                     closableStore(environmentStore),
                     code,
                  ),
            ),
         ),
      );
      // A boot refused because publisher.db lost rows its package folders
      // still name, or because an interrupted write left something it cannot
      // settle safely (#2345), has printed PUBLISHER_INIT_FAILED; it ends the
      // process, non-zero, through the shutdown that closes the store. The
      // close matters: a refused boot that left a log behind would read to
      // the next boot as a crash, whose cleanup may remove a lost package's
      // only folder, instead of being refused again.
      void Promise.all([
         environmentStore.finishedInitialization,
         whenListening([
            mainServer,
            ...(mcpServer ? [mcpServer] : []),
            ...otherServers,
         ]),
      ]).then(() => {
         if (
            !environmentStore.storeRowsMissing &&
            !environmentStore.recoveryUnsettled
         ) {
            return;
         }
         process.exitCode = 1;
         void drainAndShutdown(
            mainServer,
            mcpServer ?? null,
            // Nothing was served, so nothing to drain or wait out.
            0,
            0,
            otherServers,
            closableStore(environmentStore),
            1,
         );
      });
      return {
         rest: mainServer,
         mcp: mcpServer ?? null,
         admin: adminServer,
         shutdown: () =>
            drainAndShutdown(
               mainServer,
               mcpServer ?? null,
               SHUTDOWN_DRAIN_DURATION_SECONDS,
               SHUTDOWN_GRACEFUL_CLOSE_TIMEOUT_SECONDS,
               otherServers,
               closableStore(environmentStore),
            ),
      };
   }

   return {
      services: appServices,
      environmentStore,
      rest: app,
      mcp: mcpApp,
      admin: adminApp,
      listen,
   };
}

// One actionable line and a clean exit instead of an uncaught-'error' crash
// dump. The sibling is closed because the listens race: the other port may
// already be bound, and half a server must not linger.
function fatalListenError(
   label: string,
   requestedPort: number,
   flag: string,
   sibling: http.Server | undefined,
): (error: NodeJS.ErrnoException) => void {
   return (error) => {
      if (error.code === "EADDRINUSE") {
         logger.error(`Port ${requestedPort} in use; pass ${flag} <n>`);
      } else {
         logger.error(
            `${label} listener failed on port ${requestedPort}: ${error.message}`,
         );
      }
      try {
         sibling?.close();
      } catch {
         // Best effort: the process is exiting either way.
      }
      process.exit(1);
   };
}

/**
 * Publisher's own database as shutdown closes it, last: a store that outlives
 * the process (a root on a persistent volume) is then reopened checkpointed
 * instead of replaying a write-ahead log. A store that never opened closes as
 * a no-op.
 */
function closableStore(environmentStore: EnvironmentStore): StoreCloser {
   return { close: () => environmentStore.storageManager.close() };
}

/**
 * What server.ts runs for the main API: build the app, bind its listeners and
 * install the SIGTERM handler that drains and closes them.
 */
export async function startMainServer(
   settings: AppSettings,
): Promise<{ app: BuiltApp; servers: RunningServers }> {
   const app = await buildApp(settings);
   const servers = app.listen();
   registerSignalHandlers(
      servers.rest,
      servers.mcp,
      settings.get("shutdown.drainDurationSeconds"),
      settings.get("shutdown.gracefulCloseTimeoutSeconds"),
      servers.admin ? [servers.admin] : [],
      closableStore(app.environmentStore),
   );
   return { app, servers };
}
