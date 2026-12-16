// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { observeRefusedHandles } from "./inputs/inputs_metrics";
import type { VersionContractStore } from "../storage/DatabaseInterface";
import {
   enterLoadPhase,
   packageLoadSignal,
   throwIfLoadAborted,
} from "./package_load_deadline";
import { codesOfLines, joinLoadMessages } from "./annotation_reader";
import { initFailedLine, redactLocation, redactSecrets } from "../redaction";
import { localPackageFingerprint } from "./configured_publish_retry";
import { Mutex } from "async-mutex";
import crypto from "crypto";
import * as fs from "fs";
import * as path from "path";
import { components } from "../api";
import {
   getProcessedPublisherConfig,
   getPublisherConfigDir,
   getModelPageMode,
   isRestIncludeHiddenFilesAndSources,
   getUnresolvedPublisherConfigPath,
   getVersionPromotionMode,
   isMcpIncludeHiddenFilesAndSources,
   isPublisherConfigFrozen,
   ProcessedEnvironment,
   ProcessedPublisherConfig,
} from "../config";
import { settings } from "../settings";
import {
   API_PREFIX,
   PUBLISHER_CONFIG_NAME,
   PUBLISHER_DATA_DIR,
} from "../constants";
import {
   BadRequestError,
   ConnectionSaveError,
   EnvironmentNotFoundError,
   FrozenConfigError,
   messageWithFilesystemCause,
   PackageArchiveInvalidError,
   PackageFetchFailedError,
   PackageNotFoundError,
   PackageVersionError,
   PayloadTooLargeError,
   PublisherConfigError,
   withFilesystemPath,
   PackageLoadTimeoutError,
} from "../errors";
import { getOperationalState, markNotReady, markReady } from "../health";
import { errorCodeOf } from "../error_code";
import { formatDuration, logger } from "../logger";
import { lazyCounter } from "../telemetry";
import {
   assertBodyNamesPath,
   assertNoCaseVariantEnvironment,
   assertSafePackageName,
   safeJoinUnderRoot,
} from "../path_safety";
import {
   type ConnectionRecord,
   type EnvironmentRecord as DbEnvironment,
   type ResourceRepository,
} from "../storage/DatabaseInterface";
import {
   isRemoteCatalogFailure,
   StorageConfig,
   StorageManager,
} from "../storage/StorageManager";
import {
   countRecreation,
   hasInterruptedSetAside,
   RECREATABLE,
   recordRecreateRefused,
   recordRecreation,
   recoverInterruptedSetAside,
   setAsideRefusalCode,
   SetAsideJournalError,
   setAsideStore,
   storeIdentity,
   StoreUnusableError,
   unusableStoreReason,
   unusableStoreRemedy,
} from "../storage/unusable_store";
import type { TransactionQueries } from "../storage/duckdb/DuckDBConnection";
import {
   storageDestinationRoot,
   validateConnectionSqlFields,
   validateReservedAttachNames,
} from "./connection_config";
import {
   type HeldDownConnection,
   heldDownConnections,
} from "./duckdb_instance_sharing";
import { deleteUnconfiguredRetrievalRows } from "../storage/duckdb/schema";
import { extractErrorDataFromError, validateAzureUrl } from "./db_utils";
import { isTransientDatabaseError } from "../transient_database_errors";
import { errMessage } from "../utils";
import {
   Environment,
   STAGING_DIR_NAME,
   type PackageListingOptions,
} from "./environment";
import {
   builtinDirectoryOwner,
   builtinNameTakenWarning,
   isBuiltinEnvironment,
   LOGS_ENVIRONMENT,
   noLogsStore,
   refuseBuiltinEnvironment,
   releaseBuiltinDirectory,
   setUpLogsEnvironment,
   takesBuiltinName,
} from "./logs/builtin_environment";
import { formatPublishRejections } from "./publish_checks";
import type { TransientFailure } from "./transient_retry";
import type { Package } from "./package";
import { environmentResource } from "../api_resource";
import { type EnvironmentName, parseEnvironmentName } from "./identity";
import { refuseUnderSimulation } from "./simulation";
import { VersionStore } from "./versions/version_store";
import { runStoreBindingResolverFor } from "./versions/materialization_scope";
import { keptTablesResolverFor } from "./materialization";
import { trackBackgroundWork } from "./background_work";
import type { PackageMemoryGovernor } from "./package_memory_governor";
import { SERVER_VERSION } from "../version";
import { destinationSessionsReady } from "./destination_sessions";
import {
   duckDBMemoryOvercommit,
   warnIfDuckDBMemoryOvercommitted,
} from "./duckdb_memory_budget";
import type { UnloadCandidate } from "./duckdb_memory_release";
import type {
   ConnectionAdmin,
   EnvironmentAdmin,
   EnvironmentPeek,
   LoadedEnvironmentsReader,
   McpExposureReader,
   PackageAdmin,
   ServerStatusBody,
   StatusOptions,
   StatusReader,
} from "./environment_ports";
import {
   assertNoGitHubQuery,
   isGitHubURL,
   isLocalPath,
   PackageSources,
   type PackageSourceClients,
   gitHubTreeRef,
   parseGitHubUrl,
   resolvePackageLocation,
} from "./package_sources";
import { sessionBroker } from "./sessions/instance";
type ApiEnvironment = components["schemas"]["Environment"];
type ApiConnection = components["schemas"]["Connection"];
/** A load failure's `codes`, when its message carries any (`[code]` lines). */
function codesField(message: string): { codes?: string[] } {
   const codes = codesOfLines(message);
   return codes.length > 0 ? { codes } : {};
}

type LoadError = NonNullable<
   components["schemas"]["ServerStatus"]["loadErrors"]
>[number];

export type UnrecoverableEntry = NonNullable<
   components["schemas"]["ServerStatus"]["unrecoverable"]
>[number];

/**
 * The held-down scopes a live environment owns, by environment, kind and
 * name, each once: its connection (the scope's root is the environment's
 * path, and its kind the live connection's type) or storage destination
 * (the destination root) that its current config still names, or its package's sandbox (the package's directory,
 * with the `versionId` of a loaded version). The roots the sharing module
 * records are mapped here and never leave it. A scope nothing live owns (a
 * deleted environment, a connection or destination the config no longer
 * names, a package version not loaded, a connection test's temp root, a
 * build session's work directory, a connection built outside any scope) is
 * in neither this list nor the probe; the log names it.
 */
export function unrecoverableEntries(
   held: readonly HeldDownConnection[],
   environments: Iterable<
      [
         string,
         Pick<
            Environment,
            | "getEnvironmentPath"
            | "hasStorageDestination"
            | "listApiConnections"
            | "loadedPackageAt"
         >,
      ]
   >,
): UnrecoverableEntry[] {
   const listed = new Map<string, UnrecoverableEntry>();
   for (const { owner, root, connection, kind } of held) {
      if (
         owner !== "environment" &&
         owner !== "destination" &&
         owner !== "package"
      ) {
         continue;
      }
      for (const [environment, loaded] of environments) {
         const environmentPath = loaded.getEnvironmentPath();
         let entry: UnrecoverableEntry | undefined;
         if (
            owner === "environment" &&
            root === environmentPath &&
            loaded
               .listApiConnections()
               .some((c) => c.name === connection && c.type === kind)
         ) {
            entry = { environment, kind: "connection", name: connection };
         } else if (
            owner === "destination" &&
            root === storageDestinationRoot(environmentPath) &&
            loaded.hasStorageDestination(connection)
         ) {
            entry = { environment, kind: "destination", name: connection };
         } else if (owner === "package") {
            const found = loaded.loadedPackageAt(root);
            if (found) {
               entry = { environment, kind: "package", ...found };
            }
         }
         if (!entry) continue;
         listed.set(JSON.stringify(entry), entry);
         break;
      }
   }
   return [...listed.values()];
}

/**
 * One environment's packages under `/status` `loadErrors`.
 *
 * - A package that did not load: an entry without `stale`. A first load a
 *   transient database error stopped for the whole retry window also
 *   carries `transient`, `attempts` and `lastError`.
 * - A package that serves, but not from the current state (`stale: true`):
 *   its latest reload failed to compile, or a recompile kept a file's last
 *   good model; or a version's rebind or a manifest bind a transient error
 *   stopped for the whole window (`transient`, `attempts`, `lastError`). One
 *   entry per package, and one per version (with its `versionId`): its
 *   messages joined, `transient` when any part is.
 * - A version whose rebind or bind failed that way and whose copy has since
 *   gone: an entry with its `versionId` and no `stale`, until the version
 *   loads or binds again.
 */
export function packageLoadProblems(
   environmentName: string,
   environment: Pick<
      Environment,
      | "getFailedPackages"
      | "getFailedExtractFindings"
      | "getStaleCompileErrors"
      | "getExhaustedTransientFailures"
   >,
): LoadError[] {
   const loadErrors: LoadError[] = [];
   const transient = environment.getExhaustedTransientFailures();
   const transientFields = (failure: TransientFailure) => ({
      transient: true,
      attempts: failure.attempts,
      lastError: failure.lastError,
   });
   const extractFindings = environment.getFailedExtractFindings();
   for (const [packageName, message] of environment.getFailedPackages()) {
      const load = transient.find(
         (t) => t.work === "load" && t.packageName === packageName,
      );
      const findings = extractFindings.get(packageName);
      loadErrors.push({
         environment: environmentName,
         package: packageName,
         message,
         ...codesField(message),
         ...(findings ? { extractFindings: [...findings] } : {}),
         ...(load ? transientFields(load.failure) : {}),
      });
   }
   // Serving, but not from the current state: one entry per package, and
   // one per version; and a version that stopped serving after its rebind
   // or bind failed, one entry without `stale`.
   const serving = new Map<string, LoadError>();
   const add = (
      packageName: string,
      part: LoadError,
      versionId?: string,
      stale = true,
   ) => {
      const key = JSON.stringify([packageName, versionId ?? null, stale]);
      const entry = serving.get(key);
      if (!entry) {
         serving.set(key, {
            environment: environmentName,
            package: packageName,
            ...(versionId !== undefined ? { versionId } : {}),
            ...(stale ? { stale: true } : {}),
            // A part's own coded lines, though it is the entry's only part.
            ...codesField(part.message ?? ""),
            ...part,
         });
         return;
      }
      entry.message = joinLoadMessages(
         [entry.message, part.message].filter(
            (m): m is string => m !== undefined,
         ),
      );
      // Every part's codes, wherever its coded line landed.
      const codes = codesField(entry.message).codes;
      if (codes) entry.codes = codes;
      if (part.transient) {
         entry.transient = true;
         entry.lastError = part.lastError ?? entry.lastError;
         if (part.attempts !== undefined) {
            entry.attempts = Math.max(entry.attempts ?? 0, part.attempts);
         }
      }
      entry.failedAt ??= part.failedAt;
   };
   // Stale packages are SERVING, but from a model older than the files on
   // disk because the latest reload failed to compile. Without this a
   // broken save is invisible off-box.
   for (const [packageName, stale] of environment.getStaleCompileErrors()) {
      add(packageName, {
         message: stale.message,
         ...codesField(stale.message),
         failedAt: stale.failedAt,
         ...(stale.extractFindings
            ? { extractFindings: [...stale.extractFindings] }
            : {}),
      });
   }
   for (const t of transient) {
      if (t.work === "load") continue;
      const tried = `${t.failure.attempts} attempt${t.failure.attempts === 1 ? "" : "s"}`;
      // Only the last failure is kept, so only it is described: the attempts
      // before it may have failed another way. A recompile that ran out of
      // time is said as such, not as a database's error.
      const last =
         t.failure.lastErrorObject instanceof PackageLoadTimeoutError
            ? "its last attempt's recompile ran out of time"
            : "its last attempt failed on a transient database error";
      const expired = `the retry window expired (${tried}) and ${last}`;
      const failed =
         t.work === "rebind"
            ? `Version ${t.versionId} could not be rebound from the store`
            : `The build manifest could not be bound${t.versionId !== undefined ? ` to version ${t.versionId}` : ""}`;
      const outcome = !t.serving
         ? "and the version has since stopped serving; it is listed until it loads or binds again"
         : t.work === "rebind"
           ? "so it keeps serving the binding it had"
           : "so it serves as it did before the bind (bind_failed)";
      const message = `${failed}: ${expired}, ${outcome}. Last error: ${t.failure.lastError}`;
      // A version no longer serving is not stale: it does not serve at all.
      add(
         t.packageName,
         {
            message,
            ...(t.serving ? { failedAt: t.failure.failedAt } : {}),
            ...transientFields(t.failure),
         },
         t.versionId,
         t.serving,
      );
   }
   loadErrors.push(...serving.values());
   return loadErrors;
}

/**
 * The connection rows one sync could not bring in line with memory. Each was
 * logged where it failed; this is what the caller surfaces afterwards.
 */
interface ConnectionSaveFailures {
   /** Connections whose row could not be written: lost on a restart. */
   unsaved: string[];
   /** Removed connections whose row could not be deleted: back on a restart. */
   unremoved: string[];
   /** The stored rows could not be listed, so none were pruned. */
   unlisted: boolean;
}

function hasConnectionSaveFailures(failures: ConnectionSaveFailures): boolean {
   return (
      failures.unsaved.length > 0 ||
      failures.unremoved.length > 0 ||
      failures.unlisted
   );
}

/**
 * The answer to a sync whose connection rows did not all save. Composed here,
 * from connection names only: the storage error itself is logged, not sent.
 */
function connectionSaveError(
   environmentName: string,
   failures: ConnectionSaveFailures,
): ConnectionSaveError {
   const quote = (names: string[]) => names.map((n) => `"${n}"`).join(", ");
   const problems: string[] = [];
   if (failures.unsaved.length > 0) {
      problems.push(
         `could not save connection(s) ${quote(failures.unsaved)}, which serve now but will be missing after a restart`,
      );
   }
   if (failures.unremoved.length > 0) {
      problems.push(
         `could not delete removed connection(s) ${quote(failures.unremoved)}, which will return after a restart`,
      );
   }
   if (failures.unlisted) {
      problems.push(
         "could not read its stored connections, so any connection this change removed will return after a restart",
      );
   }
   return new ConnectionSaveError(
      `Environment "${environmentName}" was updated, but the server ${problems.join("; and ")}. Retry the change to save them.`,
      [...failures.unsaved, ...failures.unremoved],
   );
}

/**
 * What triggered an environment's sync to the database: a `request` that
 * changed it (create, PATCH), the `boot` load, or a read that loaded it
 * (`load`) or reloaded it (`reload`) from config. Only a `request` fails when
 * a connection row does not save (see addEnvironmentToDatabase).
 */
type EnvironmentSyncPath = "request" | "boot" | "load" | "reload";

/**
 * Environment syncs whose connection rows did not all save. Counted because
 * anywhere but a request (at boot, or on a read that loaded the environment)
 * nothing else reports it off-box: the environment loads and serves.
 */
const connectionSaveFailureCounter = lazyCounter(
   "publisher_connection_save_failures_total",
   "Environment syncs to the database whose connection rows did not all save, so the connections in memory will differ after a restart. Label: path ('request'|'boot'|'load'|'reload').",
);

type RetrievalPurgeKind = "package" | "environment";

/**
 * Deletes of the rows retrieval derived from a deleted package or environment
 * that failed. They are logged here and nothing else reports them off-box;
 * what a failed one leaves is search-index rows and stored warehouse values
 * with no package to belong to.
 */
const retrievalPurgeFailureCounter = lazyCounter(
   "publisher_retrieval_purge_failures_total",
   "Deletes of the retrieval rows of a deleted package or environment that failed, leaving them behind. Label: scope ('package'|'environment').",
);

/**
 * Each connection's attached database names and S3 regions, as a 400
 * (connection_config.ts). On a request, also each name that would be attached
 * under a catalog name DuckDB reserves; never at boot, where a config written
 * before that check must still load (the attach refuses the name instead).
 */
function validateEnvironmentConnectionSqlFields(
   environment: ApiEnvironment,
   { request }: { request: boolean },
): void {
   for (const conn of environment.connections || []) {
      try {
         validateConnectionSqlFields(conn);
         if (request) validateReservedAttachNames(conn);
      } catch (error) {
         throw new BadRequestError((error as Error).message);
      }
   }
}

function validateEnvironmentAzureUrls(environment: ApiEnvironment): void {
   for (const conn of environment.connections || []) {
      if (conn.type !== "duckdb") continue;
      for (const db of conn.duckdbConnection?.attachedDatabases || []) {
         if (db.type !== "azure" || !db.azureConnection) continue;
         const { authType, sasUrl, fileUrl } = db.azureConnection;
         if (authType === "sas_token" && sasUrl) {
            validateAzureUrl(sasUrl, `"${db.name}" sasUrl`);
         } else if (authType === "service_principal" && fileUrl) {
            validateAzureUrl(fileUrl, `"${db.name}" fileUrl`);
         }
      }
   }
}

// Clear a prior mount target before (re)mounting. A symlink is unlinked, never
// rm'd recursively, which could traverse into and damage the linked source.
// Both mount modes call this so toggling watch mode across runs cannot leave
// an entry that breaks the next mount.
async function clearMountTarget(targetPath: string): Promise<void> {
   try {
      const stats = await fs.promises.lstat(targetPath);
      if (stats.isDirectory() && !stats.isSymbolicLink()) {
         await fs.promises.rm(targetPath, { recursive: true, force: true });
      } else {
         await fs.promises.unlink(targetPath);
      }
   } catch {
      // Nothing there, fine.
   }
}

/** `0.0.0.0`/`::` bind every interface; a script needs a host it can dial. */
function displayHost(host: string): string {
   if (host === "0.0.0.0" || host === "::") {
      return "localhost";
   }
   // An IPv6 literal needs brackets to be dialable inside a URL.
   return host.includes(":") ? `[${host}]` : host;
}

/**
 * The one-line machine-readable boot signal scripts grep for instead of
 * polling `/api/v0/status`; the counts say how much of the configured world
 * actually loaded. Host and port defaults mirror server.ts's.
 */
export function formatReadinessLine(counts: {
   environments: number;
   packages: number;
   loadErrors: number;
}): string {
   const host = displayHost(settings.get("host"));
   const port = settings.get("port");
   // A build process binds no MCP server, so it names none.
   const mcp =
      settings.get("role") === "build"
         ? ""
         : `mcp=http://${host}:${settings.get("mcp.port")} `;
   return (
      `PUBLISHER_READY url=http://${host}:${port} ` +
      mcp +
      `environments=${counts.environments} packages=${counts.packages} ` +
      `load_errors=${counts.loadErrors}`
   );
}

/**
 * The store-level callbacks main_server installs, each handed to every
 * Environment bound to that environment. Set once at server start.
 */
interface EnvironmentHooks {
   packageLoaded: ((environmentName: string, pkg: Package) => void) | null;
   /**
    * A package is about to be deleted or unloaded: its running builds are
    * aborted before this returns, and it resolves once they have settled.
    */
   packageRetiring:
      | ((environmentName: string, packageName: string) => Promise<void>)
      | null;
   versionArchived:
      | ((
           environmentName: string,
           packageName: string,
           versionId: string,
        ) => void)
      | null;
   versionDeleted:
      | ((
           environmentName: string,
           packageName: string,
           versionId: string,
        ) => void)
      | null;
   /**
    * An unarchive is about to put a version back in service. Takes the
    * Environment itself, as {@link owedReclaim} does.
    */
   versionUnarchived:
      | ((
           environment: Environment,
           packageName: string,
           versionId: string,
        ) => Promise<void>)
      | null;
   /**
    * Takes the Environment itself: a configured package publishes while the
    * store is still initializing, when a lookup by name would wait for that
    * very initialization.
    */
   owedReclaim:
      | ((
           environment: Environment,
           packageName: string,
           versionId: string,
        ) => Promise<void>)
      | null;
   /**
    * A package left the store (deleted, or replaced by a publish that dropped
    * it): retrieval drops what it derived from it. Fired by the store itself,
    * not handed to an Environment. Best effort: a rejection is logged.
    */
   packageDeleted:
      | ((
           environmentName: string,
           packageName: string,
           within?: TransactionQueries,
        ) => Promise<void>)
      | null;
   /**
    * An environment was deleted; like {@link packageDeleted}, for all of it.
    * With `within`, the hook deletes on that transaction instead of its own,
    * so its rows commit or roll back with the rows they belong to.
    */
   environmentDeleted:
      | ((
           environmentName: string,
           within?: TransactionQueries,
        ) => Promise<void>)
      | null;
}

/** The hooks the store fires itself rather than handing to an Environment. */
type StoreLevelHook = "packageDeleted" | "environmentDeleted";
type EnvironmentLevelHook = Exclude<keyof EnvironmentHooks, StoreLevelHook>;

/** How each hook is handed to one Environment; `null` detaches it. */
const ATTACH_HOOK: {
   [K in EnvironmentLevelHook]: (
      env: Environment,
      hook: EnvironmentHooks[K],
   ) => void;
} = {
   packageLoaded: (env, hook) =>
      env.setPackageLoadedHook(
         hook && ((pkg) => hook(env.getEnvironmentName(), pkg)),
      ),
   packageRetiring: (env, hook) =>
      env.setPackageRetiringHook(
         hook && ((pkg) => hook(env.getEnvironmentName(), pkg)),
      ),
   versionArchived: (env, hook) =>
      env.setVersionArchivedHook(
         hook &&
            ((packageName, versionId) =>
               hook(env.getEnvironmentName(), packageName, versionId)),
      ),
   versionDeleted: (env, hook) =>
      env.setVersionDeletedHook(
         hook &&
            ((packageName, versionId) =>
               hook(env.getEnvironmentName(), packageName, versionId)),
      ),
   versionUnarchived: (env, hook) =>
      env.setVersionUnarchivedHook(
         hook &&
            ((packageName, versionId) => hook(env, packageName, versionId)),
      ),
   owedReclaim: (env, hook) =>
      env.setOwedReclaimHook(
         hook &&
            ((packageName, versionId) => hook(env, packageName, versionId)),
      ),
};

/** Handed to every Environment when it is created. */
const PACKAGE_HOOKS = ["packageLoaded", "packageRetiring"] as const;

/** Picked up when an Environment's version registry is bound. */
const VERSION_HOOKS = [
   "versionArchived",
   "versionDeleted",
   "versionUnarchived",
   "owedReclaim",
] as const;

/**
 * Seams for tests: replace the metadata store, or the git, GCS or S3 client
 * the package sources use.
 */
export interface EnvironmentStoreDeps extends PackageSourceClients {
   storageManager?: StorageManager;
}

/**
 * The Postgres URL the store opens, or undefined for publisher.db: only with
 * store.backend=postgres, so a URL set alone never moves the records (a set
 * URL under duckdb is ignored, with a warning). Startup refuses postgres
 * without a URL (settings/combinations.ts).
 */
function storePostgresUrl(): string | undefined {
   const url = settings.get("store.postgresUrl") || undefined;
   if (settings.get("store.backend") === "postgres") return url;
   if (url) {
      logger.warn(
         "store.postgresUrl is set but store.backend is duckdb: the store stays in publisher.db. Set store.backend=postgres to use the Postgres database.",
         { code: "store_postgres_url_ignored" },
      );
   }
   return undefined;
}

export class EnvironmentStore
   implements
      EnvironmentAdmin,
      EnvironmentPeek,
      PackageAdmin,
      ConnectionAdmin,
      McpExposureReader,
      LoadedEnvironmentsReader,
      StatusReader
{
   public serverRootPath: string;
   private environments: Map<string, Environment> = new Map();
   /**
    * Environments that were configured but did not load, keyed by name: the
    * only record that one is missing rather than never asked for, since a
    * skipped environment never reaches `this.environments`. Surfaced on
    * `getStatus`.
    */
   private failedEnvironments = new Map<string, string>();
   /** Whether the config declares an environment with the built-in one's name; the config's wins. */
   private configTakesBuiltinName = false;
   /** A stored `logs` row whose directory is gone: whose it was is unknown, so the built-in steps aside. */
   private storedRowWithoutDirectory = false;
   /** Set during restore when a stored environment a user created has the built-in one's name. */
   private storedTakesBuiltinName = false;
   /**
    * Why this server booted empty because no config was found (set by
    * logUnconfiguredNotice). Reported as `emptyReason` only while no
    * environment exists. A startup snapshot: a config written later is not
    * read until a restart.
    */
   private unconfiguredNotice: string | null = null;
   /**
    * Why initialization failed. The server stays up but not ready, so without
    * this `/status` reads as still starting. Reported as `initError`.
    */
   private initError: string | null = null;

   /**
    * The store this boot could not use and did not recreate, when that is
    * why initialization failed.
    */
   public storeUnusable: StoreUnusableError | undefined;
   /**
    * One mutex per environment name while any caller holds or waits on it,
    * so every load or reload of a name queues behind the one before it.
    */
   private environmentMutexes = new Map<string, Mutex>();
   /** The reload of each name in flight, which a concurrent reload shares. */
   private environmentReloads = new Map<string, Promise<Environment>>();
   /**
    * Read in the constructor, not after storage opens: write paths check it
    * before they wait for initialization, so a write during a slow first
    * boot (or after a failed one) must already see `frozenConfig`.
    */
   public publisherConfigIsFrozen: boolean;
   /**
    * Read once: the MCP server registers its tools per request, and must not
    * re-parse the config each time.
    */
   public readonly mcpIncludeHiddenFilesAndSources: boolean;
   /** Settles when initialization has finished; see {@link finishedInitialization}. */
   private readonly initialization: Promise<void>;
   private settleInitialization!: (outcome: Promise<void>) => void;
   private started = false;
   private isInitialized: boolean = false;
   public storageManager: StorageManager;
   /** Brings a package location (git, GCS, S3, local, zip) to disk. */
   private packageSources: PackageSources;
   private memoryGovernor: PackageMemoryGovernor | null = null;
   private hooks: EnvironmentHooks = {
      packageLoaded: null,
      packageRetiring: null,
      versionArchived: null,
      versionDeleted: null,
      versionUnarchived: null,
      owedReclaim: null,
      packageDeleted: null,
      environmentDeleted: null,
   };

   /**
    * Environments (from `PUBLISHER_WATCH`) whose package directories under
    * `publisher_data/<env>/` are symlinks to the local sources rather than
    * copies, so source edits live-reload. The default copy keeps source and
    * served package decoupled. Remote locations always copy.
    */
   private inPlaceEnvs = new Set<string>();

   /**
    * Does no I/O: the metadata store is opened and the configured
    * environments loaded by {@link start}, which the composition root calls.
    */
   constructor(serverRootPath: string, deps: EnvironmentStoreDeps = {}) {
      this.serverRootPath = serverRootPath;
      // The inputs bound to the refusal provider, read per scrape.
      observeRefusedHandles(() => {
         let n = 0;
         for (const environment of this.environments.values()) {
            n += environment.refusedInputCount();
         }
         return n;
      });
      this.packageSources = new PackageSources(deps, (location) =>
         this.resolveLocalPath(location),
      );
      this.mcpIncludeHiddenFilesAndSources =
         isMcpIncludeHiddenFilesAndSources();
      this.publisherConfigIsFrozen = isPublisherConfigFrozen();

      for (const envName of settings.get("watchEnvironments")) {
         this.inPlaceEnvs.add(envName);
      }

      const storageConfig: StorageConfig = {
         type: "duckdb",
         duckdb: {
            path: path.join(serverRootPath, "publisher.db"),
         },
         postgresUrl: storePostgresUrl(),
      };
      this.storageManager =
         deps.storageManager ?? new StorageManager(storageConfig);

      this.initialization = new Promise<void>((resolve) => {
         this.settleInitialization = resolve;
      });
   }

   /**
    * Settles when initialization has finished, successfully or not (a failure
    * is recorded, not thrown). Reading it starts the store if nothing has
    * yet, so a store built outside the composition root initializes on first
    * use instead of leaving every lookup pending. The root still calls
    * {@link start} itself, after installing its hooks.
    */
   public get finishedInitialization(): Promise<void> {
      return this.start();
   }

   /**
    * Open the metadata store and load the configured (or persisted)
    * environments. Idempotent: a later call returns the first one's
    * promise. Never rejects; a failure is logged,
    * printed as `PUBLISHER_INIT_FAILED`, and reported on `/status`.
    */
   public start(): Promise<void> {
      if (!this.started) {
         this.started = true;
         this.settleInitialization(this.initialize());
      }
      return this.initialization;
   }

   /** True if this env should mount package dirs in place (symlinks). */
   public isInPlace(environmentName: string): boolean {
      return this.inPlaceEnvs.has(environmentName);
   }

   /** Add an env to in-place mode at runtime. Caller is responsible for
    *  triggering a re-mount if the env was already loaded with copies. */
   public markInPlace(environmentName: string): void {
      this.inPlaceEnvs.add(environmentName);
   }

   /**
    * Attach (or detach with `null`) the shared {@link PackageMemoryGovernor},
    * for existing and future Environments, so back-pressure is process-wide.
    */
   public setMemoryGovernor(governor: PackageMemoryGovernor | null): void {
      this.memoryGovernor = governor;
      for (const env of this.environments.values()) {
         env.setMemoryGovernor(governor);
      }
   }

   /**
    * Package loads running now, across every environment, a deleted one's
    * included (see Environment.packageLoadsRunning).
    */
   public packageLoadsInFlight(): number {
      return Environment.packageLoadsRunning();
   }

   /**
    * Attach (or detach with `null`) a callback run for every package that
    * enters an Environment's package map: at boot, on add, on install and on
    * reload. It must only schedule work, because a restart fires it for
    * every package at once.
    */
   public setPackageLoadedHook(hook: EnvironmentHooks["packageLoaded"]): void {
      this.setHook("packageLoaded", hook);
   }

   /**
    * Attach (or detach with `null`) the callback run before a package is
    * deleted or unloaded, which aborts its running builds before it returns
    * and resolves once they have settled.
    */
   public setPackageRetiringHook(
      hook: EnvironmentHooks["packageRetiring"],
   ): void {
      this.setHook("packageRetiring", hook);
   }

   /**
    * Attach (or detach with `null`) the callback run when a version is
    * archived, which reclaims the tables that version alone owns.
    */
   public setVersionArchivedHook(
      hook: EnvironmentHooks["versionArchived"],
   ): void {
      this.setHook("versionArchived", hook);
   }

   /**
    * Attach (or detach with `null`) the callback run once a version is
    * deleted, which stops its builds and reclaims the tables that version
    * alone owns, in the background.
    */
   public setVersionDeletedHook(
      hook: EnvironmentHooks["versionDeleted"],
   ): void {
      this.setHook("versionDeleted", hook);
   }

   /**
    * Awaited once the environments have loaded, before the store reports
    * ready (markReady and PUBLISHER_READY). Handed the loaded environments,
    * since a lookup through the store would wait for this very
    * initialization. A throw fails initialization (PUBLISHER_INIT_FAILED,
    * `initError`). Set before {@link start}; simulated materialization uses
    * it to start watching before the server reads as ready.
    */
   public setReadyGate(
      gate: (environments: ReadonlyMap<string, Environment>) => Promise<void>,
   ): void {
      this.readyGate = gate;
   }

   private readyGate:
      | ((environments: ReadonlyMap<string, Environment>) => Promise<void>)
      | null = null;

   /**
    * Attach (or detach with `null`) the callback an unarchive runs before it
    * puts a version back in service, which re-checks the storage-destination
    * tables its kept runs name.
    */
   public setVersionUnarchivedHook(
      hook: EnvironmentHooks["versionUnarchived"],
   ): void {
      this.setHook("versionUnarchived", hook);
   }

   /**
    * Attach (or detach with `null`) the callback a publish runs before it
    * creates a version's row, which reclaims what a deleted version of the
    * same id still owes.
    */
   public setOwedReclaimHook(hook: EnvironmentHooks["owedReclaim"]): void {
      this.setHook("owedReclaim", hook);
   }

   /**
    * Attach (or detach with `null`) the callback run when a package is
    * deleted, which drops what retrieval derived from it (its embeddings and
    * search-index rows).
    */
   public setPackageDeletedHook(
      hook: EnvironmentHooks["packageDeleted"],
   ): void {
      this.hooks.packageDeleted = hook;
   }

   /** Environment-wide variant of {@link setPackageDeletedHook}. */
   public setEnvironmentDeletedHook(
      hook: EnvironmentHooks["environmentDeleted"],
   ): void {
      this.hooks.environmentDeleted = hook;
   }

   /**
    * Remember `hook` and hand it to every Environment already here. One
    * created later gets it when it is attached ({@link attachHooks}).
    */
   private setHook<K extends EnvironmentLevelHook>(
      name: K,
      hook: EnvironmentHooks[K],
   ): void {
      this.hooks[name] = hook;
      for (const env of this.environments.values()) {
         this.attachHooks(env, [name]);
      }
   }

   private attachHooks(
      env: Environment,
      names: readonly EnvironmentLevelHook[],
   ): void {
      for (const name of names) {
         ATTACH_HOOK[name](env, this.hooks[name] as never);
      }
   }

   /** The environments in memory, without touching the database or loading. */
   public getLoadedEnvironments(): Environment[] {
      return [...this.environments.values()];
   }

   private async addConfiguredEnvironment(environment: ProcessedEnvironment) {
      // A configured package loads as a publish of its location, exactly as
      // `POST .../packages` with that location publishes it: as the version
      // its publisher.json declares, by the same checks. A watched environment
      // mounts its packages' sources in place, which are no immutable
      // versions, so it loads them in place.
      const asVersions = !this.inPlaceEnvs.has(environment.name);
      try {
         const added = await this.addEnvironment(
            {
               name: environment.name,
               resource: environmentResource(environment.name),
               connections: environment.connections,
               // Only asserted when the config declares destinations: an empty
               // list is an instruction to clear, and this call reaches
               // `Environment.update` for an environment that is already loaded.
               ...(environment.storageDestinations.length
                  ? {
                       storageDestinations: environment.storageDestinations,
                    }
                  : {}),
               packages: asVersions ? [] : environment.packages,
            },
            true,
            { configuredPackagesPublished: asVersions },
         );
         if (asVersions) {
            await this.publishConfiguredPackages(added, environment.packages);
         }
      } catch (error) {
         this.recordEnvironmentInitializationFailure(environment.name, error);
      }
   }

   /**
    * Publish each configured package as the version its publisher.json
    * declares (see addConfiguredEnvironment). A local location (a directory
    * or a .zip) is published straight from where it is, so it is copied
    * once. The remote ones (GitHub, gs://, s3://) are mounted first, by the
    * loop an unversioned environment mounts its packages with
    * (loadEnvironmentIntoDisk), into a folder under the environment's
    * `.staging`: a location holding several packages is downloaded once, with
    * labelled progress, and one that does not mount is recorded as that
    * package's load error. Each is then published from its mount. A server
    * stopped mid-mount leaves that folder behind, and the next boot's sweep of
    * `.staging` removes it (Environment.sweepStaleInstallDirs), whether that
    * boot reads the config or restores from the database. A package that
    * cannot be published (no version, a refused check, a conflict) is recorded
    * as its load error too, and the others still load.
    */
   private async publishConfiguredPackages(
      environment: Environment,
      packages: ProcessedEnvironment["packages"],
   ): Promise<void> {
      if (packages.length === 0) return;
      const environmentName = environment.getEnvironmentName();
      const versions = environment.getVersionService();
      const remote = packages.filter((p) => !isLocalPath(p.location));
      // Dot-prefixed, so no package's own staging (`<pkg>-<uuid>`) shares it.
      const mountRoot = safeJoinUnderRoot(
         environment.getEnvironmentPath(),
         STAGING_DIR_NAME,
         `.configured-${crypto.randomUUID()}`,
      );
      try {
         let mountErrors: ReadonlyMap<string, string> = new Map();
         if (remote.length > 0) {
            try {
               ({ mountErrors } = await this.loadEnvironmentIntoDisk(
                  environmentName,
                  remote,
                  mountRoot,
               ));
            } catch (error) {
               // Nothing could be staged (the environment's folder refused
               // the staging folder, say): each remote package is a load
               // error, as a location that does not mount is, and the
               // environment serves.
               const failed = new Map<string, string>();
               this.recordMountFailure(
                  error,
                  mountRoot,
                  remote.map((p) => p.name),
                  failed,
               );
               mountErrors = failed;
            }
         }
         for (const configured of packages) {
            const mountError = mountErrors.get(configured.name);
            if (mountError !== undefined) {
               environment.setPackageMountError(configured.name, mountError);
               continue;
            }
            try {
               if (!versions) {
                  throw new Error(
                     "package versions are not available in this environment",
                  );
               }
               // A relative or `~/` location is the config's, resolved against
               // its folder (resolveLocalPath), so a later boot that restores
               // the version from its recorded source location finds the same
               // folder.
               const local = isLocalPath(configured.location);
               const sourceLocation = local
                  ? this.resolveLocalPath(configured.location)
                  : configured.location;
               const fetchFrom = local
                  ? sourceLocation
                  : safeJoinUnderRoot(mountRoot, configured.name);
               const publishFrom = (from: string) => () =>
                  versions.publish(
                     configured.name,
                     (stagingPath) =>
                        this.downloadPackageInto(
                           environmentName,
                           configured.name,
                           from,
                           stagingPath,
                        ),
                     {
                        sourceLocation,
                        promotion: getVersionPromotionMode(),
                        validate: (loaded) => formatPublishRejections(loaded),
                     },
                  );
               const publish = publishFrom(fetchFrom);
               try {
                  await publish();
               } catch (error) {
                  // A refused publish places nothing. A local location can be
                  // read again, so the package's next access publishes it
                  // again (Environment.setConfiguredPublishRetry). A remote
                  // one's mount is removed below, so its reads answer this
                  // error until the next --init, unless the database was
                  // only busy: then the copy boot fetched is kept, and the
                  // package is published again from it, as a local one is,
                  // without fetching the location again.
                  const kept =
                     !local && isTransientDatabaseError(error)
                        ? await this.keepConfiguredMount(
                             environment,
                             configured.name,
                             fetchFrom,
                          )
                        : undefined;
                  if (local) {
                     environment.setConfiguredPublishRetry(
                        configured.name,
                        publish,
                        () => localPackageFingerprint(sourceLocation),
                     );
                  } else if (kept) {
                     environment.setConfiguredPublishRetry(
                        configured.name,
                        publishFrom(kept),
                        undefined,
                        () =>
                           fs.promises.rm(kept, {
                              recursive: true,
                              force: true,
                           }),
                     );
                  } else {
                     environment.setConfiguredPublishRefused(
                        configured.name,
                        error,
                     );
                  }
                  throw error;
               }
            } catch (error) {
               const message = redactSecrets(
                  error instanceof Error ? error.message : String(error),
                  "operator",
               );
               logger.error(
                  `Failed to publish configured package "${configured.name}" as a version; skipping it`,
                  {
                     environmentName,
                     packageName: configured.name,
                     error: message,
                  },
               );
               // A transient database error is retried in the background,
               // and reported only once the retries run out.
               if (
                  !environment.noteConfiguredPublishFailure(
                     configured.name,
                     error,
                  )
               ) {
                  environment.setPackageMountError(
                     configured.name,
                     message,
                     error,
                  );
               }
            }
         }
      } finally {
         await fs.promises
            .rm(mountRoot, { recursive: true, force: true })
            .catch((error) =>
               logger.warn("Could not remove a package staging folder", {
                  environmentName,
                  stagingRoot: mountRoot,
                  error,
               }),
            );
      }
   }

   /**
    * Move a remote package's boot mount (`mount`, inside the boot's staging
    * folder, which is removed after the boot publish) to a folder of its own
    * under the environment's `.staging`, so a publish retried after a
    * transient database error reads what boot fetched without fetching the
    * location again. Returns the new folder, or undefined when it could not
    * be moved (the package is then refused, as before). A server stopped
    * while it is kept leaves it behind, and the next boot's sweep of
    * `.staging` removes it.
    */
   private async keepConfiguredMount(
      environment: Environment,
      packageName: string,
      mount: string,
   ): Promise<string | undefined> {
      // Dot-prefixed, so no package's own staging (`<pkg>-<uuid>`) shares it.
      const kept = safeJoinUnderRoot(
         environment.getEnvironmentPath(),
         STAGING_DIR_NAME,
         `.configured-retry-${crypto.randomUUID()}`,
      );
      try {
         await fs.promises.rename(mount, kept);
         return kept;
      } catch (error) {
         logger.warn(
            "Could not keep a remote package's boot copy to publish it again; it is refused until the next --init",
            {
               environmentName: environment.getEnvironmentName(),
               packageName,
               error: errMessage(error),
            },
         );
         return undefined;
      }
   }

   /**
    * Log a skipped environment AND remember why, for getStatus. Both boot
    * paths (config and database restore) funnel through here so neither drops
    * failures silently.
    */
   private recordEnvironmentInitializationFailure(
      environmentName: string | undefined,
      error: unknown,
   ) {
      const label = environmentName ? ` "${environmentName}"` : "";
      logger.error(
         `Error initializing environment${label}; skipping environment`,
         extractErrorDataFromError(error),
      );
      // Only record an environment that is genuinely absent. A throw from the
      // tail of setup can land here after the environment is live; recording
      // it would contradict `environments` and never be cleared.
      if (environmentName && !this.environments.has(environmentName)) {
         // Redacted: bound for an HTTP response body.
         this.failedEnvironments.set(
            environmentName,
            redactSecrets(
               error instanceof Error ? error.message : String(error),
            ),
         );
      }
   }

   /**
    * Rebuild one environment the database holds: its connections,
    * destinations and seeded package statuses, or, when its directory has
    * gone, re-add it from the config. A failure is recorded and the
    * environment skipped.
    */
   private async restoreEnvironmentFromDatabase(
      dbEnvironment: DbEnvironment,
      environmentManifest: ProcessedPublisherConfig,
      repository: ResourceRepository,
   ) {
      if (takesBuiltinName(dbEnvironment.name)) {
         // Unreadable is treated as someone else's: never taken over.
         const owner = await builtinDirectoryOwner(dbEnvironment.path).catch(
            () => "other" as const,
         );
         if (owner === "builtin") {
            // The server's own row: set up afresh on every boot instead
            // (setUpBuiltinEnvironment), and never restored, logs on or off.
            // A configured environment of that name replaces it.
            await this.replaceBuiltinRowWithConfigured(
               dbEnvironment,
               environmentManifest,
            );
            return;
         }
         // Someone else's `logs`: restored as any environment is, and the
         // built-in environment steps aside for it. So does a row whose
         // directory is gone, since nothing says whose it was; the restore
         // below reports it, and the built-in setup must not reuse the row
         // and drop its connections.
         if (owner === "other") this.storedTakesBuiltinName = true;
         if (owner === "none") this.storedRowWithoutDirectory = true;
      }
      try {
         const environmentExists = await fs.promises
            .access(dbEnvironment.path)
            .then(() => true)
            .catch(() => false);

         const environmentConfig = environmentManifest.environments.find(
            (p) => p.name === dbEnvironment.name,
         );

         if (!environmentExists) {
            if (environmentConfig) {
               const environmentInstance = await this.addEnvironment(
                  {
                     name: environmentConfig.name,
                     resource: environmentResource(environmentConfig.name),
                     connections: environmentConfig.connections,
                     storageDestinations: environmentConfig.storageDestinations,
                     packages: environmentConfig.packages,
                  },
                  true,
                  // The config is only a fallback for a missing directory:
                  // its empty destination list must not prune destinations
                  // registered over the API, nor its connections the ones
                  // registered over the API.
                  {
                     storageDestinationsAreFallback: true,
                     connectionsAreFallback: true,
                  },
               );

               await repository.updateEnvironment(dbEnvironment.id, {
                  path: environmentInstance.metadata.location,
               });

               await environmentInstance.loadRegisteredPackages();
               return;
            } else {
               logger.error(
                  `Environment "${dbEnvironment.name}" not found in config and files missing`,
               );
               return;
            }
         }

         const connections = await repository.listConnections(dbEnvironment.id);

         // Destinations from the database too, so one registered over the API
         // survives a restart; the config seeds only an environment the
         // database holds none for. Not fatal: a missing destination only
         // makes its materialized queries serve live.
         let destinations = environmentConfig?.storageDestinations;
         let destinationsRead = true;
         try {
            const stored = await repository.listStorageDestinations(
               dbEnvironment.id,
            );
            if (stored.length) {
               destinations = stored.map((row) => ({
                  name: row.name,
                  type: row.type as ApiConnection["type"],
                  ...row.config,
               }));
            }
         } catch (error) {
            destinationsRead = false;
            logger.error(
               `Error reading storage destinations for "${dbEnvironment.name}"; continuing without the stored ones`,
               { error },
            );
         }

         const environmentInstance = await Environment.create(
            dbEnvironment.name,
            dbEnvironment.path,
            connections.map((conn) => ({
               name: conn.name,
               type: conn.type,
               resource: `${API_PREFIX}/connections/${conn.name}`,
               ...conn.config,
            })),
            destinations,
         );
         // A fallback, not the set of record: see
         // markStorageDestinationsUnknown.
         if (!destinationsRead) {
            environmentInstance.markStorageDestinationsUnknown();
         }
         environmentInstance.setMemoryGovernor(this.memoryGovernor);
         this.attachHooks(environmentInstance, PACKAGE_HOOKS);
         // Its version rules, with the storage-binding resolver every package
         // here restores its serve bindings through.
         await this.bindVersionRegistry(environmentInstance, dbEnvironment.id);
         // Reloaded from the database: its unversioned packages restore their
         // serve bindings from the local store on load, so serving survives a
         // restart. The only path that did so before versions existed;
         // environments created at runtime still do not.
         environmentInstance.restoreUnversionedBindingsFromLocalStore();

         // Registered as configured, not serving: none is loaded yet, and
         // the first request for each loads it (listing never loads).
         const packages = await repository.listPackages(dbEnvironment.id);
         packages.forEach((pkg) => {
            environmentInstance.registerConfiguredPackage(pkg.name);
         });

         this.environments.set(dbEnvironment.name, environmentInstance);

         await environmentInstance.loadRegisteredPackages();
      } catch (error) {
         this.recordEnvironmentInitializationFailure(dbEnvironment.name, error);
      }
   }

   /**
    * Open publisher.db. First finish any recreation an earlier boot started
    * and did not complete. A store the migration runner refuses or DuckDB
    * cannot read is unusable: with `store.onUnusable: recreate`, and for a
    * reason it acts on (a store too new, a file DuckDB cannot read), it is set
    * aside and an empty one opened, once. Otherwise, or when it cannot be set
    * aside safely, startup fails with {@link StoreUnusableError}, naming the
    * reason and the ways to recover. Anything else (a lock, a permission, a
    * full disk) is the boot's own failure, as before.
    */
   private async openStore(reInit: boolean): Promise<void> {
      const root = this.serverRootPath;
      let recovered;
      try {
         recovered = hasInterruptedSetAside(root)
            ? await recoverInterruptedSetAside(root)
            : undefined;
      } catch (error) {
         // A journal that cannot be used, or another process finishing it:
         // stop before any store opens, with nothing moved.
         if (error instanceof SetAsideJournalError) {
            logger.error(error.message, {
               code: "store_set_aside_journal_unusable",
            });
         }
         throw error;
      }
      if (recovered) recordRecreation(recovered);
      try {
         await this.storageManager.initialize(reInit);
         if (!recovered) countRecreation();
      } catch (error) {
         const reason = unusableStoreReason(error);
         if (!reason) throw error;
         const detail = redactSecrets(
            error instanceof Error ? error.message : String(error),
            "operator",
         );
         const mode = settings.get("store.onUnusable");
         if (isRemoteCatalogFailure(error)) {
            // The Postgres catalog refused: setting publisher.db and the
            // package copies aside would move healthy local files and leave
            // the catalog as it is.
            throw new StoreUnusableError(
               reason,
               detail,
               "The refused store is the Postgres database at store.postgresUrl, which store.onUnusable=recreate never sets aside. To recover: run the release that migrated it, or a newer one; or restore the catalog from a backup; or reset it with --initialize-storage.",
            );
         }
         if (mode === "recreate" && this.storageManager.usesRemoteCatalog()) {
            // A set-aside moves the package copies with publisher.db, and a
            // Postgres catalog's records still name them.
            throw new StoreUnusableError(
               reason,
               detail,
               "store.onUnusable=recreate does not set the server root aside with store.backend=postgres: the records in Postgres name the package files under publisher_data/. To recover: move publisher.db and its .wal out of the server root (with store.backend=postgres they hold only what the models rebuild) and start again.",
            );
         }
         if (mode !== "recreate" || !RECREATABLE.has(reason)) {
            throw new StoreUnusableError(
               reason,
               detail,
               unusableStoreRemedy(reason, mode),
            );
         }
         // After the failed open closed its handle: what failed, as it is now.
         const failed = storeIdentity(root);
         let setAside;
         try {
            setAside = await setAsideStore(root, reason, failed);
         } catch (refused) {
            const refusal = setAsideRefusalCode(refused);
            recordRecreateRefused(reason, refusal);
            throw new StoreUnusableError(
               reason,
               detail,
               unusableStoreRemedy(reason, mode, refusal),
            );
         }
         recordRecreation(setAside, detail);
         await this.storageManager.initialize(reInit);
      }
   }

   private async initialize() {
      const reInit = settings.get("initializeStorage");
      const initialTime = performance.now();

      try {
         await this.openStore(reInit);

         // Re-read from the same settings the constructor read, so a store
         // built before its settings were installed (as tests do) still
         // starts with the value in force.
         this.publisherConfigIsFrozen = isPublisherConfigFrozen();

         const environmentManifest =
            await EnvironmentStore.reloadEnvironmentManifest(
               this.serverRootPath,
            );
         this.configTakesBuiltinName = environmentManifest.environments.some(
            (e) => takesBuiltinName(e.name),
         );

         await this.cleanupAndCreatePublisherPath();
         if (reInit) {
            await deleteUnconfiguredRetrievalRows(
               this.storageManager.getDuckDbConnection(),
               environmentManifest.environments.map((e) => ({
                  environment: e.name,
                  packages: e.packages.map((p) => p.name),
               })),
            );
         }

         const repository = this.storageManager.getRepository();

         // What was ASKED FOR, which may differ from what loaded.
         let declaredEnvironments = environmentManifest.environments.length;

         let existingEnvironments: DbEnvironment[] = [];
         if (!reInit) {
            existingEnvironments = await repository.listEnvironments();
         }
         // The rows the built-in logs environment wrote are the server's,
         // not the operator's: a database holding only those is empty, so
         // the config is read, as it was before the store was ever on.
         const builtinRows: DbEnvironment[] = [];
         const operatorRows: DbEnvironment[] = [];
         for (const row of existingEnvironments) {
            const builtin =
               takesBuiltinName(row.name) &&
               (await builtinDirectoryOwner(row.path).catch(() => "other")) ===
                  "builtin";
            (builtin ? builtinRows : operatorRows).push(row);
         }
         declaredEnvironments += operatorRows.length;

         if (operatorRows.length > 0) {
            await Promise.all(
               existingEnvironments.map((dbEnvironment) =>
                  this.restoreEnvironmentFromDatabase(
                     dbEnvironment,
                     environmentManifest,
                     repository,
                  ),
               ),
            );
            await this.addConfiguredBuiltinNameIfMissing(
               environmentManifest,
               operatorRows,
               builtinRows,
            );
         } else {
            // From the config: always on --init, else when the database is
            // empty. A configured `logs` takes the built-in row's place.
            if (this.configTakesBuiltinName) {
               for (const row of builtinRows) {
                  await this.releaseBuiltinRow(row.path);
               }
            }
            await Promise.all(
               environmentManifest.environments.map(async (environment) => {
                  await this.addConfiguredEnvironment(environment);
               }),
            );
         }

         await this.setUpBuiltinEnvironment();

         // Before anything reports ready, so a gate that refuses the boot
         // prints PUBLISHER_INIT_FAILED in place of PUBLISHER_READY.
         await this.readyGate?.(this.environments);
         this.isInitialized = true;
         markReady();
         const initializationDuration = performance.now() - initialTime;
         logger.info(
            `Environment store successfully initialized in ${formatDuration(initializationDuration)}`,
         );
         this.logUnconfiguredNotice(declaredEnvironments);
         // Every environment's destinations are registered now: one check
         // of their sessions against the native pool, not one per load.
         destinationSessionsReady();
         // Every configured package is loaded now: one sum of the DuckDB
         // instances' memory caps against the ceiling.
         warnIfDuckDBMemoryOvercommitted(
            this.loadedPackageCopiesWithUnopenedSandbox(),
         );
         this.emitReadinessLine();
      } catch (error) {
         markNotReady();
         // Redacted because initialization errors can carry connection strings.
         this.initError = redactSecrets(messageWithFilesystemCause(error));
         // A store this boot cannot use: startup fails with its reason and remedy.
         if (error instanceof StoreUnusableError) this.storeUnusable = error;
         // A store the migration runner refused is an operator's outcome with a
         // coded reason, not a crash: logged once, without a stack trace.
         const code = (error as { code?: unknown } | null)?.code;
         if (error instanceof StoreUnusableError) {
            logger.error(error.message, {
               code: error.code,
               reason: error.reason,
            });
         } else if (
            typeof code === "string" &&
            code.startsWith("PUBLISHER_STORE_")
         ) {
            logger.error("publisher.db refused at startup", {
               code,
               reason: this.initError,
            });
         } else {
            const errorData = extractErrorDataFromError(error);
            logger.error("Error initializing environment store", errorData);
         }
         try {
            // The failure counterpart of PUBLISHER_READY, so a waiting script
            // fails fast. Redacted for the same reason as above.
            process.stderr.write(
               initFailedLine(
                  error instanceof Error ? error.message : String(error),
               ),
            );
         } catch {
            // A failed stderr write must not mask the logged error above.
         }
      }
   }

   /**
    * A stored row the built-in environment wrote, met during restore. With
    * no configured environment of its name it is skipped: setup writes it
    * again. With one, the configured environment replaces it, as it would on
    * a fresh server: the row and the bundled package copies go, and the
    * store's file stays in the directory.
    */
   private async replaceBuiltinRowWithConfigured(
      dbEnvironment: DbEnvironment,
      environmentManifest: ProcessedPublisherConfig,
   ): Promise<void> {
      const configured = environmentManifest.environments.find((e) =>
         takesBuiltinName(e.name),
      );
      if (!configured) return;
      try {
         await this.releaseBuiltinRow(dbEnvironment.path);
      } catch (error) {
         this.recordEnvironmentInitializationFailure(configured.name, error);
         return;
      }
      await this.addConfiguredEnvironment(configured);
   }

   /**
    * Hand the built-in environment's name and directory to another
    * environment: its stored row (and the rows under it) goes, and so do the
    * marker and the bundled package copies. logs.duckdb stays. A boot
    * stopped part way through is finished by the next one
    * ({@link addConfiguredBuiltinNameIfMissing}).
    */
   private async releaseBuiltinRow(directory: string): Promise<void> {
      await this.deleteEnvironmentFromDatabase(LOGS_ENVIRONMENT);
      await releaseBuiltinDirectory(directory);
   }

   /**
    * A configured `logs` with no stored row of its own, on a boot that
    * restored from the database. Restore loads only stored rows, so a
    * replacement of the built-in row that stopped part way (the row deleted,
    * the configured environment not yet stored) would otherwise leave the
    * name unserved on every later boot. It is added now, after the built-in
    * marker, if one is left, is released.
    */
   private async addConfiguredBuiltinNameIfMissing(
      environmentManifest: ProcessedPublisherConfig,
      operatorRows: DbEnvironment[],
      builtinRows: DbEnvironment[],
   ): Promise<void> {
      const configured = environmentManifest.environments.find((e) =>
         takesBuiltinName(e.name),
      );
      if (!configured) return;
      // A stored row of the name: restore loaded it, or the built-in row's
      // replacement ran (replaceBuiltinRowWithConfigured).
      if (
         [...operatorRows, ...builtinRows].some((r) => takesBuiltinName(r.name))
      ) {
         return;
      }
      const directory = safeJoinUnderRoot(
         this.serverRootPath,
         PUBLISHER_DATA_DIR,
         configured.name,
      );
      try {
         if ((await builtinDirectoryOwner(directory)) === "builtin") {
            await releaseBuiltinDirectory(directory);
         }
      } catch (error) {
         this.recordEnvironmentInitializationFailure(configured.name, error);
         return;
      }
      await this.addConfiguredEnvironment(configured);
   }

   /**
    * The built-in `logs` environment, set up after the configured ones and
    * before the store reports ready (logs/builtin_environment.ts). A failure
    * unloads it and is reported as its load error; the server still serves.
    */
   private async setUpBuiltinEnvironment(): Promise<void> {
      if (!settings.get("logs.enabled") || settings.get("check")) {
         noLogsStore();
         return;
      }
      if (
         this.configTakesBuiltinName ||
         this.storedTakesBuiltinName ||
         this.storedRowWithoutDirectory
      ) {
         logger.warn(
            builtinNameTakenWarning(
               this.configTakesBuiltinName
                  ? "config"
                  : this.storedTakesBuiltinName
                    ? "stored"
                    : "stored_without_directory",
            ),
         );
         noLogsStore();
         return;
      }
      try {
         const outcome = await setUpLogsEnvironment(this, this.serverRootPath);
         if (outcome === "directory_taken") {
            logger.warn(builtinNameTakenWarning("directory"));
            noLogsStore();
         }
      } catch (error) {
         // A throw before the store opened never reached setup's own cleanup.
         noLogsStore();
         const environment = this.environments.get(LOGS_ENVIRONMENT);
         this.environments.delete(LOGS_ENVIRONMENT);
         await environment?.closeAllConnections().catch((closeError) =>
            logger.warn("Logs environment's connections not closed", {
               code: errorCodeOf(closeError),
            }),
         );
         this.recordEnvironmentInitializationFailure(LOGS_ENVIRONMENT, error);
      }
   }

   /**
    * Say why an empty server is empty, once, beside the readiness line:
    * otherwise an operator who forgot to mount a config sees a healthy server
    * and an empty catalog, with no output naming the path checked.
    *
    * `info`, not `warn`: booting unconfigured and creating environments over
    * the API is a supported mode. Gated on environments DECLARED, not loaded:
    * a database environment whose directory is gone loads nothing, and
    * blaming the config file for it would be wrong. With no config,
    * `frozenConfig` is false, so runtime creation is always available here.
    */
   private logUnconfiguredNotice(declaredEnvironments: number): void {
      if (declaredEnvironments > 0) {
         return;
      }
      const checked = getUnresolvedPublisherConfigPath(this.serverRootPath);
      if (!checked) {
         return;
      }
      if (checked.explicit) {
         // getPublisherConfig already logged this; only /status needs it.
         this.unconfiguredNotice =
            `Serving with no environments: the --config path ${checked.path} was not found when the server started. ` +
            `Fix the path and restart. Environments can also be created at runtime through the API.`;
         return;
      }
      this.unconfiguredNotice =
         `Serving with no environments: no ${PUBLISHER_CONFIG_NAME} was found at ${checked.path} when the server started. ` +
         `Create one there (in Docker, mount it at that path) and restart, or pass --config <path>. ` +
         `Environments can also be created at runtime through the API.`;
      logger.info(this.unconfiguredNotice);
   }

   /**
    * Printed exactly once, right after markReady(), so it fires at the same
    * moment as every other readiness signal and never for a failed boot.
    */
   private emitReadinessLine(): void {
      // Check mode binds nothing, so there is no url to announce; its own
      // PUBLISHER_CHECK_OK / PUBLISHER_CHECK_FAILED line takes this one's place.
      if (settings.get("check")) return;
      let packages = 0;
      let loadErrors = this.failedEnvironments.size;
      for (const environment of this.environments.values()) {
         packages += environment.getServingPackageCount();
         loadErrors += environment.getFailedPackages().size;
      }
      try {
         process.stderr.write(
            formatReadinessLine({
               environments: this.environments.size,
               packages,
               loadErrors,
            }) + "\n",
         );
      } catch {
         // A failed stderr write must not fail a boot that is already
         // serving.
      }
   }

   /**
    * Give an environment its version rules, backed by its registry rows.
    * Idempotent. The first bind of an environment also settles what a crash
    * may have left on disk, before anything of it loads: version folders no
    * row owns, and unversioned trees a first versioned publish moved aside.
    */
   private async bindVersionRegistry(
      environment: Environment,
      environmentId: string,
      /**
       * The environment's row was created just now, so no version names it:
       * there is nothing to read for `/status` or to keep when cleaning up.
       */
      newRow: boolean = false,
   ): Promise<void> {
      const repository = this.storageManager.getRepository();
      const environmentName = environment.getEnvironmentName();
      const alreadyBound = environment.getVersionService() !== null;
      // Re-establish serve routing when a package loads, from its latest
      // successful materialization — so serving survives a restart, not only
      // a fresh build. The full entry map is returned; the environment splits
      // it by tier (database + storage=) in rebindServeBindingsFromLocalStore.
      // A version of a `scope: version` package reads only its own runs;
      // everything else reads the package's shared runs.
      environment.setRunStoreBindingResolver(
         runStoreBindingResolverFor(repository, environmentId),
      );
      environment.setKeptTablesResolver(
         keptTablesResolverFor(repository, environmentId),
      );
      environment.setRunStateResolver((packageName) =>
         repository.hasPackageRunState(environmentId, packageName),
      );
      this.attachHooks(environment, VERSION_HOOKS);
      environment.bindVersions(repository, environmentId, {
         // A standalone server keeps its versions' input contracts in its
         // own store (docs/inputs.md, §2).
         ...(versionContractStoreOf(repository)
            ? { contracts: versionContractStoreOf(repository) }
            : {}),
         downloaderFor: (packageName, location) => (stagingPath) =>
            this.downloadPackageInto(
               environmentName,
               packageName,
               location,
               stagingPath,
            ),
         // The package row and retrieval's rows for it go in one commit,
         // when both are in publisher.db. On a Postgres catalog this is not
         // offered, so the purge is never attempted on the catalog's
         // transaction and packageRemoved cleans publisher.db after.
         purgeWithPackageRow: !this.storageManager.catalogIsEmbedded()
            ? undefined
            : async (packageName, tx) => {
                 const hook = this.hooks.packageDeleted;
                 if (!hook) return;
                 try {
                    await hook(environmentName, packageName, tx);
                 } catch (error) {
                    this.reportPurgeFailure(
                       "package",
                       { environmentName, packageName },
                       error,
                    );
                    throw error;
                 }
              },
         packageRemoved: (packageName, purgeAttempted) => {
            // Only when the purge did not ride the row's transaction (it was
            // never attempted), not after one that failed and was counted.
            if (!purgeAttempted) {
               this.cleanupPackageEmbeddings(environmentName, packageName);
            }
         },
      });
      if (alreadyBound) return;
      // Before any poll can list this environment's versions: /status reads
      // them from memory from here on. A new row has none, so a create reads
      // no version row (two database round trips fewer on every create).
      if (newRow) {
         environment.primeStatusVersionsEmpty();
      } else {
         await environment.primeStatusVersions();
      }
      try {
         const owned = new Map<string, Set<string>>();
         for (const version of newRow
            ? []
            : await repository.listVersionsByEnvironment(environmentId)) {
            const dirs = owned.get(version.packageName) ?? new Set<string>();
            dirs.add(version.dirName);
            owned.set(version.packageName, dirs);
         }
         // Every package with a row, unversioned ones included, so a folder
         // only a crashed first publish left (no row at all) can go. Not for
         // an environment whose row is new: its folders may predate a store
         // that was reset, and no row says what they were.
         const packagesWithRows = newRow
            ? undefined
            : new Set(
                 (await repository.listPackages(environmentId)).map(
                    (row) => row.name,
                 ),
              );
         await new VersionStore(environment.getEnvironmentPath()).cleanup(
            owned,
            packagesWithRows,
         );
      } catch (error) {
         logger.warn("Could not clean up package version folders", {
            environmentName,
            error,
         });
      }
   }

   /**
    * Fetch a package location into `targetPath`: a GitHub URL, a gs:// or
    * s3:// prefix (or .zip), or a local directory or .zip. Callers pass a
    * staging folder, so a long download holds no lock.
    */
   public async downloadPackageInto(
      environmentName: string,
      packageName: string,
      packageLocation: string,
      targetPath: string,
   ): Promise<void> {
      // A package load's fetch, cancelled with the load.
      enterLoadPhase("fetching the package");
      await this.packageSources.fetchForPublish(
         environmentName,
         packageName,
         packageLocation,
         targetPath,
         packageLoadSignal(),
      );
      throwIfLoadAborted();
   }

   /**
    * Mirror an environment into the database. Every step runs even when an
    * earlier one could not save a connection row, because memory has already
    * changed and a skipped package sync would bring the environment back with
    * no packages after a restart. A connection that did not save is surfaced
    * only after all of them. Only a `request` that changed the environment
    * (a create or PATCH) fails, with a {@link ConnectionSaveError} naming it.
    * At `boot`, and on a `load` or `reload` from config that a read triggered,
    * the environment still loads and the failure is logged and counted: at
    * boot nothing is waiting for an answer, and a read changed nothing a
    * retry of it could save.
    */
   public async addEnvironmentToDatabase(
      environment: Environment,
      {
         syncPath = "request",
         row,
      }: {
         syncPath?: EnvironmentSyncPath;
         /** The row {@link bindEnvironmentRow} already wrote and bound. */
         row?: { id: string };
      } = {},
   ): Promise<void> {
      if (!environment) {
         logger.error("Cannot sync: environment is null or undefined");
         return;
      }

      const environmentName = environment.metadata?.name;
      if (!environmentName) {
         throw new Error("Environment name is required but not found");
      }

      const repository = this.storageManager.getRepository();
      const dbEnvironment = row ?? (await this.bindEnvironmentRow(environment));

      const connectionFailures = await this.addConnections(
         environment,
         dbEnvironment.id,
         repository,
      );
      await this.syncStorageDestinations(
         environment,
         dbEnvironment.id,
         repository,
      );
      await this.addPackages(environment, dbEnvironment.id, repository);

      if (!hasConnectionSaveFailures(connectionFailures)) {
         logger.info(`Synced environment "${environmentName}" to database`);
         return;
      }
      connectionSaveFailureCounter().add(1, {
         path: syncPath,
      });
      const error = connectionSaveError(environmentName, connectionFailures);
      if (syncPath === "request") throw error;
      logger.error(
         `Loaded environment "${environmentName}", but its connections did not all save to the database`,
         {
            environmentName,
            connections: error.connectionNames,
            message: error.message,
         },
      );
   }

   /**
    * Write the environment's row and bind its version rules to it: what a
    * publish to it needs. A sync after this that fails must not leave it
    * without them, so they come first; a new environment is bound before it
    * is served (see addEnvironment).
    */
   private async bindEnvironmentRow(
      environment: Environment,
   ): Promise<{ id: string }> {
      const dbEnvironment = await this.addEnvironmentMetadata(
         environment,
         this.storageManager.getRepository(),
      );
      await this.bindVersionRegistry(
         environment,
         dbEnvironment.id,
         dbEnvironment.created,
      );
      return dbEnvironment;
   }

   public async deleteEnvironmentFromDatabase(
      environmentName: string,
   ): Promise<void> {
      const repository = this.storageManager.getRepository();
      const hook = this.hooks.environmentDeleted;
      const purge = hook
         ? (tx?: TransactionQueries) => hook(environmentName, tx)
         : null;

      const dbEnvironment =
         await repository.getEnvironmentByName(environmentName);

      if (!dbEnvironment) {
         logger.error(`Environment "${environmentName}" not found in database`);
         // Retrieval's rows are written off the in-memory environment, which
         // can outlive a lost metadata row, so they are still owed a delete.
         await this.purgeAlone("environment", { environmentName }, purge);
         return;
      }

      // Cascades to connections and packages, and takes retrieval's rows in
      // the same commit.
      await this.deleteRowsWithPurge(
         "environment",
         { environmentName },
         purge,
         (within) => repository.deleteEnvironment(dbEnvironment.id, within),
      );
      logger.info(`Deleted environment "${environmentName}" from database`);
   }

   private async addEnvironmentMetadata(
      environment: Environment,
      repository: ReturnType<typeof this.storageManager.getRepository>,
   ): Promise<{ id: string; name: string; created: boolean }> {
      const environmentName = environment.metadata?.name;
      if (!environmentName) {
         throw new Error("Environment name is required but not found");
      }
      const environmentPath = environment.metadata?.location || "";
      const environmentDescription = environment.metadata?.readme;

      const environmentData = {
         name: environmentName,
         path: environmentPath,
         description: environmentDescription,
         metadata: environment.metadata || {},
      };
      const existingEnvironment =
         await repository.getEnvironmentByName(environmentName);

      let dbEnvironment: { id: string; name: string; created: boolean };
      if (existingEnvironment) {
         const updateData = {
            description: environmentDescription,
            metadata: environment.metadata || {},
         };

         await repository.updateEnvironment(existingEnvironment.id, updateData);
         dbEnvironment = {
            id: existingEnvironment.id,
            name: environmentName,
            created: false,
         };
      } else {
         const created = await repository.createEnvironment(environmentData);
         dbEnvironment = { id: created.id, name: created.name, created: true };
      }

      return dbEnvironment;
   }

   private async addPackages(
      environment: Environment,
      environmentId: string,
      repository: ReturnType<typeof this.storageManager.getRepository>,
   ): Promise<void> {
      // Loads what is registered but not resident, then lists it: the sync
      // below writes each package's metadata, so a name-only entry would
      // overwrite its row.
      await environment.loadRegisteredPackages();
      const packages = await environment.listPackages();

      for (const pkg of packages) {
         if (!pkg.name) {
            logger.warn("Skipping package with undefined name");
            continue;
         }
         const name = pkg.name;
         // Under the package's lock, so a first versioned publish (which
         // takes it) cannot commit between the check and the write.
         await environment.withPackageLock(name, async () => {
            if (await this.isVersionedPackage(environment, name)) return;
            await this.addPackage(pkg, environmentId, repository);
         });
      }
   }

   /**
    * Whether a package has published versions. Its row is the version
    * registry's (its `latest` pointer, and the description a request set),
    * so a sync from the listing, which shows its latest version, must not
    * write over it.
    */
   private async isVersionedPackage(
      environment: Environment,
      packageName: string,
   ): Promise<boolean> {
      const versions = environment.getVersionService();
      return versions !== null && (await versions.isVersioned(packageName));
   }

   private async addPackage(
      pkg: components["schemas"]["Package"],
      environmentId: string,
      repository: ReturnType<typeof this.storageManager.getRepository>,
   ): Promise<void> {
      const pkgs = pkg as {
         name: string;
         description?: string;
         manifestPath?: string;
         metadata?: Record<string, unknown>;
      };

      const packageData = {
         environmentId,
         name: pkgs.name,
         description: pkgs.description ?? undefined,
         manifestPath: pkgs.manifestPath ?? "",
         metadata: pkgs.metadata ?? {},
      };

      try {
         await repository.createPackage(packageData);
         logger.info(`Synced package: ${pkg.name}`);
      } catch (err: unknown) {
         const error = err as Error;
         // The catalog's driver tells a duplicate key; its message differs
         // between DuckDB and Postgres.
         if (this.storageManager.getCatalogDriver().isUniqueViolation(err)) {
            await this.updatePackage(
               pkgs.name,
               environmentId,
               packageData,
               repository,
            );
         } else {
            logger.warn(`Failed to sync package ${pkg.name}:`, error.message);
         }
      }
   }

   private async updatePackage(
      packageName: string,
      environmentId: string,
      packageData: {
         description: string | undefined;
         manifestPath: string;
         metadata: Record<string, unknown>;
      },
      repository: ReturnType<typeof this.storageManager.getRepository>,
   ): Promise<void> {
      const existingPackage = await repository.getPackageByName(
         environmentId,
         packageName,
      );

      if (existingPackage) {
         await repository.updatePackage(existingPackage.id, packageData);
         logger.info(`Updated existing package: ${packageName}`);
      }
   }

   /**
    * Mirror an environment's connection list into the database so it survives
    * a restart. The list has replace semantics (an environment PATCH replaces
    * it wholesale), so rows the environment no longer holds are deleted too:
    * a left-behind row would resurrect a removed connection on the next load,
    * which restores connections from these rows.
    *
    * A failed row write does not stop the others, nor the rest of the sync:
    * the in-memory list has already changed, so each step still mirrors what
    * it can. The failures come back for the caller to surface once every
    * step has run (see {@link addEnvironmentToDatabase}).
    *
    * Runs under the environment's connection lock, which ConnectionService
    * holds while it writes a connection's row and then its in-memory entry.
    * Unlocked, a connection added between this snapshot of the list and the
    * listing of stored rows would have its fresh row pruned: it would serve
    * until the restart and then be gone. No caller holds the lock here, and
    * it is taken before any package lock, per the order Environment declares.
    */
   private async addConnections(
      environment: Environment,
      environmentId: string,
      repository: ReturnType<typeof this.storageManager.getRepository>,
   ): Promise<ConnectionSaveFailures> {
      return environment.runConnectionUpdateExclusive(() =>
         this.reconcileConnectionRows(environment, environmentId, repository),
      );
   }

   private async reconcileConnectionRows(
      environment: Environment,
      environmentId: string,
      repository: ReturnType<typeof this.storageManager.getRepository>,
   ): Promise<ConnectionSaveFailures> {
      const environmentName = environment.metadata?.name;
      const failures: ConnectionSaveFailures = {
         unsaved: [],
         unremoved: [],
         unlisted: false,
      };
      const kept = new Set<string>();
      for (const conn of environment.listApiConnections()) {
         if (!conn.name) {
            logger.warn("Skipping connection with undefined name");
            continue;
         }
         kept.add(conn.name);
         try {
            const existingConn = await repository.getConnectionByName(
               environmentId,
               conn.name,
            );
            if (existingConn) {
               await this.updateConnection(conn, environmentId, repository);
            } else {
               await this.addConnection(conn, environmentId, repository);
            }
         } catch (err: unknown) {
            logger.error(
               `Could not save connection "${conn.name}" of environment "${environmentName}"`,
               extractErrorDataFromError(err),
            );
            failures.unsaved.push(conn.name);
         }
      }

      // Prune only against a list that IS the desired state, as for
      // destinations: a fallback list (the config standing in for a missing
      // directory) would delete every connection registered over the API.
      if (!environment.hasAuthoritativeConnections()) {
         logger.warn(
            `Not reconciling stored connections for "${environmentName}": the in-memory list is a fallback, not the desired state`,
         );
         return failures;
      }

      let stored: Awaited<ReturnType<typeof repository.listConnections>>;
      try {
         stored = await repository.listConnections(environmentId);
      } catch (err: unknown) {
         logger.error(
            `Could not list the stored connections of environment "${environmentName}", so none it removed were deleted`,
            extractErrorDataFromError(err),
         );
         failures.unlisted = true;
         return failures;
      }
      // One transaction: a prune that fails part-way removes none of its rows,
      // so the next boot reads back the state this one started from, not a
      // half-pruned one.
      const removed = stored.filter((row) => !kept.has(row.name));
      if (removed.length === 0) return failures;
      try {
         await repository.deleteConnections(removed.map((row) => row.id));
         for (const row of removed) {
            logger.info(
               `Removed connection ${row.name} from environment ${environmentName}`,
            );
         }
      } catch (err: unknown) {
         logger.error(
            `Could not delete the removed connections ${removed.map((row) => `"${row.name}"`).join(", ")} of environment "${environmentName}"`,
            extractErrorDataFromError(err),
         );
         failures.unremoved.push(...removed.map((row) => row.name));
      }
      return failures;
   }

   /**
    * Mirror an environment's destination list into the database so it
    * survives a restart. Like {@link addConnections} it also deletes rows the
    * environment no longer holds: the list has replace semantics, so a
    * left-behind row would resurrect a removed destination on the next load.
    */
   private async syncStorageDestinations(
      environment: Environment,
      environmentId: string,
      repository: ReturnType<typeof this.storageManager.getRepository>,
   ): Promise<void> {
      try {
         const destinations = environment.listStorageDestinations();
         const kept = new Set<string>();

         for (const destination of destinations) {
            if (!destination.name || !destination.type) {
               continue;
            }
            kept.add(destination.name);
            await repository.upsertStorageDestination({
               environmentId,
               name: destination.name,
               type: destination.type,
               config: destination,
            });
         }

         // Prune only against a list that IS the desired state. After a failed
         // read the list is unknown, and pruning would permanently delete every
         // registration over a transient error.
         if (!environment.hasAuthoritativeStorageDestinations()) {
            logger.warn(
               `Not reconciling stored storage destinations for "${environment.metadata?.name}": this environment's destinations were never read, so the in-memory list is not the desired state`,
            );
            return;
         }

         const stored = await repository.listStorageDestinations(environmentId);
         // One transaction: a prune that fails part-way removes none of them.
         const removed = stored.filter((row) => !kept.has(row.name));
         if (removed.length > 0) {
            await repository.deleteStorageDestinations(
               removed.map((row) => row.id),
            );
            for (const row of removed) {
               logger.info(
                  `Removed storage destination ${row.name} from environment ${environment.metadata?.name}`,
               );
            }
         }
      } catch (err: unknown) {
         const error = err as Error;
         logger.error(
            `Error syncing storage destinations for "${environment.metadata?.name}":`,
            error,
         );
      }
   }

   public async addConnection(
      conn: ApiConnection,
      environmentId: string,
      repository: ResourceRepository,
   ): Promise<void> {
      if (!conn.name) {
         logger.warn("Skipping connection with undefined name");
         return;
      }

      const connectionData = {
         environmentId,
         name: conn.name,
         type: conn.type as ConnectionRecord["type"],
         config: conn,
      };

      try {
         await repository.createConnection(connectionData);
         logger.info(`Created connection: ${conn.name}`);
      } catch (err: unknown) {
         const error = err as Error;
         logger.error(`Failed to create connection ${conn.name}:`, error);
         throw error;
      }
   }

   public async updateConnection(
      conn: ApiConnection,
      environmentId: string,
      repository: ResourceRepository,
   ): Promise<void> {
      if (!conn.name) {
         throw new Error("Connection name is required for update");
      }

      const existingConn = await repository.getConnectionByName(
         environmentId,
         conn.name,
      );

      if (!existingConn) {
         logger.error(`Connection "${conn.name}" not found in environment`);
      }

      const connectionData = {
         type: conn.type as ConnectionRecord["type"],
         config: conn,
      };

      try {
         if (existingConn) {
            await repository.updateConnection(existingConn.id, connectionData);
         }
         logger.info(`Updated connection: ${conn.name}`);
      } catch (err: unknown) {
         const error = err as Error;
         logger.error(`Failed to update connection ${conn.name}:`, error);
         throw error;
      }
   }

   public async addPackageToDatabase(
      environmentName: string,
      packageName: string,
   ): Promise<void> {
      const environment = await this.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      );
      const repository = this.storageManager.getRepository();

      const dbEnvironment =
         await repository.getEnvironmentByName(environmentName);

      if (!dbEnvironment) {
         logger.error(`Environment "${environmentName}" not found in database`);
         throw new Error(
            `Environment "${environmentName}" not found in database`,
         );
      }

      // This package's entry alone, read before its lock is taken (a load
      // takes it): no other package is described, loaded or recorded as
      // failed by a write to this one.
      const pkg = await environment.loadListedPackage(packageName);
      if (!pkg) {
         logger.warn(`Package "${packageName}" not found in environment`);
         return;
      }
      // Under the package's lock, as addPackages does, so a first versioned
      // publish (which takes it) cannot commit between the check and the
      // write and have its row written over.
      const synced = await environment.withPackageLock(
         packageName,
         async () => {
            if (await this.isVersionedPackage(environment, packageName)) {
               return false;
            }
            await this.addPackage(pkg, dbEnvironment.id, repository);
            return true;
         },
      );
      if (synced) logger.info(`Synced package "${packageName}" to database`);
   }

   public async deletePackageFromDatabase(
      environmentName: string,
      packageName: string,
   ): Promise<string[]> {
      const repository = this.storageManager.getRepository();
      const hook = this.hooks.packageDeleted;
      const purge = hook
         ? (tx?: TransactionQueries) => hook(environmentName, packageName, tx)
         : null;
      // Retrieval's rows are written off the in-memory environment, which can
      // outlive a lost metadata row, so with no row to delete they are still
      // owed a delete: the early returns below do it.
      const purgeAlone = () =>
         this.purgeAlone("package", { environmentName, packageName }, purge);

      const dbEnvironment =
         await repository.getEnvironmentByName(environmentName);

      if (!dbEnvironment) {
         logger.error(`Environment "${environmentName}" not found in database`);
         await purgeAlone();
         return [];
      }

      const existingPackage = await repository.getPackageByName(
         dbEnvironment.id,
         packageName,
      );

      if (!existingPackage) {
         await purgeAlone();
         return [];
      }
      // The package's row and retrieval's rows for it go in one commit: a
      // crash leaves both or neither, never retrieval's rows (stored warehouse
      // values among them) with nothing left to collect them.
      const deleted = await this.deleteRowsWithPurge(
         "package",
         { environmentName, packageName },
         purge,
         (within) => repository.deletePackage(existingPackage.id, within),
      );
      logger.info(`Deleted package "${packageName}" from database`);
      return deleted;
   }

   /**
    * Best-effort, non-blocking: fire the packageDeleted hook, which drops a
    * deleted package's cached embeddings so churn does not grow publisher.db
    * forever. For a package whose row is already gone (a version removal that
    * dropped it); {@link deletePackageFromDatabase} awaits its own purge in
    * the transaction that deletes the row. Failure is logged and counted,
    * never propagated.
    */
   public cleanupPackageEmbeddings(
      environmentName: string,
      packageName: string,
   ): void {
      const hook = this.hooks.packageDeleted;
      if (!hook) return;
      try {
         hook(environmentName, packageName).catch((error: unknown) => {
            this.reportPurgeFailure(
               "package",
               { environmentName, packageName },
               error,
            );
         });
      } catch (error) {
         this.reportPurgeFailure(
            "package",
            { environmentName, packageName },
            error,
         );
      }
   }

   /**
    * Run a delete of a package's or environment's rows with retrieval's purge
    * on the same transaction (`deleteRows` hands `within` to the repository),
    * so both commit or neither does. A purge that fails is logged and counted,
    * and the delete is repeated without it: retrieval's rows are derived data,
    * and a purge that cannot run must not keep the package from being deleted.
    * A repository that does not run `within` (it found no row to delete) gets
    * the purge on its own afterwards. On a Postgres catalog, whose
    * transactions cannot reach publisher.db where retrieval's rows are, the
    * purge runs on its own before the delete.
    */
   private async deleteRowsWithPurge<T>(
      kind: RetrievalPurgeKind,
      names: { environmentName: string; packageName?: string },
      purge: ((tx?: TransactionQueries) => Promise<void>) | null,
      deleteRows: (
         within?: (tx: TransactionQueries) => Promise<void>,
      ) => Promise<T>,
   ): Promise<T> {
      if (!purge) return deleteRows();
      if (!this.storageManager.catalogIsEmbedded()) {
         // Retrieval's rows are in publisher.db and the catalog's in
         // Postgres: no transaction holds both. The purge goes first, so a
         // crash between the two loses only rows the models rebuild, never
         // leaves a deleted package's indexed values behind.
         await this.purgeAlone(kind, names, purge);
         return deleteRows();
      }
      let ran = false;
      let failed = false;
      const within = async (tx: TransactionQueries): Promise<void> => {
         try {
            await purge(tx);
            ran = true;
         } catch (error) {
            failed = true;
            this.reportPurgeFailure(kind, names, error);
            throw error;
         }
      };
      let result: T;
      try {
         result = await deleteRows(within);
      } catch (error) {
         if (!failed) throw error;
         // Rolled back with the purge's statement: delete without it.
         return deleteRows();
      }
      if (!ran) await this.purgeAlone(kind, names, purge);
      return result;
   }

   /** The purge on its own, awaited; a failure is logged and counted, never thrown. */
   private async purgeAlone(
      kind: RetrievalPurgeKind,
      names: { environmentName: string; packageName?: string },
      purge: ((tx?: TransactionQueries) => Promise<void>) | null,
   ): Promise<void> {
      if (!purge) return;
      try {
         await purge();
      } catch (error) {
         this.reportPurgeFailure(kind, names, error);
      }
   }

   private reportPurgeFailure(
      kind: RetrievalPurgeKind,
      names: { environmentName: string; packageName?: string },
      error: unknown,
   ): void {
      retrievalPurgeFailureCounter().add(1, { scope: kind });
      logger.warn(`Failed to clean up retrieval rows for ${kind}`, {
         ...names,
         error: error instanceof Error ? error.message : String(error),
      });
   }

   private async cleanupAndCreatePublisherPath() {
      const reInit = settings.get("initializeStorage");

      // mkdir rather than stat: Bun on Windows resolves fs.promises.stat to
      // undefined instead of throwing.
      await fs.promises.mkdir(this.serverRootPath, { recursive: true });

      if (reInit) {
         const uploadDocsPath = path.join(
            this.serverRootPath,
            PUBLISHER_DATA_DIR,
         );
         logger.debug(
            `--init: deleting the package copies in ${uploadDocsPath}`,
         );
         try {
            await fs.promises.rm(uploadDocsPath, {
               recursive: true,
               force: true,
            });
         } catch (error) {
            if ((error as NodeJS.ErrnoException).code === "EACCES") {
               logger.warn(
                  `Permission denied, skipping cleanup of upload documents path ${uploadDocsPath}`,
               );
            } else if ((error as NodeJS.ErrnoException).code !== "ENOENT") {
               throw error;
            }
         }
      } else {
         logger.info(`Using existing publisher path`);
      }

      const uploadDocsPath = path.join(this.serverRootPath, PUBLISHER_DATA_DIR);
      await fs.promises.mkdir(uploadDocsPath, { recursive: true });
   }

   public async listEnvironments(
      skipInitializationCheck: boolean = false,
      options: PackageListingOptions = {},
   ) {
      if (!skipInitializationCheck) {
         await this.finishedInitialization;
      }
      return Promise.all(
         Array.from(this.environments.values()).map((environment) =>
            environment.serialize(options),
         ),
      );
   }

   /**
    * The body of `GET /status` and `get_status`: the control plane's
    * heartbeat, so a constant-time read of what this server holds. Each
    * environment answers from its status snapshot (see
    * Environment.describeForStatus), so a poll builds no package metadata,
    * reads nothing from the database and never starts a load, whatever else
    * the server is doing.
    */
   public async getStatus(
      options: StatusOptions = {},
   ): Promise<ServerStatusBody> {
      const status = this.statusHeader();
      for (const environment of this.environments.values()) {
         status.environments.push(
            environment.describeForStatus({
               includeLoading: options.includeLoading,
            }) as ServerStatusBody["environments"][number],
         );
      }
      this.addStatusProblems(status);
      return status;
   }

   /**
    * `/status` as it was computed before the snapshot: every package listed
    * (and so a registered one loaded) and every version row read on the call.
    * The reference the snapshot is proven equal to (status_snapshot.spec.ts);
    * never on a poll.
    */
   public async computeStatusFromListings(
      options: StatusOptions = {},
   ): Promise<ServerStatusBody> {
      const status = this.statusHeader();

      // `/status` entries carry each package's serving state; a listing does not.
      const environments = await this.listEnvironments(true, {
         ...options,
         operational: true,
      });

      await Promise.all(
         environments.map(async (environment) => {
            try {
               // A versioned package is listed once per version it holds (each
               // with its own versionId), not once as its latest.
               const versionEntries =
                  (await this.environments
                     .get(environment.name ?? "")
                     ?.listVersionEntries(options)) ?? new Map();
               const packages =
                  versionEntries.size === 0
                     ? environment.packages
                     : [
                          ...(environment.packages ?? []).filter(
                             (p) => !versionEntries.has(p.name ?? ""),
                          ),
                          ...[...versionEntries.values()].flat(),
                       ];
               environment.packages = packages;
               const connections = environment.connections;

               logger.debug(`Environment ${environment.name} status:`, {
                  connectionsCount: environment.connections?.length || 0,
                  packagesCount: packages?.length || 0,
               });

               const _connections = connections?.map((connection) => {
                  return {
                     ...connection,
                     attributes: undefined,
                  };
               });

               const _environment = {
                  ...environment,
                  connections: _connections,
                  // Every listed entry carries its name (the listing sets it).
                  packages:
                     packages as components["schemas"]["PackageStatusEntry"][],
               };
               environment.connections = _connections;
               status.environments.push(_environment);
            } catch (error) {
               logger.error("Error listing packages and connections", {
                  error,
               });
               throw new Error(
                  "Error listing packages and connections: " + error,
               );
            }
         }),
      );

      // Collected AFTER listEnvironments: serialize() loads packages, which is
      // what records their failures.
      this.addStatusProblems(status);
      return status;
   }

   /** The fields of a `/status` body that do not describe an environment. */
   private statusHeader(): ServerStatusBody {
      // Back-pressure reads as "throttled" so the control plane can stop
      // routing to this worker; "draining" takes precedence.
      const baseState = getOperationalState();
      const operationalState = (
         baseState !== "draining" &&
         (this.memoryGovernor?.isBackpressured() ?? false)
            ? "throttled"
            : baseState
      ) as ServerStatusBody["operationalState"];

      const status: ServerStatusBody = {
         timestamp: Date.now(),
         environments: [],
         initialized: this.isInitialized,
         frozenConfig: isPublisherConfigFrozen(),
         operationalState,
         version: SERVER_VERSION,
      };
      status.versionPromotion = getVersionPromotionMode();
      // The Console's model page. Absent, as from a server that predates the
      // setting, reads as "explorer".
      status.modelPage = getModelPageMode();
      // Whether REST accepts includeHiddenFilesAndSources=true, so the Console
      // offers a hidden file's Code view only where it would be answered.
      status.includeHiddenFilesAndSources =
         isRestIncludeHiddenFilesAndSources();
      return status;
   }

   /** Load errors, stale packages, and why the server is empty or failed. */
   private addStatusProblems(status: ServerStatusBody): void {
      const loadErrors = this.getLoadProblems();
      // Absent, not empty, when nothing failed.
      if (loadErrors.length > 0) {
         status.loadErrors = loadErrors;
      }
      const unrecoverable = this.getUnrecoverable();
      if (unrecoverable.length > 0) {
         status.unrecoverable = unrecoverable;
      }
      // Absent, not empty, while no brokered database is held.
      const databases = sessionBroker().status();
      if (databases.length > 0) {
         status.databases = databases;
      }
      // The binding check's findings (docs/inputs.md, §4): reported only.
      // Absent, not empty, when every checked version matches its contract.
      const inputFindings = [...this.environments].flatMap(
         ([environmentName, environment]) =>
            environment
               .inputFindingsForStatus()
               .map((v) => ({ environment: environmentName, ...v })),
      );
      if (inputFindings.length > 0) {
         status.inputFindings = inputFindings;
      }
      // The versions serving with refused sources (docs/inputs.md, §6).
      // Absent, not empty, when nothing is refused.
      const degraded = [...this.environments].flatMap(
         ([environmentName, environment]) =>
            environment
               .degradedForStatus()
               .map((v) => ({ environment: environmentName, ...v })),
      );
      if (degraded.length > 0) {
         status.degraded = degraded;
      }
      // Where a held version may be missing from `environments` because its
      // rows could not be read: absence there is unknown, not deleted.
      // Absent, not empty, when every row is read.
      const versionsUnread = [...this.environments].flatMap(
         ([environmentName, environment]) =>
            environment
               .unreadVersionRows()
               .map((v) => ({ environment: environmentName, ...v })),
      );
      if (versionsUnread.length > 0) {
         status.versionsUnread = versionsUnread;
      }
      // The one place a /status poller learns the server found no config.
      if (this.unconfiguredNotice && status.environments.length === 0) {
         status.emptyReason = this.unconfiguredNotice;
      }
      if (this.initError) {
         status.initError = this.initError;
      }
      const overcommit = duckDBMemoryOvercommit(
         this.loadedPackageCopiesWithUnopenedSandbox(),
      );
      if (overcommit) {
         status.duckdbMemoryOvercommit = overcommit;
      }
   }

   /**
    * Package copies held in memory across every environment whose sandbox
    * is built but not yet open (Environment.loadedPackageCopiesWithUnopenedSandbox).
    * Loads nothing.
    */
   public loadedPackageCopiesWithUnopenedSandbox(): number {
      let copies = 0;
      for (const environment of this.environments.values()) {
         copies += environment.loadedPackageCopiesWithUnopenedSandbox();
      }
      return copies;
   }

   /**
    * Every loaded version memory pressure might unload, across environments,
    * with what pins it (Environment.versionUnloadCandidates). Loads and reads
    * nothing.
    */
   public versionUnloadCandidates(): UnloadCandidate[] {
      const candidates: UnloadCandidate[] = [];
      for (const [environmentName, environment] of this.environments) {
         for (const version of environment.versionUnloadCandidates()) {
            candidates.push({
               environmentName,
               packageName: version.packageName,
               versionId: version.versionId,
               lastUsedAt: version.lastUsedAt,
               mayBeLatest: version.mayBeLatest,
               pinned: version.pinned,
            });
         }
      }
      return candidates;
   }

   /** Unload one loaded version to free its memory (Environment.unloadVersionForMemory). */
   public unloadVersionForMemory(
      candidate: Pick<
         UnloadCandidate,
         "environmentName" | "packageName" | "versionId"
      >,
   ): void {
      this.environments
         .get(candidate.environmentName)
         ?.unloadVersionForMemory(candidate.packageName, candidate.versionId);
   }

   /** Why initialization failed, or null when it did not (or has not yet). */
   public getInitError(): string | null {
      return this.initError;
   }

   /**
    * What `/status` reports under `loadErrors`, read from memory alone: every
    * configured environment or package that did not load, and every serving
    * package whose latest reload failed to compile (`stale: true`). Empty
    * when nothing failed. The strict readiness probe and check mode read it.
    */
   public getLoadProblems(): LoadError[] {
      const loadErrors: LoadError[] = [];
      for (const [environmentName, message] of this.failedEnvironments) {
         loadErrors.push({ environment: environmentName, message });
      }
      for (const [environmentName, environment] of this.environments) {
         loadErrors.push(...packageLoadProblems(environmentName, environment));
      }
      // A load error can quote a driver's text: never a storage URL in it
      // (the server's own file paths, which name no bucket, stay).
      return loadErrors.map((e) => ({
         ...e,
         ...(e.message !== undefined
            ? { message: redactSecrets(e.message) }
            : {}),
      }));
   }

   /**
    * What `/status`, `get_status` and the strict liveness probe all read as
    * `unrecoverable`, from memory alone: the connections, storage
    * destinations and package sandboxes of a live environment that no lookup
    * reopens until a restart ({@link unrecoverableEntries}).
    */
   public getUnrecoverable(): UnrecoverableEntry[] {
      return unrecoverableEntries(heldDownConnections(), this.environments);
   }

   /**
    * The local directory a configured package is published from, read from
    * the config as it is now, or undefined when the package is not in it or
    * its location is not a local path (git, GCS, S3, a zip URL). Check mode
    * compiles a failed package from here to report every model's errors.
    */
   public async configuredLocalSource(
      environmentName: string,
      packageName: string,
   ): Promise<string | undefined> {
      let manifest: ProcessedPublisherConfig;
      try {
         manifest = await EnvironmentStore.reloadEnvironmentManifest(
            this.serverRootPath,
         );
      } catch {
         return undefined;
      }
      const location = manifest.environments
         .find((environment) => environment.name === environmentName)
         ?.packages.find((pkg) => pkg.name === packageName)?.location;
      if (location === undefined || !isLocalPath(location)) return undefined;
      try {
         return this.resolveLocalPath(location);
      } catch {
         return undefined;
      }
   }

   /**
    * The environment currently held in memory under `name`, or undefined.
    * Never loads, so it cannot bring back an environment that was removed.
    */
   public peekEnvironment(name: string): Environment | undefined {
      return this.environments.get(name);
   }

   public async getEnvironment(
      environmentName: EnvironmentName,
      reload: boolean = false,
   ): Promise<Environment> {
      await this.finishedInitialization;
      // The sink-side check (path_safety.ts); the brand says it already ran.
      assertSafePackageName(environmentName);

      const environment = this.environments.get(environmentName);
      // The built-in environment is not in the config to reload from: a
      // reload answers it as it is.
      if (
         environment !== undefined &&
         (!reload || isBuiltinEnvironment(environmentName))
      ) {
         return environment;
      }

      // A reload while one is in flight shares it: one config read, one
      // connection sync and one environment build for every caller.
      const inFlight = reload
         ? this.environmentReloads.get(environmentName)
         : undefined;
      if (inFlight) return inFlight;

      // Serialize so concurrent requests do not create the environment twice:
      // one mutex per name, created once, so every caller queues on it.
      let environmentMutex = this.environmentMutexes.get(environmentName);
      if (!environmentMutex) {
         environmentMutex = new Mutex();
         this.environmentMutexes.set(environmentName, environmentMutex);
      }
      const mutex = environmentMutex;
      const run = mutex.runExclusive(async () => {
         const existingEnvironment = this.environments.get(environmentName);
         if (existingEnvironment !== undefined && !reload) {
            return existingEnvironment;
         }

         const environmentManifest =
            await EnvironmentStore.reloadEnvironmentManifest(
               this.serverRootPath,
            );
         const environmentConfig = environmentManifest.environments.find(
            (e) => e.name === environmentName,
         );
         const environmentPath =
            existingEnvironment?.metadata.location ||
            environmentConfig?.packages[0]?.location;
         if (!environmentPath) {
            throw new EnvironmentNotFoundError(
               `Environment "${environmentName}" could not be resolved to a path.`,
               {
                  environmentName,
                  // The loaded set, which is what list_packages shows.
                  availableEnvironments: Array.from(
                     this.environments.keys(),
                  ).sort(),
               },
            );
         }
         return await this.addEnvironment(
            {
               name: environmentName,
               resource: environmentResource(environmentName),
               connections: environmentConfig?.connections || [],
               // Only asserted when the config declares destinations: an empty
               // list reads as "clear them", wiping API-registered ones on reload.
               ...(environmentConfig?.storageDestinations?.length
                  ? {
                       storageDestinations:
                          environmentConfig.storageDestinations,
                    }
                  : {}),
            },
            false,
            // The config's list (empty for an environment created over the
            // API) is not a request to delete stored connections.
            {
               connectionsAreFallback: true,
               // A read: a connection row that does not save is logged and
               // counted, not answered with a 500 the caller cannot act on.
               syncPath: reload ? "reload" : "load",
            },
         );
      });
      if (reload) this.environmentReloads.set(environmentName, run);
      const settled = () => {
         if (this.environmentReloads.get(environmentName) === run) {
            this.environmentReloads.delete(environmentName);
         }
         // Dropped once nobody holds or waits on it, so a name that never
         // resolves leaves nothing behind. A later caller makes a new one,
         // which no caller of this one can be holding.
         if (
            !mutex.isLocked() &&
            this.environmentMutexes.get(environmentName) === mutex
         ) {
            this.environmentMutexes.delete(environmentName);
         }
      };
      run.then(settled, settled);
      return run;
   }

   /**
    * `storageDestinationsAreFallback` marks the payload's destinations as a best
    * guess, so the database sync must not prune against them. It is a parameter
    * because this method syncs before it returns.
    *
    * `syncPath` decides how a connection row that did not save is surfaced
    * (see {@link addEnvironmentToDatabase}). It defaults from
    * `skipInitialization`, which only the boot paths (the config load and the
    * database restore) set: `boot` there, where the environment must still
    * load, and `request`, a failed request, otherwise. A read that loads or
    * reloads from config passes its own.
    */
   public addEnvironment(
      ...args: Parameters<EnvironmentStore["addEnvironmentUncounted"]>
   ): ReturnType<EnvironmentStore["addEnvironmentUncounted"]> {
      // Counted for the memory governor: its packages download and load
      // before the environment joins the map packageLoadsInFlight reads.
      return trackBackgroundWork(() => this.addEnvironmentUncounted(...args));
   }

   /** {@link addEnvironment}'s body. */
   private async addEnvironmentUncounted(
      environment: ApiEnvironment,
      skipInitialization: boolean = false,
      {
         storageDestinationsAreFallback = false,
         // The same for connections: the sync must not prune stored rows
         // against the payload's list.
         connectionsAreFallback = false,
         // The config's packages are published as versions once the
         // environment exists (see addConfiguredEnvironment), not loaded here.
         configuredPackagesPublished = false,
         syncPath = (skipInitialization
            ? "boot"
            : "request") as EnvironmentSyncPath,
      } = {},
   ) {
      if (!skipInitialization) {
         await this.finishedInitialization;
      }
      if (!skipInitialization) {
         await refuseBuiltinEnvironment(
            this,
            environment.name,
            "creating or changing it",
         );
      }
      if (!skipInitialization && this.publisherConfigIsFrozen) {
         throw new FrozenConfigError();
      }
      validateEnvironmentConnectionSqlFields(environment, {
         request: syncPath === "request",
      });
      assertSafePackageName(environment.name);
      const environmentName = environment.name;
      for (const _package of environment.packages || []) {
         assertSafePackageName(_package.name);
      }
      const existingEnvironment = this.environments.get(environmentName);
      if (!existingEnvironment && syncPath === "request") {
         // Refused on a create only: a configured pair that loads today keeps
         // loading, with a warning (getProcessedPublisherConfig).
         assertNoCaseVariantEnvironment(environmentName, [
            ...this.environments.keys(),
            ...this.failedEnvironments.keys(),
         ]);
         // A `logs` created while the store is off would otherwise land in
         // the directory an earlier boot marked as the built-in's, and the
         // next boot would skip it as the server's own row.
         if (takesBuiltinName(environmentName)) {
            const directory = safeJoinUnderRoot(
               this.serverRootPath,
               PUBLISHER_DATA_DIR,
               environmentName,
            );
            if ((await builtinDirectoryOwner(directory)) === "builtin") {
               await this.releaseBuiltinRow(directory);
            }
         }
      }
      if (existingEnvironment) {
         const updatedEnvironment =
            await existingEnvironment.update(environment);
         this.environments.set(environmentName, updatedEnvironment);
         if (storageDestinationsAreFallback) {
            updatedEnvironment.markStorageDestinationsUnknown();
         }
         if (connectionsAreFallback) {
            updatedEnvironment.markConnectionsUnknown();
         }
         await this.addEnvironmentToDatabase(updatedEnvironment, {
            syncPath,
         });
         return updatedEnvironment;
      }
      const environmentManifest =
         await EnvironmentStore.reloadEnvironmentManifest(this.serverRootPath);
      const environmentConfig = environmentManifest.environments.find(
         (e) => e.name === environmentName,
      );
      const hasPackages =
         (environment?.packages && environment.packages.length > 0) ||
         (!configuredPackagesPublished &&
            environmentConfig?.packages &&
            environmentConfig.packages.length > 0);
      let absoluteEnvironmentPath: string;
      let mountErrors: ReadonlyMap<string, string> = new Map();
      if (hasPackages) {
         const packagesToProcess =
            environment?.packages || environmentConfig?.packages || [];
         const loaded = await this.loadEnvironmentIntoDisk(
            environmentName,
            packagesToProcess,
         );
         absoluteEnvironmentPath = loaded.path;
         mountErrors = loaded.mountErrors;
      } else {
         absoluteEnvironmentPath = await this.scaffoldEnvironment(environment);
      }
      const newEnvironment = await Environment.create(
         environmentName,
         absoluteEnvironmentPath,
         environment.connections || [],
         environment.storageDestinations || [],
      );
      newEnvironment.setMemoryGovernor(this.memoryGovernor);
      this.attachHooks(newEnvironment, PACKAGE_HOOKS);

      if (!newEnvironment.metadata) newEnvironment.metadata = {};
      newEnvironment.metadata.location = absoluteEnvironmentPath;

      // Attach before registering the packages below: those packages are
      // configured but un-mounted, and this is the only record of why.
      for (const [packageName, message] of mountErrors) {
         newEnvironment.setPackageMountError(packageName, message);
      }

      // Its row and version rules before it is served: an environment in the
      // map with no version rules would take a publish from a location it
      // could only refuse. A metadata write that fails leaves it unmapped,
      // so a failed add registers nothing half-way.
      let row: { id: string };
      try {
         row = await this.bindEnvironmentRow(newEnvironment);
      } catch (error) {
         // Never served: release its connections and DuckDB handle.
         await newEnvironment.closeAllConnections().catch((closeError) =>
            logger.warn("Could not close an environment whose add failed", {
               environmentName,
               error: closeError,
            }),
         );
         throw error;
      }
      this.environments.set(environmentName, newEnvironment);
      // It loaded, so any earlier failure for this name is stale.
      this.failedEnvironments.delete(environmentName);

      environment?.packages?.forEach((_package) => {
         if (_package.name) {
            newEnvironment.registerConfiguredPackage(_package.name);
         }
      });

      if (storageDestinationsAreFallback) {
         newEnvironment.markStorageDestinationsUnknown();
      }
      if (connectionsAreFallback) {
         newEnvironment.markConnectionsUnknown();
      }
      await this.addEnvironmentToDatabase(newEnvironment, {
         syncPath,
         row,
      });

      return newEnvironment;
   }

   /**
    * Update the environment `environmentName` (the one the request's URL
    * names) from `payload`. A payload naming another environment is refused
    * before anything else, so an update never reaches an environment its URL
    * does not name.
    */
   public async updateEnvironment(
      environmentName: string,
      payload: ApiEnvironment,
   ) {
      assertSafePackageName(environmentName);
      assertBodyNamesPath("environment", environmentName, payload);
      const environment: ApiEnvironment = { ...payload, name: environmentName };
      await refuseBuiltinEnvironment(this, environmentName, "updating it");
      if (this.publisherConfigIsFrozen) {
         throw new FrozenConfigError();
      }
      validateEnvironmentAzureUrls(environment);
      validateEnvironmentConnectionSqlFields(environment, { request: true });
      for (const _package of environment.packages || []) {
         assertSafePackageName(_package.name);
      }
      const existingEnvironment = this.environments.get(environmentName);
      if (!existingEnvironment) {
         throw new EnvironmentNotFoundError(
            `Environment ${environmentName} not found`,
         );
      }
      const updatedEnvironment = await existingEnvironment.update(environment);
      this.environments.set(environmentName, updatedEnvironment);
      await this.addEnvironmentToDatabase(updatedEnvironment);
      return updatedEnvironment;
   }

   public async deleteEnvironment(
      environmentName: string,
   ): Promise<Environment | undefined> {
      await refuseBuiltinEnvironment(this, environmentName, "deleting it");
      if (this.publisherConfigIsFrozen) {
         throw new FrozenConfigError();
      }
      // Its packages' rows go with it, and the reclaimer, which a simulating
      // server skips, would own their tables.
      refuseUnderSimulation("deleting an environment");
      assertSafePackageName(environmentName);
      const environment = this.environments.get(environmentName);
      if (!environment) {
         return;
      }

      const environmentPath = environment.metadata?.location;

      await environment.closeAllConnections();

      this.environments.delete(environmentName);
      await this.deleteEnvironmentFromDatabase(environmentName);
      if (environmentPath) {
         try {
            await fs.promises.rm(environmentPath, {
               recursive: true,
               force: true,
            });
            logger.info(`Deleted environment directory: ${environmentPath}`);
         } catch (err) {
            logger.error("Error removing environment directory", {
               error: err,
            });
         }
      }

      return environment;
   }

   public static async reloadEnvironmentManifest(
      serverRootPath: string,
   ): Promise<ProcessedPublisherConfig> {
      try {
         return getProcessedPublisherConfig(serverRootPath);
      } catch (error) {
         if ((error as NodeJS.ErrnoException).code !== "ENOENT") {
            // A config Publisher cannot honour (malformed JSON, a rejected
            // shape, an unset `${VAR}`) is raised, not absorbed into an empty
            // manifest, which would boot "serving" with nothing and no
            // loadErrors entry to say why. At boot it becomes
            // PUBLISHER_INIT_FAILED; a serving server is affected only on an
            // explicit reload, which answers with the reason.
            throw new PublisherConfigError(PUBLISHER_CONFIG_NAME, error);
         } else {
            // No publisher.config.json: one environment per directory.
            try {
               const entries = await fs.promises.readdir(serverRootPath, {
                  withFileTypes: true,
               });
               const environments: ProcessedEnvironment[] = [];
               for (const entry of entries) {
                  if (entry.isDirectory()) {
                     environments.push({
                        name: entry.name,
                        packages: [
                           {
                              name: entry.name,
                              location: `./${entry.name}` as const,
                           },
                        ],
                        connections: [],
                        storageDestinations: [],
                     });
                  }
               }
               return { environments };
            } catch (lsError) {
               // An Error's fields are not enumerable; `{ error }` logs {}.
               logger.error(`Error listing directories in ${serverRootPath}`, {
                  error:
                     lsError instanceof Error
                        ? lsError.message
                        : String(lsError),
               });
               return { environments: [] };
            }
         }
      }
   }

   private async scaffoldEnvironment(environment: ApiEnvironment) {
      assertSafePackageName(environment.name);
      const environmentName = environment.name;
      const absoluteEnvironmentPath = safeJoinUnderRoot(
         this.serverRootPath,
         PUBLISHER_DATA_DIR,
         environmentName,
      );
      await fs.promises.mkdir(absoluteEnvironmentPath, { recursive: true });
      if (environment.readme) {
         const readmePath = safeJoinUnderRoot(
            absoluteEnvironmentPath,
            "README.md",
         );
         try {
            await fs.promises.writeFile(readmePath, environment.readme);
         } catch (error) {
            throw withFilesystemPath(error, readmePath);
         }
      }
      return absoluteEnvironmentPath;
   }

   /**
    * Absolute on-disk path for a local package `location` (including one
    * POSTed at runtime), anchored at the active config's directory, else the
    * server root.
    */
   private resolveLocalPath(location: string): string {
      return resolvePackageLocation(
         location,
         getPublisherConfigDir(this.serverRootPath) ?? this.serverRootPath,
      );
   }

   /**
    * Isolate a location failure to the packages it affects instead of
    * aborting the environment: each one named here is left un-mounted and
    * reported in /status loadErrors, while siblings serve.
    *
    * The message is kept because the later lazy-load error ("Package manifest
    * ... does not exist.") would point at publisher_data/ instead of the bad
    * location. Redacted because it reaches an HTTP response body.
    */
   private recordMountFailure(
      error: unknown,
      location: string,
      packageNames: string[],
      mountErrors: Map<string, string>,
   ): void {
      logger.error(
         `Failed to download or mount location "${redactLocation(location)}"`,
         extractErrorDataFromError(error),
      );
      const message = redactSecrets(
         messageWithFilesystemCause(error),
         "operator",
      );
      for (const packageName of packageNames) {
         mountErrors.set(packageName, message);
      }
   }

   /**
    * Mount an environment's packages, each at `<targetRoot>/<name>`:
    * `targetRoot` is the environment's own folder when its packages are served
    * from where they are mounted, or a staging folder they are published from
    * (publishConfiguredPackages).
    */
   private async loadEnvironmentIntoDisk(
      environmentName: string,
      packages: ApiEnvironment["packages"],
      targetRoot?: string,
   ) {
      assertSafePackageName(environmentName);
      const absoluteTargetPath =
         targetRoot ??
         safeJoinUnderRoot(
            this.serverRootPath,
            PUBLISHER_DATA_DIR,
            environmentName,
         );
      const mountErrors = new Map<string, string>();

      await fs.promises.mkdir(absoluteTargetPath, { recursive: true });

      if (!packages || packages.length === 0) {
         throw new PackageNotFoundError(
            `No packages found for environment ${environmentName}`,
         );
      }

      // Grouped by location so each is downloaded once.
      const locationGroups = new Map<
         string,
         Array<{ name: string; location: string }>
      >();

      for (const _package of packages) {
         if (!_package.name) {
            throw new PackageNotFoundError(`Package has no name specified`);
         }

         if (!_package.location) {
            throw new PackageNotFoundError(
               `Package ${_package.name} has no location specified`,
            );
         }

         // GitHub locations group by repository and ref, in HTTPS form, so
         // packages at one ref share a clone and different refs do not.
         let locationKey = _package.location;
         if (isGitHubURL(_package.location)) {
            try {
               assertNoGitHubQuery(_package.location);
            } catch (error) {
               // Refused before grouping, so it fails this package alone and joins no clone.
               this.recordMountFailure(
                  error,
                  _package.location,
                  [_package.name],
                  mountErrors,
               );
               continue;
            }
            const githubInfo = parseGitHubUrl(_package.location);
            if (githubInfo) {
               const ref = gitHubTreeRef(_package.location);
               locationKey = `https://github.com/${githubInfo.owner}/${githubInfo.repoName}${ref ? `/tree/${ref}` : ""}`;
            }
         }

         if (!locationGroups.has(locationKey)) {
            locationGroups.set(locationKey, []);
         }
         locationGroups.get(locationKey)!.push({
            name: _package.name,
            location: _package.location,
         });
      }

      // Refused packages joined no group, so they are not in the count.
      const totalPackages = [...locationGroups.values()].reduce(
         (sum, group) => sum + group.length,
         0,
      );
      let mountedCount = 0;
      for (const [groupedLocation, packagesForLocation] of locationGroups) {
         // A short hash keeps paths under Windows MAX_PATH.
         const locationHash = crypto
            .createHash("sha256")
            .update(groupedLocation)
            .digest("hex")
            .substring(0, 16);
         const tempDownloadPath = safeJoinUnderRoot(
            absoluteTargetPath,
            `.temp_${locationHash}`,
         );
         await fs.promises.mkdir(tempDownloadPath, { recursive: true });
         logger.info(`Created temporary directory: ${tempDownloadPath}`);
         // Two failure scopes: a failed download loses every package at this
         // location, while a failed extract must not strand its siblings.
         let downloaded = true;
         try {
            await this.downloadOrMountLocation(
               groupedLocation,
               tempDownloadPath,
               environmentName,
               "shared",
               packagesForLocation.map((p) => p.name),
            );
         } catch (error) {
            downloaded = false;
            this.recordMountFailure(
               error,
               groupedLocation,
               packagesForLocation.map((p) => p.name),
               mountErrors,
            );
         }
         for (const _package of downloaded ? packagesForLocation : []) {
            // Declared out here so the catch cleans up exactly this path.
            // Never re-derive it from the name there: a package called "."
            // would hand the cleanup the whole environment directory.
            let absolutePackagePath: string | undefined;
            try {
               const packageDir = _package.name;
               assertSafePackageName(packageDir);
               absolutePackagePath = safeJoinUnderRoot(
                  absoluteTargetPath,
                  packageDir,
               );
               const isLocalArchive =
                  isLocalPath(_package.location) &&
                  _package.location.endsWith(".zip");
               let sourcePath: string;
               if (isGitHubURL(_package.location)) {
                  const githubInfo = parseGitHubUrl(_package.location);
                  if (githubInfo && githubInfo.packagePath) {
                     // The subdirectory after /tree/<branch>/.
                     const subPathMatch =
                        _package.location.match(/\/tree\/[^/]+\/(.+)$/);
                     if (subPathMatch) {
                        sourcePath = safeJoinUnderRoot(
                           tempDownloadPath,
                           subPathMatch[1],
                        );
                     } else {
                        // The repo itself is the package.
                        sourcePath = tempDownloadPath;
                     }
                  } else {
                     sourcePath = tempDownloadPath;
                  }
               } else {
                  if (isLocalArchive) {
                     // The archive was extracted into the download dir.
                     sourcePath = tempDownloadPath;
                  } else if (isLocalPath(_package.location)) {
                     // Resolved as in `downloadOrMountLocation`, so a relative
                     // location can reach the in-place mount branch.
                     sourcePath = this.resolveLocalPath(_package.location);
                  } else {
                     sourcePath = safeJoinUnderRoot(
                        tempDownloadPath,
                        groupedLocation,
                     );
                  }
               }

               const sourceExists = await fs.promises
                  .access(sourcePath)
                  .then(() => true)
                  .catch(() => false);

               if (sourceExists) {
                  // Watch mode links a local-dir package in place so source
                  // edits live-reload. Not an archive: its extracted copy is
                  // removed after this loop.
                  const isInPlace =
                     this.inPlaceEnvs.has(environmentName) &&
                     isLocalPath(_package.location) &&
                     !isLocalArchive;
                  if (isInPlace) {
                     await clearMountTarget(absolutePackagePath);
                     const absoluteSourcePath = path.resolve(sourcePath);
                     // On Windows a "dir" symlink needs elevation and a
                     // junction does not; chokidar watches through both.
                     const linkType =
                        process.platform === "win32" ? "junction" : "dir";
                     try {
                        await fs.promises.symlink(
                           absoluteSourcePath,
                           absolutePackagePath,
                           linkType,
                        );
                        logger.info(
                           `In-place mount (watch mode): linked package "${packageDir}" -> "${absoluteSourcePath}" (${++mountedCount}/${totalPackages})`,
                        );
                     } catch (linkError) {
                        // Degrade to a copy (e.g. locked-down Windows denying
                        // even junctions): it serves, without live reload.
                        const code =
                           (linkError as NodeJS.ErrnoException)?.code ??
                           String(linkError);
                        logger.warn(
                           `In-place mount failed for package "${packageDir}" (${code}); falling back to a copy. Source-edit live reload is disabled for this package.`,
                        );
                        await clearMountTarget(absolutePackagePath);
                        await fs.promises.mkdir(absolutePackagePath, {
                           recursive: true,
                        });
                        await fs.promises.cp(sourcePath, absolutePackagePath, {
                           recursive: true,
                           // A relative link stays relative, so an in-package link still
                           // leads inside the copy rather than back into the source.
                           verbatimSymlinks: true,
                        });
                        logger.info(
                           `Copied package "${packageDir}" (${++mountedCount}/${totalPackages})`,
                        );
                     }
                  } else {
                     if (
                        this.inPlaceEnvs.has(environmentName) &&
                        !isLocalPath(_package.location)
                     ) {
                        logger.warn(
                           `Watch mode: package "${packageDir}" has remote location "${redactLocation(_package.location)}" — falling back to copy. Source-edit live reload won't work for this package; clone the source locally and use a local-dir location to enable it.`,
                        );
                     } else if (
                        this.inPlaceEnvs.has(environmentName) &&
                        isLocalArchive
                     ) {
                        logger.warn(
                           `Watch mode: package "${packageDir}" is an archive "${redactLocation(_package.location)}" — extracted and copied. Source-edit live reload won't work for this package; use an unpacked local-dir location to enable it.`,
                        );
                     }
                     // Clear a stale target first (e.g. a symlink from a prior
                     // --watch-env run), or fs.cp throws onto it.
                     await clearMountTarget(absolutePackagePath);
                     await fs.promises.mkdir(absolutePackagePath, {
                        recursive: true,
                     });
                     await fs.promises.cp(sourcePath, absolutePackagePath, {
                        recursive: true,
                        // A relative link stays relative, so an in-package link still
                        // leads inside the copy rather than back into the source.
                        verbatimSymlinks: true,
                     });
                     logger.info(
                        `Extracted package "${packageDir}" from ${groupedLocation.startsWith("https://github.com/") && _package.location.includes("/tree/") ? "GitHub subdirectory" : "shared download"} (${++mountedCount}/${totalPackages})`,
                     );
                  }
               } else {
                  // No source subdirectory: the whole download is the package.
                  await clearMountTarget(absolutePackagePath);
                  await fs.promises.mkdir(absolutePackagePath, {
                     recursive: true,
                  });
                  await fs.promises.cp(tempDownloadPath, absolutePackagePath, {
                     recursive: true,
                     // A relative link stays relative, so an in-package link still
                     // leads inside the copy rather than back into the source.
                     verbatimSymlinks: true,
                  });
                  logger.info(
                     `Copied entire download as package "${packageDir}" (${++mountedCount}/${totalPackages})`,
                  );
               }
            } catch (error) {
               this.recordMountFailure(
                  error,
                  groupedLocation,
                  [_package.name],
                  mountErrors,
               );
               // Leave nothing behind: a partial copy can hold the manifest
               // but not the data, load cleanly, clear the error just
               // recorded, and serve incomplete content.
               if (absolutePackagePath) {
                  await clearMountTarget(absolutePackagePath);
               }
            }
         }
         try {
            await fs.promises.rm(tempDownloadPath, {
               recursive: true,
               force: true,
            });
         } catch (error) {
            logger.warn(
               `Failed to clean up temporary download directory "${tempDownloadPath}"`,
               {
                  error,
               },
            );
         }
      }

      return { path: absoluteTargetPath, mountErrors };
   }

   private async downloadOrMountLocation(
      location: string,
      targetPath: string,
      environmentName: string,
      packageName: string,
      packageNames?: string[],
   ) {
      const selected = this.packageSources.forConfiguredLocation(
         location,
         targetPath,
      );
      if (!selected) {
         const named = redactLocation(location);
         const errorMsg = `Invalid package path: "${named}". Must be an absolute mounted path or a GCS/S3/GitHub URI.`;
         logger.error(errorMsg, { environmentName, location: named });
         throw new PackageNotFoundError(errorMsg);
      }
      try {
         logger.info(selected.starting);
         await selected.source.fetch(selected.location, targetPath, {
            environmentName,
            packageName,
            progress: { environmentName, packageNames },
         });
      } catch (error) {
         const errorData = extractErrorDataFromError(error);
         logger.error(
            `Failed to ${selected.action} "${selected.subject}"`,
            errorData,
         );
         // A location that failed to fetch keeps its own class: not found
         // means the environment does not hold the package, never this.
         if (
            error instanceof PackageFetchFailedError ||
            error instanceof PackageArchiveInvalidError ||
            error instanceof PayloadTooLargeError ||
            (error instanceof PackageVersionError &&
               error.reason === "INVALID_REQUEST")
         ) {
            throw error;
         }
         // A local location is a path on this server: the answer names the
         // package instead. A remote one (a URL) is the caller's own text.
         throw new PackageNotFoundError(
            selected.source === this.packageSources.local
               ? `Failed to ${selected.action} for package "${packageName}"`
               : `Failed to ${selected.action}: ${selected.subject}`,
            { cause: error },
         );
      }
   }
}

/** `repository`'s version contract store, when it keeps one. */
function versionContractStoreOf(
   repository: Partial<VersionContractStore>,
): VersionContractStore | undefined {
   return repository.getVersionContract &&
      repository.putCapturedVersionContract &&
      repository.setVersionContractLocation &&
      repository.deleteVersionContract
      ? (repository as VersionContractStore)
      : undefined;
}
