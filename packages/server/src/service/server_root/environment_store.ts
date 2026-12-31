// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { observeRefusedHandles } from "../inputs/inputs_metrics";
import {
   configuredOnThisBoot,
   findRowlessPackageFolders,
   findCommittingPlacements,
   RecoveryUnsettledError,
   rowsAreAuthoritative,
   StoreRowsMissingError,
   storeRowsMissingRefusal,
   type UnsettledLeftover,
} from "./store_rows_missing";
import type {
   VersionBindingStore,
   VersionContractStore,
} from "../../storage/DatabaseInterface";
import {
   enterLoadPhase,
   packageLoadSignal,
   throwIfLoadAborted,
} from "../sessions/package_load_deadline";
import {
   codesOfLines,
   joinLoadMessages,
} from "../core/annotations/annotation_reader";
import { initFailedLine, redactLocation, redactSecrets } from "../../redaction";
import { localPackageFingerprint } from "../package/configured_publish_retry";
import crypto from "crypto";
import * as fs from "fs";
import * as path from "path";
import { components } from "../../api";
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
} from "../../config";
import { settings } from "../../settings";
import {
   API_PREFIX,
   PUBLISHER_CONFIG_NAME,
   PUBLISHER_DATA_DIR,
} from "../../constants";
import {
   BadRequestError,
   ConnectionSaveError,
   type DestinationInUseError,
   EnvironmentNotFoundError,
   FrozenConfigError,
   internalErrorToHttpError,
   messageWithFilesystemCause,
   PackageArchiveInvalidError,
   PackageFetchFailedError,
   PackageNotFoundError,
   PackageVersionError,
   PayloadTooLargeError,
   PublisherConfigError,
   withFilesystemPath,
   PackageLoadTimeoutError,
} from "../../errors";
import { startEnded } from "../../starting";
import { getOperationalState, markNotReady, markReady } from "./health";
import { errorCodeOf } from "../../error_code";
import { withCompileReason } from "../../model_compiles";
import { formatDuration, logger } from "../../logger";
import { lazyCounter } from "../../telemetry";
import {
   assertBodyNamesPath,
   assertNoCaseVariantEnvironment,
   assertSafePackageName,
   caseVariantOf,
   caseVariantPairOf,
   safeJoinUnderRoot,
} from "../../path_safety";
import {
   type EnvironmentRecord as DbEnvironment,
   type PackageListRecord,
   type ResourceRepository,
} from "../../storage/DatabaseInterface";
import {
   isRemoteCatalogFailure,
   StorageConfig,
   StorageManager,
} from "../../storage/StorageManager";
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
} from "../../storage/unusable_store";
import type { TransactionQueries } from "../../storage/duckdb/DuckDBConnection";
import {
   storageDestinationRoot,
   validateConnectionSqlFields,
   validateReservedAttachNames,
} from "../connections/connection_config";
import {
   type HeldDownConnection,
   heldDownConnections,
} from "../duckdb/duckdb_instance_sharing";
import { deleteUnconfiguredRetrievalRows } from "../../storage/duckdb/schema";
import {
   extractErrorDataFromError,
   validateAzureUrl,
} from "../connections/db_utils";
import { isTransientDatabaseError } from "../../transient_database_errors";
import { errMessage } from "../../utils";
import {
   Environment,
   refuseReadme,
   STAGING_DIR_NAME,
   type PackageListingOptions,
   type EnvironmentUpdate,
   type VersionHolder,
} from "../environment/environment";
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
} from "../logs/builtin_environment";
import { formatPublishRejections } from "../package/publish_checks";
import { getPackageLoadWorkerCount } from "../package/load/package_load_pool";
import { runBounded } from "../materialization/domain/bounded_pool";
import type { TransientFailure } from "../package/transient_retry";
import type { Package } from "../package/package";
import { EnvironmentRegistry, environmentLockKeyOf } from "./environment_node";
import { environmentResource } from "../core/api_resource";
import { type EnvironmentName, parseEnvironmentName } from "../core/identity";
import { refuseUnderSimulation } from "../core/simulation";
import {
   flushPackageTree,
   PENDING_PLACEMENTS_DIR,
   VersionStore,
} from "../versions/version_store";
import {
   makeDirectoryDurably,
   syncDirectory,
   writeFileDurably,
} from "../core/durable_file";
import {
   keptTablesResolverFor,
   runStoreBindingResolverFor,
} from "../materialization";
import { trackBackgroundWork } from "../core/background_work";
import type { PackageMemoryGovernor } from "../package/package_memory_governor";
import type { ResourceSampler } from "./resource_sampler";
import { SERVER_VERSION } from "../../version";
import { PROCESS_BOOT_ID } from "../../boot_id";
import { destinationSessionsReady } from "../duckdb/destination_sessions";
import {
   duckDBMemoryOvercommit,
   warnIfDuckDBMemoryOvercommitted,
} from "../duckdb/duckdb_memory_budget";
import type {
   ConnectionAdmin,
   EnvironmentAdmin,
   EnvironmentPeek,
   LoadedEnvironmentsReader,
   MaterializationScheduleReader,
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
   type PackageFetched,
   type PackageSourceClients,
   gitHubTreeRef,
   parseGitHubUrl,
   resolvePackageLocation,
} from "../package_sources";
import { toPublicSync } from "../connections/connection_public_view";
import {
   refuseNestedSyncs,
   SyncService,
   type SyncPlan,
} from "../syncs/sync_service";
import { sessionBroker } from "../sessions/instance";
import {
   environmentKeyOf,
   type EnvironmentKey,
   packageKeyOf,
} from "../core/registry_keys";
import { sha256Hex, short } from "../address/digest";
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
 * - A package that is served with no version and could not read a table: as
 *   one that did not load where none of its files answers, else `stale`.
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
      | "getUnreadTables"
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
   for (const unread of environment.getUnreadTables()) {
      const { packageName, versionId, message, failedAt, serving, retry } =
         unread;
      const until =
         retry && !retry.exhausted
            ? "while it is tried again"
            : "until the package is reloaded";
      add(
         packageName,
         {
            message:
               unread.secret === true || unread.awaitsCapture
                  ? message
                  : `A table or a SQL text that the package reads could not be read, so the files that read it are refused ${until}: ${message}`,
            failedAt,
            ...(retry ? transientFields(retry) : {}),
            ...(unread.awaitsCapture?.transient ? { transient: true } : {}),
         },
         versionId,
         serving,
      );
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

/** A connection or destination list entry as its row stores it. */
function namedSettingsOf(list: ApiConnection[]) {
   return list.map((entry) => ({
      name: entry.name as string,
      type: entry.type as string,
      config: entry as Record<string, unknown>,
   }));
}

/** The lists `change` carries, as the store takes them. */
function storedListsOf(change: EnvironmentUpdate) {
   return {
      ...(change.connections
         ? { connections: namedSettingsOf(change.connections) }
         : {}),
      ...(change.storageDestinations
         ? { storageDestinations: namedSettingsOf(change.storageDestinations) }
         : {}),
   };
}

/**
 * What triggered an environment's sync to the database: a `request` that
 * changed it (create, PATCH), the `boot` load, or a read that loaded it
 * (`load`) or reloaded it (`reload`) from config. Only a `request` fails when
 * a connection row does not save (see writeEnvironmentRows).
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

/** Refuses a dry run whose body carries `syncs`: nothing here checks them, and to ignore them would call the write checked. */
function refuseSyncsOnDryRun(environment: ApiEnvironment): void {
   refuseNestedSyncs("Connection", environment.connections);
   refuseNestedSyncs("Storage destination", environment.storageDestinations);
   if (environment.syncs !== undefined) {
      throw new BadRequestError(
         "A dry run does not check `syncs`: send the dry run without them.",
      );
   }
}

/** What a create refuses of its packages before it installs any: none, or one with no name, or no location or one that is not text. Answers the list. */
function refusePackageList(
   environmentName: string,
   packages: ApiEnvironment["packages"],
): Array<
   NonNullable<ApiEnvironment["packages"]>[number] & {
      name: string;
      location: string;
   }
> {
   if (!packages || packages.length === 0) {
      throw new BadRequestError(
         `No packages found for environment ${environmentName}`,
      );
   }
   for (const _package of packages) {
      if (!_package.name) {
         throw new BadRequestError(`Package has no name specified`);
      }
      if (!_package.location) {
         throw new BadRequestError(
            `Package ${_package.name} has no location specified`,
         );
      }
      if (typeof _package.location !== "string") {
         throw new BadRequestError(
            `Package ${_package.name} has a location that is not a string`,
         );
      }
   }
   return packages as ReturnType<typeof refusePackageList>;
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

// Clear a prior mount target before placing a copy there. A link (an older
// release's watch-mode mount) is unlinked, never rm'd recursively, which could
// traverse into and damage the linked source.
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

/**
 * Under `publisher_data/`: an API environment's packages while its row is
 * written (`<env>-<uuid>`). Dot-named, so the boot's check for lost rows
 * never reads it (#2345); settled at boot (settleCreatingEnvironments).
 */
const CREATING_DIR_NAME = ".creating";
/**
 * Under `publisher_data/`: an environment a delete moved aside before its
 * row went (`<env>-<uuid>`). Dot-named, so the boot's check never reads it;
 * settled at boot (settleDeletedEnvironments).
 */
const DELETING_DIR_NAME = ".deleting";
/** In a `.deleting/` entry: written once the delete's row is gone. */
const DELETE_COMMITTED = ".delete-committed";

/** Remove a dot-named folder this store set aside; a failure is logged. */
async function removeSetAside(dir: string): Promise<void> {
   await fs.promises
      .rm(dir, { recursive: true, force: true })
      .catch((error) =>
         logger.warn(`Could not remove ${dir}`, { code: errorCodeOf(error) }),
      );
}

/**
 * Move each package `staged` holds into `environmentPath`, replacing an
 * entry of the same name as a mount does, then remove `staged`. Its own
 * dot-named leftovers (a download folder) are not moved.
 */
async function moveStagedPackages(
   staged: string,
   environmentPath: string,
   /** Leave an entry already in the environment, rather than replace it. */
   options: { keepExisting?: boolean } = {},
): Promise<{ moved: string[]; blocked: string[] }> {
   const moved: string[] = [];
   const blocked: string[] = [];
   for (const entry of await fs.promises.readdir(staged)) {
      if (entry.startsWith(".")) continue;
      const target = safeJoinUnderRoot(environmentPath, entry);
      if (options.keepExisting) {
         const present = await fs.promises
            .lstat(target)
            .then(() => true)
            .catch(() => false);
         if (present) {
            blocked.push(entry);
            continue;
         }
      }
      await clearMountTarget(target);
      await fs.promises.rename(safeJoinUnderRoot(staged, entry), target);
      moved.push(entry);
   }
   // On disk before the caller removes the stage and its record.
   if (moved.length > 0) await syncDirectory(environmentPath);
   return { moved, blocked };
}

/**
 * In a `.creating/<env>-<uuid>/` stage: the create's record, written just
 * before its row, naming the packages it staged. Its presence says the row
 * may have committed; the boot registers from it every package it names
 * that is in place, whether the boot moved it or the create did. Removed
 * with the stage once the package rows are written (#2345).
 */
const CREATE_RECORD = ".create.json";

/** A create's record: see {@link CREATE_RECORD}. */
interface CreateRecord {
   /** The create's own id, the stage's `<uuid>`. */
   createId: string;
   /** The id of the environment row this create writes, or binds to. */
   environmentId: string;
   packages: string[];
}

/** Write a create's record into its stage, whole or not at all. */
async function writeCreateRecord(
   staged: string,
   environmentId: string,
): Promise<void> {
   const packages = (await fs.promises.readdir(staged)).filter(
      (entry) => !entry.startsWith("."),
   );
   const record: CreateRecord = {
      createId: path.basename(staged).slice(-36),
      environmentId,
      packages,
   };
   // On disk, with the folders that hold it, before the row's transaction:
   // a boot that found the row and no record could not tell this create's
   // stage from another's.
   await syncDirectory(path.dirname(path.dirname(staged)));
   await syncDirectory(path.dirname(staged));
   await writeFileDurably(
      safeJoinUnderRoot(staged, CREATE_RECORD),
      JSON.stringify(record),
   );
}

/**
 * A stage's create record: `null` when there is none (the create never
 * reached its row), or `undefined` when it cannot be read or is not the
 * record of the create whose stage it is in.
 */
async function readCreateRecord(
   staged: string,
): Promise<CreateRecord | null | undefined> {
   let text: string;
   try {
      text = await fs.promises.readFile(
         safeJoinUnderRoot(staged, CREATE_RECORD),
         "utf8",
      );
   } catch (error) {
      return (error as NodeJS.ErrnoException).code === "ENOENT"
         ? null
         : undefined;
   }
   try {
      const record = JSON.parse(text) as Partial<CreateRecord>;
      return typeof record.createId === "string" &&
         record.createId === path.basename(staged).slice(-36) &&
         typeof record.environmentId === "string" &&
         Array.isArray(record.packages) &&
         record.packages.every((p) => typeof p === "string")
         ? (record as CreateRecord)
         : undefined;
   } catch {
      return undefined;
   }
}

/** Whether a create's stage holds no package: only its own dot-named files. */
async function stageHoldsNoPackage(stage: string): Promise<boolean> {
   const entries = await fs.promises.readdir(stage).catch(() => null);
   return entries !== null && entries.every((entry) => entry.startsWith("."));
}

/**
 * Whether the environment row of `rowId` is the one the create whose
 * `record` this is wrote (or bound): only then does the stage belong to that
 * environment. A later create of the same name has its own stage and row.
 */
function createOwnsRow(
   record: CreateRecord | null | undefined,
   rowId: string | undefined,
): boolean {
   return !!record && rowId !== undefined && record.environmentId === rowId;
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
   /**
    * A package delete, holding the package's locks, before it removes
    * anything: drops the tables its auto-runs built, and throws when any is
    * left, so the delete fails closed. Takes the Environment itself.
    */
   packageReclaim:
      | ((environment: Environment, packageName: string) => Promise<void>)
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
    * `latest` moved to `versionId`: one event for everything that follows a
    * package's `latest`, fanned out to each listener added with
    * {@link EnvironmentStore.addLatestMovedListener} (SD-F9(ii) stops the
    * shared-table builds of every other version; SD-E6's scheduler re-arms
    * the package-scoped schedule). A signal, called under the move's lock;
    * never waits for a run to settle.
    */
   latestMoved:
      | ((
           environmentName: string,
           packageName: string,
           versionId: string,
        ) => Promise<void>)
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
   packageReclaim: (env, hook) =>
      env.setPackageReclaimHook(hook && ((pkg) => hook(env, pkg))),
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
   latestMoved: (env, hook) =>
      env.setLatestMovedHook(
         hook &&
            ((packageName, versionId) =>
               hook(env.getEnvironmentName(), packageName, versionId)),
      ),
   owedReclaim: (env, hook) =>
      env.setOwedReclaimHook(
         hook &&
            ((packageName, versionId) => hook(env, packageName, versionId)),
      ),
};

/** Handed to every Environment when it is created. */
const PACKAGE_HOOKS = [
   "packageLoaded",
   "packageRetiring",
   "packageReclaim",
] as const;

/** Picked up when an Environment's version registry is bound. */
const VERSION_HOOKS = [
   "versionArchived",
   "versionDeleted",
   "latestMoved",
   "versionUnarchived",
   "owedReclaim",
] as const;

/**
 * Seams for tests: replace the metadata store, or the git, GCS, S3 or Azure client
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

/** See {@link EnvironmentStore.setStartWork}. */
type StartWork = (
   /** Those registered now, at each read. */
   environments: ReadonlyMap<EnvironmentKey, Environment>,
) => Promise<
   (
      progress: (now: NonNullable<ServerStatusBody["startup"]>) => void,
   ) => Promise<void>
>;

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
   /**
    * Whether the process reports what loaded and exits (check mode), so that a
    * failed publish is a load error at once and nothing is tried again.
    */
   public reportsOnce = false;

   public serverRootPath: string;
   /** The environment registry (§1.1), keyed as spelled (registry_keys.ts). */
   private environments: Map<EnvironmentKey, Environment> = new Map();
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
    * The store lost rows its package folders still name (a lost or torn
    * WAL, #2345), when that is why initialization failed. The composition
    * root (main_server.ts) exits on it, closing the store first.
    */
   public storeRowsMissing: StoreRowsMissingError | undefined;
   /**
    * An interrupted write left something the boot cannot settle safely
    * (#2345), when that is why initialization failed. The composition root
    * (main_server.ts) exits on it, closing the store first.
    */
   public recoveryUnsettled: RecoveryUnsettledError | undefined;
   /**
    * The boot's check for lost rows could not read the store: the crash
    * cleanup of folders no row names is skipped for this process.
    */
   private rowCheckFailed = false;

   /**
    * The store this boot could not use and did not recreate, when that is
    * why initialization failed.
    */
   public storeUnusable: StoreUnusableError | undefined;
   /**
    * The environments' lock nodes (SD-Q14), one per folded name: environment
    * names are unique without regard to case for locking, so `Sales` and
    * `sales` queue on one lock (SD-F8), though the registry keeps each as
    * spelled (SD-Q1). Every load, reload, create, update and delete of an
    * environment takes it (see {@link withEnvironmentLock}), so none of them
    * interleaves with another.
    */
   private readonly environmentNodes = new EnvironmentRegistry((key) =>
      [...this.environments.keys()].some(
         (name) => environmentLockKeyOf(name) === key,
      ),
   );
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
   /** The syncs of this store's environments. */
   public readonly syncs = new SyncService(() =>
      this.storageManager.getRepository(),
   );
   /** Brings a package location (git, GCS, S3, Azure, local, zip) to disk. */
   private packageSources: PackageSources;
   private memoryGovernor: PackageMemoryGovernor | null = null;
   private resourceSampler: ResourceSampler | null = null;
   /** The standalone scheduler, once one runs. */
   private scheduleReader: MaterializationScheduleReader | undefined;
   private hooks: EnvironmentHooks = {
      packageLoaded: null,
      packageRetiring: null,
      packageReclaim: null,
      versionArchived: null,
      versionDeleted: null,
      latestMoved: null,
      versionUnarchived: null,
      owedReclaim: null,
      packageDeleted: null,
      environmentDeleted: null,
   };

   /**
    * Environments (from `PUBLISHER_WATCH`) whose local-directory packages are
    * served from their source directories, where they are, so source edits
    * live-reload (Environment.setLiveRoot). Nothing is written under
    * `publisher_data/<env>/` for them. Elsewhere a package is a copy, which
    * keeps source and served package decoupled. Remote locations always
    * copy.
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
         this.settleInitialization(
            withCompileReason("startup", () => this.initialize()),
         );
      }
      return this.initialization;
   }

   /** Attach (or detach with `null`) the sampler behind `/status` `resourceUsage`. */
   public setResourceSampler(sampler: ResourceSampler | null): void {
      this.resourceSampler = sampler;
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

   /** What {@link addLatestMovedListener} added, in order. */
   private readonly latestMovedListeners: Array<
      (
         environmentName: string,
         packageName: string,
         versionId: string,
      ) => Promise<void> | void
   > = [];

   /**
    * Run `listener` each time a package's `latest` moves, after the ones
    * added before it: the one `latestMoved` event fans out to every
    * listener, so adding one never replaces another. Each is a signal: it
    * must not wait for runs to settle, and a listener that throws is logged
    * and does not stop the rest.
    */
   public addLatestMovedListener(
      listener: (
         environmentName: string,
         packageName: string,
         versionId: string,
      ) => Promise<void> | void,
   ): void {
      this.latestMovedListeners.push(listener);
      if (this.latestMovedListeners.length > 1) return;
      this.setHook(
         "latestMoved",
         async (environmentName, packageName, versionId) => {
            for (const each of this.latestMovedListeners) {
               try {
                  await each(environmentName, packageName, versionId);
               } catch (error) {
                  logger.warn("A listener on a move of latest failed", {
                     environmentName,
                     packageName,
                     code: errorCodeOf(error),
                  });
               }
            }
         },
      );
   }

   /**
    * Attach (or detach with `null`) the callback a package delete runs
    * before it removes anything, which drops the tables the package's
    * auto-runs built and throws, failing the delete, when any is left.
    */
   public setPackageReclaimHook(
      hook: EnvironmentHooks["packageReclaim"],
   ): void {
      this.setHook("packageReclaim", hook);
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
      gate: (
         environments: ReadonlyMap<EnvironmentKey, Environment>,
      ) => Promise<void>,
   ): void {
      this.readyGate = gate;
   }

   /**
    * The work on the versions that the rows hold. It is called when the store is
    * open, before an environment is registered or publishes from the config; what it
    * answers is awaited once they are registered and before the {@link setReadyGate}
    * gate, and what that reports is `startup` in `/status`. A throw fails
    * initialization. Set before {@link start}.
    */
   public setStartWork(work: StartWork): void {
      this.startWork = work;
   }

   private startWork: StartWork | null = null;

   /** What the environments answer `heldVersions` from. Set before {@link start}. */
   public setVersionHolder(holder: VersionHolder): void {
      this.versionHolder = holder;
   }

   private versionHolder: VersionHolder | undefined;
   /** Undefined before the versions are counted, and once the server is ready. */
   private startup: ServerStatusBody["startup"];

   private readyGate:
      | ((
           environments: ReadonlyMap<EnvironmentKey, Environment>,
        ) => Promise<void>)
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

   /** The package hooks, and the row a request's package change writes. */
   private attachPackageHooks(env: Environment): void {
      this.attachHooks(env, PACKAGE_HOOKS);
      env.setPackageRowHook((packageName) =>
         this.addPackageToDatabase(env.getEnvironmentName(), packageName),
      );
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
               // Only asserted when the file declares `syncs`; absent, the stored ones stay.
               syncs: environment.syncs,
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
    * once. The remote ones (GitHub, gs://, s3://, Azure) are mounted first, by the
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
         let gitRefs: ReadonlyMap<string, string> = new Map();
         if (remote.length > 0) {
            try {
               ({ mountErrors, gitRefs } = await this.loadEnvironmentIntoDisk(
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
         const publishOne = async (
            configured: (typeof packages)[number],
         ): Promise<void> => {
            const mountError = mountErrors.get(configured.name);
            if (mountError !== undefined) {
               environment.setPackageMountError(configured.name, mountError);
               return;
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
                        // Cloned with the others at this location, before
                        // the publish copies the package from the clone.
                        ...(gitRefs.has(configured.name)
                           ? { gitRef: gitRefs.get(configured.name) }
                           : {}),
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
                     // Its folder, empty, is what tells the next boot that
                     // its first publish failed, and that it was not deleted
                     // (publishUnplacedConfigured).
                     await fs.promises
                        .mkdir(
                           safeJoinUnderRoot(
                              environment.getEnvironmentPath(),
                              configured.name,
                           ),
                           { recursive: true },
                        )
                        .catch((mkdirError) =>
                           logger.warn(
                              "Could not keep a configured package's folder; if it is still not published at the next start, only --init publishes it",
                              {
                                 environmentName,
                                 packageName: configured.name,
                                 error: mkdirError,
                              },
                           ),
                        );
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
               // and reported only once the retries run out. A process that
               // reports and exits has no later: it reports the first one.
               if (
                  this.reportsOnce ||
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
         };
         // Only the compiles gain from company, so as many as the server has
         // workers for. One of a package's versions follows the other: a later
         // one decides on what the earlier one left.
         const byName = Map.groupBy(packages, ({ name }) => packageKeyOf(name));
         await runBounded(
            [...byName.values()].map((versionsOfOne) => async () => {
               for (const configured of versionsOfOne)
                  await publishOne(configured);
            }),
            getPackageLoadWorkerCount(),
         );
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
      if (
         environmentName &&
         !this.environments.has(environmentKeyOf(environmentName))
      ) {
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
    * The row with the path this server root holds it at. A row stores the
    * absolute path its environment was created at, so after the whole server
    * root moves (a volume reattached at another mount point) that path is
    * gone while `<root>/publisher_data/<name>` holds the environment (#2222).
    * Then the derived path is served and written back to the row, as a
    * configured environment's is; a write that fails is logged and the
    * derived path still served. A row whose stored path exists, or whose
    * derived one does not, is returned as it is.
    */
   private async environmentRowAtThisRoot(
      dbEnvironment: DbEnvironment,
      repository: ResourceRepository,
   ): Promise<DbEnvironment> {
      const exists = (p: string) =>
         fs.promises
            .access(p)
            .then(() => true)
            .catch(() => false);
      if (await exists(dbEnvironment.path)) return dbEnvironment;
      let derived: string;
      try {
         derived = safeJoinUnderRoot(
            this.serverRootPath,
            PUBLISHER_DATA_DIR,
            dbEnvironment.name,
         );
      } catch {
         return dbEnvironment;
      }
      if (
         path.resolve(derived) === path.resolve(dbEnvironment.path) ||
         !(await exists(derived))
      ) {
         return dbEnvironment;
      }
      logger.info(
         `Environment "${dbEnvironment.name}" is not at its stored path; serving it from this server root`,
         { storedPath: dbEnvironment.path, path: derived },
      );
      try {
         await repository.updateEnvironment(dbEnvironment.id, {
            path: derived,
         });
      } catch (error) {
         logger.warn(
            `Could not record environment "${dbEnvironment.name}"'s path at this server root`,
            { code: errorCodeOf(error) },
         );
      }
      return { ...dbEnvironment, path: derived };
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
                     syncs: environmentConfig.syncs,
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
         this.attachPackageHooks(environmentInstance);
         // Its version rules, with the storage-binding resolver every package
         // here restores its serve bindings through.
         await this.bindVersionRegistry(environmentInstance, dbEnvironment.id);
         // Reloaded from the database: its unversioned packages restore their
         // serve bindings from the local store on load, so serving survives a
         // restart. The only path that did so before versions existed;
         // environments created at runtime still do not.
         environmentInstance.restoreUnversionedBindingsFromLocalStore();
         // Before any package loads and attaches a connection that reads a sync's schema.
         await this.landSyncs(environmentInstance);

         // Registered as configured, not serving: none is loaded yet, and
         // the first request for each loads it (listing never loads).
         const packages = await repository.listPackages(dbEnvironment.id);
         packages.forEach((pkg) => {
            environmentInstance.registerConfiguredPackage(pkg.name);
         });
         // Watch mode on any boot, not only the one that first loaded the
         // environment: each watched package is read from its source
         // directory, whatever this server root held for it before (a copy,
         // published versions, which stay, or an older release's link).
         const stored = new Set(packages.map((pkg) => pkg.name));
         const liveRoots = await this.configuredLiveRoots(
            dbEnvironment.name,
            environmentConfig?.packages.filter((pkg) => stored.has(pkg.name)),
         );
         await this.setLiveRoots(environmentInstance, liveRoots);

         this.environments.set(
            environmentKeyOf(dbEnvironment.name),
            environmentInstance,
         );
         // In the map first, as a first boot's publish is (addEnvironment).
         await this.publishUnplacedConfigured(
            environmentInstance,
            environmentConfig?.packages,
            stored,
         );

         await environmentInstance.loadRegisteredPackages({
            unversionedOnly: true,
         });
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
         // A config declaring two packages whose names differ only in case
         // fails the boot before the store is opened or reset (SD-A6).
         // So does one declaring two environments whose names differ only
         // in case.
         const configured = await EnvironmentStore.reloadEnvironmentManifest(
            this.serverRootPath,
         );
         refuseCaseVariantConfigEnvironments(configured);
         refuseCaseVariantConfigPackages(configured);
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
         // Before anything is restored or written: a store holding two
         // packages whose names differ only in case fails the boot (SD-A6).
         // Opening it has applied this release's migrations, as every boot
         // does; with --init its rows were reset, so there is none to check.
         if (!reInit) {
            await refuseCaseVariantStorePackages(
               this.storageManager.getRepository(),
            );
            await warnOnCaseVariantStoreEnvironments(
               this.storageManager.getRepository(),
            );
         }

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
         const loadVersions = await this.startWork?.(this.environments);

         // What was ASKED FOR, which may differ from what loaded.
         let declaredEnvironments = environmentManifest.environments.length;

         let existingEnvironments: DbEnvironment[] = [];
         if (!reInit) {
            // Each at the path this server root holds it at, before anything
            // reads the path (the built-in check below included).
            existingEnvironments = await Promise.all(
               (await repository.listEnvironments()).map((row) =>
                  this.environmentRowAtThisRoot(row, repository),
               ),
            );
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
         if (!reInit) {
            // Before any restore runs the crash cleanup, which would remove
            // the very folders a lost WAL left without rows: a store that lost
            // rows refuses the boot here. Not under --initialize-storage, the
            // documented way to discard them, which wipes them above.
            await this.checkStoreRowsMissing(
               existingEnvironments,
               // A committed create's packages, which its replay registers
               // after this check: theirs are rows it has yet to write.
               await this.packagesOfCommittedCreates(existingEnvironments),
               configuredOnThisBoot(
                  environmentManifest.environments,
                  operatorRows.length > 0,
                  operatorRows.map((row) => row.name),
               ),
            );
            // What interrupted writes left aside, once the check passed:
            // refused before anything is settled when any of it cannot be
            // settled safely.
            await this.settleInterruptedWrites(existingEnvironments);
         }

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

         await loadVersions?.((now) => {
            this.startup = now;
         });
         // Each is held by now, or why it does not load is recorded.
         await Promise.all(
            [...this.environments.values()].map((environment) =>
               environment.loadRegisteredPackages(),
            ),
         );
         // Before anything reports ready, so a gate that refuses the boot
         // prints PUBLISHER_INIT_FAILED in place of PUBLISHER_READY.
         await this.readyGate?.(this.environments);
         this.isInitialized = true;
         this.startup = undefined;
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
         startEnded();
         markNotReady();
         // Redacted because initialization errors can carry connection strings.
         this.initError = redactSecrets(messageWithFilesystemCause(error));
         // A store this boot cannot use: startup fails with its reason and remedy.
         if (error instanceof StoreUnusableError) this.storeUnusable = error;
         // A store that lost rows (#2345): the composition root exits on it.
         if (error instanceof StoreRowsMissingError) {
            this.storeRowsMissing = error;
         }
         if (error instanceof RecoveryUnsettledError) {
            this.recoveryUnsettled = error;
         }
         // A store the migration runner refused is an operator's outcome with a
         // coded reason, not a crash: logged once, without a stack trace.
         const code = (error as { code?: unknown } | null)?.code;
         if (error instanceof StoreUnusableError) {
            logger.error(error.message, {
               code: error.code,
               reason: error.reason,
            });
         } else if (error instanceof StoreRowsMissingError) {
            logger.error(error.message, {
               code: error.code,
               previousClose: error.previousClose,
               packages: error.packages,
            });
         } else if (error instanceof RecoveryUnsettledError) {
            logger.error(error.message, {
               code: error.code,
               paths: error.leftovers.map((l) => l.path),
            });
         } else if (
            typeof code === "string" &&
            code.startsWith("PUBLISHER_STORE_")
         ) {
            logger.error("Startup failed at the store", {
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
         const environment = this.environments.get(
            environmentKeyOf(LOGS_ENVIRONMENT),
         );
         this.environments.delete(environmentKeyOf(LOGS_ENVIRONMENT));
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
    * Look for package folders the store has no row for (#2345), and when
    * they say the store lost rows, refuse the boot: throw
    * {@link StoreRowsMissingError}, which fails initialization
    * (PUBLISHER_INIT_FAILED, `initError`) before the restore and its crash
    * cleanup touch any folder. Only for a catalog in publisher.db, whose WAL
    * is what can be lost. A scan that fails is logged and the boot goes on.
    * `configured` is what this boot registers from the config
    * ({@link configuredOnThisBoot}).
    */
   private async checkStoreRowsMissing(
      existingEnvironments: DbEnvironment[],
      creating: ReadonlyMap<string, readonly string[]>,
      configured: Map<string, Set<string>>,
   ): Promise<void> {
      if (!this.storageManager.catalogIsEmbedded()) return;
      let refusal: StoreRowsMissingError | undefined;
      try {
         const repository = this.storageManager.getRepository();
         const stored = new Map<string, Set<string>>();
         for (const row of existingEnvironments) {
            const packages = await repository.listPackages(row.id);
            stored.set(
               row.name,
               new Set([
                  ...packages.map((p) => p.name),
                  ...(creating.get(row.name) ?? []),
               ]),
            );
         }
         const previousClose = this.storageManager.previousCloseState();
         const found = await findRowlessPackageFolders(
            this.serverRootPath,
            stored,
            configured,
         );
         refusal = storeRowsMissingRefusal(found, previousClose);
      } catch (error) {
         // Not a refusal over a read that may be transient; but the crash
         // cleanup, which could remove the folders the check protects, is
         // skipped on this boot.
         this.rowCheckFailed = true;
         logger.warn(
            "Could not check publisher_data/ against the store's rows; package folders no row names are kept on this boot",
            { code: "store_rows_check_failed", cause: errorCodeOf(error) },
         );
      }
      if (refusal) throw refusal;
   }

   /** Each `.creating/` stage: its entry, the environment it is for, its path. */
   private async creatingStages(): Promise<
      { entry: string; name: string; stage: string }[]
   > {
      const creating = path.join(
         this.serverRootPath,
         PUBLISHER_DATA_DIR,
         CREATING_DIR_NAME,
      );
      const entries = await fs.promises
         .readdir(creating)
         .catch(() => [] as string[]);
      // `<name>-<uuid>`: a UUID is 36 characters.
      return entries.map((entry) => ({
         entry,
         name: entry.slice(0, -37),
         stage: path.join(creating, entry),
      }));
   }

   /**
    * The packages each committed create (its environment has a row) records
    * in its stage, by environment.
    */
   private async packagesOfCommittedCreates(
      existingEnvironments: DbEnvironment[],
   ): Promise<Map<string, string[]>> {
      const rowIds = new Map(
         existingEnvironments.map((row) => [row.name, row.id]),
      );
      const packages = new Map<string, string[]>();
      for (const { name, stage } of await this.creatingStages()) {
         const record = await readCreateRecord(stage);
         if (record && createOwnsRow(record, rowIds.get(name))) {
            packages.set(name, [
               ...(packages.get(name) ?? []),
               ...record.packages,
            ]);
         }
      }
      return packages;
   }

   /**
    * Settle what interrupted writes left aside (#2345), after the check for
    * lost rows: first decide, for every leftover, whether it can be settled
    * without risking committed data, and refuse the boot with
    * {@link RecoveryUnsettledError}, settling nothing, when any cannot; then
    * settle them all. Nothing is settled on a boot whose check could not
    * read the store, which keeps every folder.
    *
    * A package delete's intent: while its package has rows the delete did
    * not commit, and its folder goes back, unless `<pkg>/` was made again
    * meanwhile, when the two cannot be told apart (refused). Once its rows
    * are gone its folder goes, but only when the rows are authoritative
    * (rowsAreAuthoritative); otherwise the rows may be what the store lost
    * (refused).
    *
    * An environment create's stage (`.creating/`): with its environment's
    * row, its packages move in and are registered, unless its record cannot
    * be read or a package is both staged and in place (refused). With no row,
    * it goes when it has no record (the create never reached its row) or the
    * rows are authoritative; otherwise its row may be one the store lost
    * (refused). An environment delete's folder (`.deleting/`): with its row,
    * it goes back, unless its folder was made again (refused); with none, it
    * goes when the rows are authoritative, and is refused otherwise.
    */
   private async settleInterruptedWrites(
      existingEnvironments: DbEnvironment[],
   ): Promise<void> {
      if (this.rowCheckFailed) return;
      const authoritative =
         !this.storageManager.catalogIsEmbedded() ||
         rowsAreAuthoritative(this.storageManager.previousCloseState());
      const repository = this.storageManager.getRepository();
      const data = path.join(this.serverRootPath, PUBLISHER_DATA_DIR);
      // Each environment folder, with its packages' rows: an environment
      // with no row has none.
      const environments = new Map<string, Set<string>>();
      for (const row of existingEnvironments) {
         environments.set(
            path.resolve(row.path),
            new Set((await repository.listPackages(row.id)).map((p) => p.name)),
         );
      }
      for (const entry of await fs.promises
         .readdir(data, { withFileTypes: true })
         .catch(() => [] as fs.Dirent[])) {
         if (!entry.isDirectory() || entry.name.startsWith(".")) continue;
         const environmentPath = path.join(data, entry.name);
         if (!environments.has(environmentPath)) {
            environments.set(environmentPath, new Set());
         }
      }

      const unsettled: UnsettledLeftover[] = [];
      const relative = (p: string) => path.relative(this.serverRootPath, p);
      const data_ = `${PUBLISHER_DATA_DIR}/`;
      // The first step of every settle with no authoritative rows.
      const restore = `Restore publisher.db together with its publisher.db.wal from the same backup and start again. Without that log:`;

      // A placement that may have committed, with no row and no log to say.
      if (!authoritative) {
         const storedVersions = new Map<string, Map<string, Set<string>>>();
         for (const row of existingEnvironments) {
            const versions = new Map<string, Set<string>>();
            for (const version of await repository.listVersionsByEnvironment(
               row.id,
            )) {
               const dirs = versions.get(version.packageName) ?? new Set();
               dirs.add(version.dirName);
               versions.set(version.packageName, dirs);
            }
            storedVersions.set(row.name, versions);
         }
         for (const placement of await findCommittingPlacements(
            this.serverRootPath,
            storedVersions,
         )) {
            const folder = relative(
               path.join(
                  data,
                  placement.environment,
                  placement.package,
                  placement.dirName,
               ),
            );
            const marker = relative(
               path.join(
                  data,
                  placement.environment,
                  PENDING_PLACEMENTS_DIR,
                  placement.package,
                  placement.dirName,
               ),
            );
            unsettled.push({
               path: marker,
               kind: "committing marker",
               reason: `the publish of ${folder} reached its row's transaction, and publisher.db, opened with no write-ahead log, has no row for it, so it may be a commit the store lost`,
               recovery: `${restore} if that publish had answered success, move ${folder} out of ${data_}, remove ${marker}, start, and publish it again from the moved copy; if it had not, remove ${folder} and ${marker}; then start again.`,
            });
         }
      }

      for (const [environmentPath, packages] of environments) {
         for (const [
            packageName,
            retiredEntry,
         ] of await Environment.readPackageDeletes(environmentPath).catch(
            () => new Map<string, string | null>(),
         )) {
            const intent = relative(
               path.join(environmentPath, ".staging", ".deleting", packageName),
            );
            const retiredPattern = relative(
               path.join(environmentPath, ".retired", `${packageName}-<id>`),
            );
            if (retiredEntry === null) {
               // An intent with nothing it can be trusted on: which folder it
               // set aside is unknown, so it settles nothing by itself.
               if (packages.has(packageName)) {
                  unsettled.push({
                     path: intent,
                     kind: "package delete intent",
                     reason: `the delete of package '${packageName}' did not commit (its rows remain), and its intent cannot be read, so which folder it set aside is unknown`,
                     recovery: `if ${relative(path.join(environmentPath, packageName))} is absent, move the package's folder from ${retiredPattern} back there (if there are several, the newest); if it is present, keep the copy to serve and move the others out of ${data_}; remove ${intent}; then start again.`,
                  });
               } else if (!authoritative) {
                  unsettled.push({
                     path: intent,
                     kind: "package delete intent",
                     reason: `the delete of package '${packageName}' set its folder aside under ${retiredPattern} with an intent that cannot be read; its rows are gone, but publisher.db opened with no write-ahead log, so they may be rows it lost rather than the delete's commit`,
                     recovery: `${restore} if that delete had answered success, remove each ${retiredPattern} and ${intent}; if it had not, move them out of ${data_}, remove ${intent}, start, and publish the package again from the moved copy; then start again.`,
                  });
               }
               continue;
            }
            const retired = path.join(
               environmentPath,
               ".retired",
               retiredEntry,
            );
            if (!(await pathPresent(retired))) continue;
            const canonical = path.join(environmentPath, packageName);
            if (packages.has(packageName)) {
               if (await pathPresent(canonical)) {
                  unsettled.push({
                     path: intent,
                     kind: "package delete intent",
                     reason: `the delete of package '${packageName}' did not commit (its rows remain) and set its folder aside at ${relative(retired)}, while ${relative(canonical)} was made again meanwhile`,
                     recovery: `keep the copy to serve: either move ${relative(retired)} out of ${data_}, or move ${relative(canonical)} out of ${data_} and then ${relative(retired)} to ${relative(canonical)}; remove ${intent}; then start again.`,
                  });
               }
            } else if (!authoritative) {
               unsettled.push({
                  path: intent,
                  kind: "package delete intent",
                  reason: `the delete of package '${packageName}' set its folder aside at ${relative(retired)}; its rows are gone, but publisher.db opened with no write-ahead log, so they may be rows it lost rather than the delete's commit`,
                  recovery: `${restore} if that delete had answered success, remove ${relative(retired)} and ${intent}; if it had not, move ${relative(retired)} out of ${data_}, remove ${intent}, start, and publish the package again from the moved copy; then start again.`,
               });
            }
         }
      }
      const storedEnvironments = new Set(
         existingEnvironments.map((row) => row.name),
      );
      const rowIds = new Map(
         existingEnvironments.map((row) => [row.name, row.id]),
      );
      const rowIdSet = new Set(rowIds.values());
      for (const { name, stage } of await this.creatingStages()) {
         const record = await readCreateRecord(stage);
         // Only the create that wrote the row settles into it: a stage an
         // earlier create of the same name left is judged as having none.
         const owns = createOwnsRow(record, rowIds.get(name));
         const ambiguousCreate = {
            path: relative(stage),
            kind: "create record" as const,
            recovery: `${restore} if the create of environment '${name}' had answered success, move the package folders in ${relative(stage)} out of ${data_}, remove ${relative(stage)}, start, create '${name}' if it is not listed, and publish them again from the moved copies; if it had not, remove ${relative(stage)}; then start again.`,
         };
         if (
            (record === undefined || record === null) &&
            storedEnvironments.has(name)
         ) {
            // No record it can be trusted on, beside a row of its name:
            // whether that row is this create's is unknown, so the stage is
            // never removed on that evidence.
            unsettled.push({
               ...ambiguousCreate,
               reason: `the stage of an environment create that did not finish, beside a row for '${name}', whose record (${CREATE_RECORD}) is ${record === null ? "missing" : "unreadable"}, so whether that row is this create's, and which packages it placed, is unknown`,
            });
         } else if (owns) {
            const both: string[] = [];
            for (const entry of await fs.promises
               .readdir(stage)
               .catch(() => [] as string[])) {
               if (entry.startsWith(".")) continue;
               if (await pathPresent(path.join(data, name, entry))) {
                  both.push(entry);
               }
            }
            if (both.length > 0) {
               unsettled.push({
                  path: relative(stage),
                  kind: "create record",
                  reason: `the stage of an environment create that did not finish, where ${both.map((b) => `'${b}'`).join(", ")} is both staged and already in ${data_}${name}/`,
                  recovery: `for each, keep the copy to serve: either move ${relative(stage)}/<package> out of ${data_}, or move ${data_}${name}/<package> out of ${data_}; then start again.`,
               });
            }
         } else if (
            record !== null &&
            !authoritative &&
            // A stage whose packages all went in and whose environment no
            // row holds any more (a finished create whose stage could not be
            // removed, the environment deleted since): nothing in it to lose.
            !(
               record !== undefined &&
               !rowIdSet.has(record.environmentId) &&
               (await stageHoldsNoPackage(stage))
            )
         ) {
            unsettled.push({
               ...ambiguousCreate,
               reason: `the stage of an environment create that reached its row, which publisher.db, opened with no write-ahead log, does not have (${storedEnvironments.has(name) ? "its environment's row is another create's" : "it has no row for the environment"}), so it may be a row the store lost`,
            });
         }
      }
      const deleting = path.join(data, DELETING_DIR_NAME);
      for (const entry of await fs.promises
         .readdir(deleting)
         .catch(() => [] as string[])) {
         // `<name>-<uuid>`: a UUID is 36 characters.
         const name = entry.slice(0, -37);
         const aside = relative(path.join(deleting, entry));
         if (storedEnvironments.has(name)) {
            if (await pathPresent(path.join(data, name))) {
               unsettled.push({
                  path: aside,
                  kind: "environment delete folder",
                  reason: `the delete of environment '${name}' did not commit (its row remains) and set its folder aside here, while ${data_}${name}/ was made again meanwhile`,
                  recovery: `keep the copy to serve: either move ${aside} out of ${data_}, or move ${data_}${name}/ out of ${data_} (the next start puts ${aside} back); then start again.`,
               });
            }
         } else if (
            !authoritative &&
            !(await pathPresent(path.join(deleting, entry, DELETE_COMMITTED)))
         ) {
            unsettled.push({
               path: aside,
               kind: "environment delete folder",
               reason: `the delete of environment '${name}' set its folder aside here; its row is gone, but publisher.db opened with no write-ahead log, so it may be a row it lost rather than the delete's commit`,
               recovery: `${restore} if that delete had answered success, remove ${aside}; if it had not, remove ${aside}, start, and, to keep '${name}', create it again and publish its packages from their source location (the delete removed each package before it set the folder aside, so it holds none).`,
            });
         }
      }
      if (unsettled.length > 0) throw new RecoveryUnsettledError(unsettled);

      await this.settleCreatingEnvironments();
      await this.settleDeletedEnvironments();
      for (const [environmentPath, packages] of environments) {
         await Environment.settlePackageDeletes(
            environmentPath,
            packages,
         ).catch((error: unknown) =>
            logger.error("Could not settle an environment's package deletes", {
               environmentPath,
               code: errorCodeOf(error),
            }),
         );
      }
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
      // a fresh build. The full entry map is returned; what holds the version
      // splits it into stored tables and extracts.
      // A version of a `scope: version` package reads only its own runs;
      // everything else reads the package's shared runs.
      if (this.versionHolder) environment.setVersionHolder(this.versionHolder);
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
         ...(repository.getVersionBinding && repository.putVersionBinding
            ? { bindings: repository as VersionBindingStore }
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
         // The boot could not compare publisher_data/ with the store's rows
         // (#2345): a folder no row names may be all that is left of rows the
         // store lost, so none is removed or replaced on this boot.
         if (this.rowCheckFailed) {
            logger.warn(
               "Skipping the cleanup of package folders no row names: the boot could not check them against the store",
               { code: "store_rows_check_failed", environmentName },
            );
         } else {
            await new VersionStore(environment.getEnvironmentPath()).cleanup(
               owned,
               packagesWithRows,
            );
         }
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
   ): Promise<PackageFetched> {
      // A package load's fetch, cancelled with the load.
      enterLoadPhase("fetching the package");
      const fetched = await this.packageSources.fetchForPublish(
         environmentName,
         packageName,
         packageLocation,
         targetPath,
         packageLoadSignal(),
      );
      throwIfLoadAborted();
      return fetched;
   }

   /**
    * Write the rows of an environment a request creates or the config
    * declares (a boot, a load or reload a read triggered, a restore): its row
    * (bound first, in its own write, so it is bound before it is served),
    * then its connection and storage destination lists together in one
    * transaction, then a row for each registered package that has none. A
    * create whose lists fail to save stays served with its row, as before,
    * and a retry of the create writes them. A list marked a fallback
    * (the config standing in for a missing directory, or one a load could not
    * read) is written without deleting the rows it lacks. The packages are
    * loaded first, as before, so a load answers with them resident.
    *
    * A list that does not save is surfaced after the package rows are
    * written. Only a `request` (a create) fails, with a ConnectionSaveError;
    * at `boot`, and on a `load` or `reload` a read triggered, the environment
    * still loads and the failure is logged and counted.
    */
   public async writeEnvironmentRows(
      environment: Environment,
      {
         syncPath = "request",
         row,
         syncPlan,
         landingPushed = false,
      }: {
         syncPath?: EnvironmentSyncPath;
         /** The row {@link bindEnvironmentRow} already wrote and bound. */
         row?: { id: string };
         /** The syncs a push carried, written once their environment has a row and before any package loads. */
         syncPlan?: SyncPlan;
         /** The push carried `connections` or `storageDestinations`, either of which may change a sync's landing pair. */
         landingPushed?: boolean;
      } = {},
   ): Promise<void> {
      const environmentName = environment.metadata?.name;
      if (!environmentName) {
         throw new Error("Environment name is required but not found");
      }
      const repository = this.storageManager.getRepository();
      const dbEnvironment = row ?? (await this.bindEnvironmentRow(environment));

      let listsFailed: unknown;
      try {
         // Under the connection lock, so a connection added while this runs
         // is either in the list written or written after it.
         await environment.runConnectionUpdateExclusive(() =>
            repository.applyEnvironmentChange(dbEnvironment.id, {
               connections: namedSettingsOf(environment.listApiConnections()),
               storageDestinations: namedSettingsOf(
                  environment.listStorageDestinations(),
               ),
               prune: {
                  connections: environment.hasAuthoritativeConnections(),
                  storageDestinations:
                     environment.hasAuthoritativeStorageDestinations(),
               },
            }),
         );
      } catch (error) {
         listsFailed = error;
      }
      await this.settleSyncs(environment, syncPlan, {
         read: true,
         land: syncPath !== "request" || landingPushed,
         write: true,
      });
      await this.writePackageRows(environment, dbEnvironment.id);

      if (listsFailed === undefined) {
         logger.info(`Wrote environment "${environmentName}" to the store`);
         return;
      }
      connectionSaveFailureCounter().add(1, { path: syncPath });
      const error = new ConnectionSaveError(
         `Environment "${environmentName}"'s connections and storage destinations were not saved. The environment serves them now, but they will be missing after a restart. Retry the request to save them.`,
         environment.listApiConnections().map((c) => c.name as string),
      );
      logger.error(
         syncPath === "request"
            ? `Environment "${environmentName}" was created, but its connections did not save`
            : `Loaded environment "${environmentName}", but its connections did not save to the store`,
         {
            environmentName,
            code: errorCodeOf(listsFailed),
            ...extractErrorDataFromError(listsFailed),
         },
      );
      if (syncPath === "request") {
         throw listsFailed instanceof BadRequestError ? listsFailed : error;
      }
   }

   /**
    * A row for each package the environment lists that has none, each under
    * the package's lock so a delete of it cannot interleave. A row is never
    * written over, so a versioned package's (the registry's) is untouched.
    */
   private async writePackageRows(
      environment: Environment,
      environmentId: string,
   ): Promise<void> {
      await environment.loadRegisteredPackages();
      const repository = this.storageManager.getRepository();
      for (const pkg of await environment.listPackages()) {
         const name = pkg.name;
         if (!name) continue;
         try {
            await environment.withPackageLock(name, () =>
               repository.ensurePackage(environmentId, name),
            );
         } catch (error) {
            logger.warn(`Failed to write package ${name}'s row`, {
               error: (error as Error).message,
            });
         }
      }
   }

   /**
    * Write the environment's row and bind its version rules to it: what a
    * publish to it needs. A sync after this that fails must not leave it
    * without them, so they come first; a new environment is bound before it
    * is served (see addEnvironment).
    */
   private async bindEnvironmentRow(
      environment: Environment,
      /** The id a new row takes (an existing row keeps its own). */
      newRowId?: string,
   ): Promise<{ id: string }> {
      const dbEnvironment = await this.addEnvironmentMetadata(
         environment,
         this.storageManager.getRepository(),
         newRowId,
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
      newRowId?: string,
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
      };
      const existingEnvironment =
         await repository.getEnvironmentByName(environmentName);

      let dbEnvironment: { id: string; name: string; created: boolean };
      if (existingEnvironment) {
         // Only a readme that differs: an unchanged load writes nothing, so
         // the row's revision (v1's ETag) does not move under a client.
         // No README and an empty one are the same description.
         if (
            environmentDescription !== undefined &&
            (environmentDescription || null) !==
               (existingEnvironment.description || null)
         ) {
            await repository.updateEnvironment(existingEnvironment.id, {
               description: environmentDescription,
            });
         }
         dbEnvironment = {
            id: existingEnvironment.id,
            name: environmentName,
            created: false,
         };
      } else {
         const created = await repository.createEnvironment({
            ...environmentData,
            ...(newRowId !== undefined ? { id: newRowId } : {}),
         });
         dbEnvironment = { id: created.id, name: created.name, created: true };
      }

      return dbEnvironment;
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
      const environmentId = await this.catalogIdOf(
         environment,
         environmentName,
      );
      // This package's entry alone: no other package is loaded or written.
      const pkg = await environment.loadListedPackage(packageName);
      if (!pkg) {
         logger.warn(`Package "${packageName}" not found in environment`);
         return;
      }
      // Its row, if it has none, under its lock: never written over, so a
      // versioned package's row is untouched. The package change has applied
      // already, so a row that does not save is logged, and the next
      // environment write retries it, as before.
      try {
         await environment.withPackageLock(packageName, () =>
            repository.ensurePackage(environmentId, packageName),
         );
      } catch (error) {
         logger.warn(`Failed to write package "${packageName}"'s row`, {
            environmentName,
            error: (error as Error).message,
         });
      }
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
         // No row, but its first publish may have failed and be listed.
         await this.deleteRowsWithPurge(
            "package",
            { environmentName, packageName },
            purge,
            (within) =>
               repository.deleteFailedFirstPublish(
                  dbEnvironment.id,
                  packageName,
                  within,
               ),
         );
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
      // On disk in the server root: with a catalog on Postgres, a power loss
      // would otherwise keep the rows and could lose the whole folder.
      await makeDirectoryDurably(uploadDocsPath);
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
   /** Attach the standalone scheduler the server runs, for reads of it. */
   public attachMaterializationScheduler(
      reader: MaterializationScheduleReader,
   ): void {
      this.scheduleReader = reader;
   }

   /** The running standalone scheduler; undefined when none runs. */
   public materializationScheduler():
      | MaterializationScheduleReader
      | undefined {
      return this.scheduleReader;
   }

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
                     .get(environmentKeyOf(environment.name ?? ""))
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

   /**
    * The `/status` body's `operationalState`, on its own: what the reduced
    * body an unauthenticated caller gets carries (`auth.bearerTokens`).
    */
   public operationalState(): ServerStatusBody["operationalState"] {
      // Back-pressure reads as "throttled" so the control plane can stop
      // routing to this worker; "draining" takes precedence.
      const baseState = getOperationalState();
      return (
         baseState !== "draining" &&
         (this.memoryGovernor?.isBackpressured() ?? false)
            ? "throttled"
            : baseState
      ) as ServerStatusBody["operationalState"];
   }

   /** The fields of a `/status` body that do not describe an environment. */
   private statusHeader(): ServerStatusBody {
      const operationalState = this.operationalState();

      const status: ServerStatusBody = {
         timestamp: Date.now(),
         environments: [],
         initialized: this.isInitialized,
         frozenConfig: isPublisherConfigFrozen(),
         operationalState,
         version: SERVER_VERSION,
         bootId: PROCESS_BOOT_ID,
      };
      if (this.startup) status.startup = this.startup;
      status.versionPromotion = getVersionPromotionMode();
      // The Console's model page. Absent, as from a server that predates the
      // setting, reads as "explorer".
      status.modelPage = getModelPageMode();
      // Whether REST accepts includeHiddenFilesAndSources=true, so the Console
      // offers a hidden file's Code view only where it would be answered.
      status.includeHiddenFilesAndSources =
         isRestIncludeHiddenFilesAndSources();
      // Counts only, from memory: each package's detail is on the package.
      status.materializationScheduler =
         this.scheduleReader?.schedulerStatus() ?? {
            enabled: false,
         };
      // The block the sampler stored on its last tick: no work on a poll.
      // Absent before the first tick.
      const resourceUsage = this.resourceSampler?.current();
      if (resourceUsage) status.resourceUsage = resourceUsage;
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
      // Absent, not empty, while no brokered connection is held.
      const connections = sessionBroker().connectionStatus();
      if (connections.length > 0) {
         status.connections = connections;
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
      } catch (err) {
         // Read as no local source; say why, or a malformed config looks
         // like a package with none.
         logger.warn("Could not read the config for a package's local source", {
            environmentName,
            packageName,
            code: errorCodeOf(err),
         });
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
      const environment = this.environments.get(environmentKeyOf(name));
      return environment?.deleting ? undefined : environment;
   }

   public async getEnvironment(
      environmentName: EnvironmentName,
      reload: boolean = false,
   ): Promise<Environment> {
      await this.finishedInitialization;
      // The sink-side check (path_safety.ts); the brand says it already ran.
      assertSafePackageName(environmentName);

      const environment = this.environments.get(
         environmentKeyOf(environmentName),
      );
      // Being deleted: not found from the delete's start (SD-F7).
      if (environment?.deleting) {
         throw new EnvironmentNotFoundError(
            `Environment "${environmentName}" is being deleted.`,
            {
               environmentName,
               availableEnvironments: [...this.environments.values()]
                  .filter((e) => !e.deleting)
                  .map((e) => e.getEnvironmentName())
                  .sort(),
            },
         );
      }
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

      // Serialize so concurrent requests do not create the environment twice,
      // nor load it while a create, update or delete of it runs.
      const run = this.withEnvironmentLock(environmentName, async () => {
         const existingEnvironment = this.environments.get(
            environmentKeyOf(environmentName),
         );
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
               syncs: environmentConfig?.syncs,
            },
            false,
            // The config's list (empty for an environment created over the
            // API) is not a request to delete stored connections.
            {
               connectionsAreFallback: true,
               // A read: a connection row that does not save is logged and
               // counted, not answered with a 500 the caller cannot act on.
               syncPath: reload ? "reload" : "load",
               environmentLockHeld: true,
            },
         );
      });
      if (reload) this.environmentReloads.set(environmentName, run);
      const settled = () => {
         if (this.environmentReloads.get(environmentName) === run) {
            this.environmentReloads.delete(environmentName);
         }
      };
      run.then(settled, settled);
      return run;
   }

   /**
    * Run `fn` holding the environment's lock, a field of its folded name's
    * node (see `environmentNodes`). Not reentrant. A node no spelling of
    * which is registered dies once nobody holds or waits on its lock, so a
    * name that never resolves leaves nothing behind; a later caller makes a
    * new one.
    */
   private withEnvironmentLock<T>(
      environmentName: string,
      fn: () => Promise<T>,
   ): Promise<T> {
      return this.environmentNodes.run(environmentName, fn);
   }

   /**
    * `storageDestinationsAreFallback` marks the payload's destinations as a best
    * guess, so the database sync must not prune against them. It is a parameter
    * because this method syncs before it returns.
    *
    * `syncPath` decides how a connection row that did not save is surfaced
    * (see {@link writeEnvironmentRows}). It defaults from
    * `skipInitialization`, which only the boot paths (the config load and the
    * database restore) set: `boot` there, where the environment must still
    * load, and `request`, a failed request, otherwise. A read that loads or
    * reloads from config passes its own.
    *
    * It holds the environment's lock, on its folded name's node (see
    * `environmentNodes`), so a create never interleaves with another create
    * of the name, in any letter case,
    * nor with its update or delete: a second create of `Sales` or `sales`
    * meets the first one's environment, as it would had it come after.
    * `environmentLockHeld` is for the caller already holding it.
    */
   public addEnvironment(
      ...args: Parameters<EnvironmentStore["addEnvironmentUncounted"]>
   ): ReturnType<EnvironmentStore["addEnvironmentUncounted"]> {
      const [environment, skipInitialization = false, options = {}] = args;
      // Counted for the memory governor: its packages download and load
      // before the environment joins the map packageLoadsInFlight reads.
      return trackBackgroundWork(async () => {
         if (options.environmentLockHeld) {
            return this.addEnvironmentUncounted(...args);
         }
         // Before the lock: the boot's own adds, which initialization
         // waits for, take it too.
         if (!skipInitialization) await this.finishedInitialization;
         // A name that is not a string is refused by the body as a 400; it
         // is never coerced here, where a hostile one could throw.
         const lockName =
            typeof environment?.name === "string" ? environment.name : "";
         return this.withEnvironmentLock(lockName, () =>
            this.addEnvironmentUncounted(...args),
         );
      });
   }

   /** What a create refuses before it plans anything or touches the disk, a dry run's asks the same; answers the validated name. */
   private async refuseEnvironmentCreate(
      environment: ApiEnvironment,
      {
         skipInitialization,
         request,
      }: { skipInitialization: boolean; request: boolean },
   ): Promise<string> {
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
      validateEnvironmentConnectionSqlFields(environment, { request });
      assertSafePackageName(environment.name);
      for (const _package of environment.packages || []) {
         assertSafePackageName(_package.name);
      }
      refuseCaseVariantPackageList(environment.packages || []);
      return environment.name;
   }

   /**
    * `POST /environments?dryRun=true`: every check a create makes, and
    * nothing written: no package is installed, no row stored, no schema
    * created, no connection registered. Answers the environment as the write
    * would leave it, in its public view.
    */
   public async dryRunAddEnvironment(
      environment: ApiEnvironment,
   ): Promise<ApiEnvironment> {
      await this.finishedInitialization;
      const environmentName = await this.refuseEnvironmentCreate(environment, {
         skipInitialization: false,
         request: true,
      });
      refuseSyncsOnDryRun(environment);
      return this.withEnvironmentLock(environmentName, async () => {
         const existing = this.environments.get(
            environmentKeyOf(environmentName),
         );
         // A create of a name already loaded is an update of it.
         if (existing) {
            return this.withStoredSyncs(
               environmentName,
               await existing.previewUpdate(environment, (change) =>
                  this.refuseStoredChange(environmentName, change),
               ),
            );
         }
         assertNoCaseVariantEnvironment(environmentName, [
            ...this.environments.keys(),
            ...this.failedEnvironments.keys(),
         ]);
         const packages = await this.packagesToCreate(environment);
         return this.withStoredSyncs(
            environmentName,
            await Environment.previewCreate(
               environmentName,
               safeJoinUnderRoot(
                  this.serverRootPath,
                  PUBLISHER_DATA_DIR,
                  environmentName,
               ),
               environment.connections || [],
               environment.storageDestinations || [],
               (change) => this.refuseStoredChange(environmentName, change),
               await this.storedPackages(environmentName),
               // The write stores a readme only for an environment created with no packages.
               packages ? undefined : environment.readme,
            ),
         );
      });
   }

   /** The packages the catalog holds for an environment that is not loaded: none for a new name. */
   private async storedPackages(
      environmentName: string,
   ): Promise<PackageListRecord[]> {
      const repository = this.storageManager.getRepository();
      const row = await repository.getEnvironmentByName(environmentName);
      return row ? repository.listPackageEntries(row.id) : [];
   }

   /** The packages a create installs, checked: the body's, or its name's in the config; undefined when it installs none and writes the readme instead. */
   private async packagesToCreate(
      environment: ApiEnvironment,
      configuredPackagesPublished = false,
   ): Promise<ReturnType<typeof refusePackageList> | undefined> {
      const manifest = await EnvironmentStore.reloadEnvironmentManifest(
         this.serverRootPath,
      );
      const configured = configuredPackagesPublished
         ? undefined
         : manifest.environments.find((e) => e.name === environment.name)
              ?.packages;
      if (environment.packages?.length || configured?.length) {
         return refusePackageList(
            environment.name as string,
            environment.packages || configured,
         );
      }
      if (environment.readme) refuseReadme(environment.readme);
      return undefined;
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
         // Read by addEnvironment: the caller holds the environment's lock.
         environmentLockHeld: _environmentLockHeld = false,
      }: {
         storageDestinationsAreFallback?: boolean;
         connectionsAreFallback?: boolean;
         configuredPackagesPublished?: boolean;
         syncPath?: EnvironmentSyncPath;
         environmentLockHeld?: boolean;
      } = {},
   ) {
      if (!skipInitialization) {
         await this.finishedInitialization;
      }
      const environmentName = await this.refuseEnvironmentCreate(environment, {
         skipInitialization,
         request: syncPath === "request",
      });
      const existingEnvironment = this.environments.get(
         environmentKeyOf(environmentName),
      );
      // Before any disk work: a bad sync refuses the whole request.
      const planned = await this.planSyncs(environmentName, environment);
      environment = planned.environment;
      const syncPlan = planned.plan;
      if (!existingEnvironment && syncPath !== "boot") {
         // A new environment whose name differs only in case from one the
         // server holds: a create, or a configured one first loaded on a
         // request. The boot refuses a configured pair before this
         // (refuseCaseVariantConfigEnvironments).
         assertNoCaseVariantEnvironment(environmentName, [
            ...this.environments.keys(),
            ...this.failedEnvironments.keys(),
         ]);
      }
      if (!existingEnvironment && syncPath === "request") {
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
         if (
            syncPath === "request" &&
            !connectionsAreFallback &&
            !storageDestinationsAreFallback
         ) {
            // A create of a name already loaded is a request: it writes what
            // its body carried, as a PATCH does, before memory changes.
            const environmentId = await this.catalogIdOf(
               existingEnvironment,
               environmentName,
            );
            let refusal: DestinationInUseError | undefined;
            const updatedEnvironment = await existingEnvironment.update(
               environment,
               {
                  persist: (change) =>
                     this.persistEnvironmentUpdate(
                        environmentName,
                        environmentId,
                        change,
                        syncPlan,
                     ),
                  onMoveRefused: (error) => {
                     refusal = error;
                  },
               },
            );
            this.environments.set(
               environmentKeyOf(environmentName),
               updatedEnvironment,
            );
            await this.settleSyncs(updatedEnvironment, syncPlan, {
               read: syncPlan !== undefined,
               land:
                  environment.connections !== undefined ||
                  environment.storageDestinations !== undefined,
            });
            // Loads its packages, and writes a row for any that has none (a
            // first create whose package row did not save): never over one.
            await this.writePackageRows(updatedEnvironment, environmentId);
            if (refusal) throw refusal;
            return updatedEnvironment;
         }
         const updatedEnvironment =
            await existingEnvironment.update(environment);
         this.environments.set(
            environmentKeyOf(environmentName),
            updatedEnvironment,
         );
         if (storageDestinationsAreFallback) {
            updatedEnvironment.markStorageDestinationsUnknown();
         }
         if (connectionsAreFallback) {
            updatedEnvironment.markConnectionsUnknown();
         }
         await this.writeEnvironmentRows(updatedEnvironment, {
            syncPath,
            syncPlan,
            landingPushed:
               environment.connections !== undefined ||
               environment.storageDestinations !== undefined,
         });
         return updatedEnvironment;
      }
      const packagesToProcess = await this.packagesToCreate(
         environment,
         configuredPackagesPublished,
      );
      let absoluteEnvironmentPath: string;
      let mountErrors: ReadonlyMap<string, string> = new Map();
      let liveRoots: ReadonlyMap<string, string> = new Map();
      // The packages are mounted under a dot-named folder and moved into the
      // environment's only once its row is in (#2345): a crash or a failed
      // row write must not leave package folders under an environment no
      // row names, which the next boot reads as rows the store lost.
      let staged: string | null = null;
      if (packagesToProcess) {
         assertSafePackageName(environmentName);
         staged = safeJoinUnderRoot(
            this.serverRootPath,
            PUBLISHER_DATA_DIR,
            CREATING_DIR_NAME,
            `${environmentName}-${crypto.randomUUID()}`,
         );
         try {
            const loaded = await this.loadEnvironmentIntoDisk(
               environmentName,
               packagesToProcess,
               staged,
            );
            mountErrors = loaded.mountErrors;
            liveRoots = loaded.liveRoots;
            // Whole on disk before the record that says to move them in.
            await flushPackageTree(staged);
         } catch (error) {
            await removeSetAside(staged);
            throw error;
         }
         absoluteEnvironmentPath = safeJoinUnderRoot(
            this.serverRootPath,
            PUBLISHER_DATA_DIR,
            environmentName,
         );
         await fs.promises.mkdir(absoluteEnvironmentPath, { recursive: true });
      } else {
         absoluteEnvironmentPath = await this.scaffoldEnvironment(environment);
      }
      let newEnvironment: Environment;
      try {
         newEnvironment = await Environment.create(
            environmentName,
            absoluteEnvironmentPath,
            environment.connections || [],
            environment.storageDestinations || [],
         );
      } catch (error) {
         if (staged) await removeSetAside(staged);
         throw error;
      }
      newEnvironment.setMemoryGovernor(this.memoryGovernor);
      this.attachPackageHooks(newEnvironment);

      if (!newEnvironment.metadata) newEnvironment.metadata = {};
      newEnvironment.metadata.location = absoluteEnvironmentPath;

      // Attach before registering the packages below: those packages are
      // configured but un-mounted, and this is the only record of why.
      for (const [packageName, message] of mountErrors) {
         newEnvironment.setPackageMountError(packageName, message);
      }
      // Before any package loads: a watched one is read where it is.
      await this.setLiveRoots(newEnvironment, liveRoots);

      // Its row and version rules before it is served: an environment in the
      // map with no version rules would take a publish from a location it
      // could only refuse. A metadata write that fails leaves it unmapped,
      // so a failed add registers nothing half-way.
      let row: { id: string };
      try {
         // From here the row may commit: the stage records what it holds, so
         // a boot can register every package the create placed (#2345).
         // The row's id is chosen first, so the record names the row this
         // create writes, and a later create of the same name never adopts
         // this stage.
         const rowId = staged
            ? ((
                 await this.storageManager
                    .getRepository()
                    .getEnvironmentByName(environmentName)
              )?.id ?? crypto.randomUUID())
            : undefined;
         if (staged) await writeCreateRecord(staged, rowId!);
         row = await this.bindEnvironmentRow(newEnvironment, rowId);
      } catch (error) {
         // Never served: release its connections and DuckDB handle.
         await newEnvironment.closeAllConnections().catch((closeError) =>
            logger.warn("Could not close an environment whose add failed", {
               environmentName,
               error: closeError,
            }),
         );
         // The row may have committed before what followed it failed (its
         // version registry's bind): the stage then goes only once the row
         // is provably absent, and stays for the boot's replay otherwise.
         if (staged) {
            const row = await this.storageManager
               .getRepository()
               .getEnvironmentByName(environmentName)
               .then(
                  (found) => (found ? "present" : "absent"),
                  () => "unknown",
               );
            if (row === "absent") {
               await removeSetAside(staged);
            } else {
               logger.error(
                  "An environment create failed after its row may have committed; its stage is kept for the next boot",
                  { environmentName, row },
               );
            }
         }
         throw error;
      }
      if (staged) {
         await moveStagedPackages(staged, absoluteEnvironmentPath);
      }
      this.environments.set(environmentKeyOf(environmentName), newEnvironment);
      // It loaded, so any earlier failure for this name is stale.
      this.failedEnvironments.delete(environmentName);

      environment?.packages?.forEach((_package) => {
         if (_package.name) {
            newEnvironment.registerConfiguredPackage(
               _package.name,
               _package.location ?? undefined,
            );
         }
      });

      if (storageDestinationsAreFallback) {
         newEnvironment.markStorageDestinationsUnknown();
      }
      if (connectionsAreFallback) {
         newEnvironment.markConnectionsUnknown();
      }
      await this.writeEnvironmentRows(newEnvironment, {
         syncPath,
         row,
         syncPlan,
      });
      // The package rows are in: the stage, and its record, go.
      if (staged) await removeSetAside(staged);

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
      const environment = await this.refuseEnvironmentUpdate(
         environmentName,
         payload,
      );
      // Under the environment's lock, so a delete either lands first (and
      // this answers 404) or waits for it: an update never brings a deleted
      // environment, or its rows, back.
      return this.withEnvironmentLock(environmentName, async () => {
         // Refused before anything changes: a bad sync. Planned under the mutex,
         // against the syncs an update ahead of this one has stored.
         const planned = await this.planSyncs(environmentName, environment);
         const existingEnvironment = this.environments.get(
            environmentKeyOf(environmentName),
         );
         if (!existingEnvironment) {
            throw new EnvironmentNotFoundError(
               `Environment ${environmentName} not found`,
            );
         }
         const environmentId = await this.catalogIdOf(
            existingEnvironment,
            environmentName,
         );
         // Writes only what the body carried, before memory changes: a readme
         // alone writes the description, and no connection or package.
         let refusal: DestinationInUseError | undefined;
         const updatedEnvironment = await existingEnvironment.update(
            planned.environment,
            {
               persist: (change) =>
                  this.persistEnvironmentUpdate(
                     environmentName,
                     environmentId,
                     change,
                     planned.plan,
                  ),
               onMoveRefused: (error) => {
                  refusal = error;
               },
            },
         );
         this.environments.set(
            environmentKeyOf(environmentName),
            updatedEnvironment,
         );
         await this.settleSyncs(updatedEnvironment, planned.plan, {
            read: planned.plan !== undefined,
            land:
               planned.environment.connections !== undefined ||
               planned.environment.storageDestinations !== undefined,
         });
         // The rest of the request stands.
         if (refusal) throw refusal;
         // v0 answers with the environment's packages loaded, as before.
         await updatedEnvironment.loadRegisteredPackages();
         return updatedEnvironment;
      });
   }

   /** What an update refuses before it takes the environment's lock, and the body it plans from; a dry run asks the same. */
   private async refuseEnvironmentUpdate(
      environmentName: string,
      payload: ApiEnvironment,
   ): Promise<ApiEnvironment> {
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
      return environment;
   }

   /**
    * `PATCH /environments/{name}?dryRun=true`: every check an update makes,
    * and nothing written ({@link dryRunAddEnvironment}).
    */
   public async dryRunUpdateEnvironment(
      environmentName: string,
      payload: ApiEnvironment,
   ): Promise<ApiEnvironment> {
      const environment = await this.refuseEnvironmentUpdate(
         environmentName,
         payload,
      );
      refuseSyncsOnDryRun(environment);
      return this.withEnvironmentLock(environmentName, async () => {
         const existing = this.environments.get(
            environmentKeyOf(environmentName),
         );
         if (!existing) {
            throw new EnvironmentNotFoundError(
               `Environment ${environmentName} not found`,
            );
         }
         return this.withStoredSyncs(
            environmentName,
            await existing.previewUpdate(environment, (change) =>
               this.refuseStoredChange(environmentName, change),
            ),
         );
      });
   }

   /** What the store would refuse of `change` to the environment `environmentName`, whether or not it has a row; writes nothing. */
   private async refuseStoredChange(
      environmentName: string,
      change: EnvironmentUpdate,
   ): Promise<void> {
      const repository = this.storageManager.getRepository();
      const row = await repository.getEnvironmentByName(environmentName);
      await repository.refuseEnvironmentChange(
         row?.id ?? null,
         storedListsOf(change),
      );
   }

   /** `environment` with its name's stored syncs, in their public view. */
   private async withStoredSyncs(
      environmentName: string,
      environment: ApiEnvironment,
   ): Promise<ApiEnvironment> {
      const syncs = await this.syncs.list(environmentName);
      return { ...environment, syncs: syncs.map(toPublicSync) };
   }

   /** The environment as the routes answer it: its syncs in their public view. */
   public async serializeEnvironment(
      environment: Environment,
   ): Promise<ApiEnvironment> {
      return this.withStoredSyncs(
         environment.getEnvironmentName(),
         await environment.serialize(),
      );
   }

   // An absent `syncs` list leaves the stored syncs as they are.
   private async planSyncs(
      environmentName: string,
      environment: ApiEnvironment,
   ): Promise<{ environment: ApiEnvironment; plan: SyncPlan | undefined }> {
      refuseNestedSyncs("Connection", environment.connections);
      refuseNestedSyncs("Storage destination", environment.storageDestinations);
      const { syncs, ...rest } = environment;
      if (syncs === undefined) return { environment, plan: undefined };
      return {
         environment: rest,
         plan: await this.syncs.plan(environmentName, syncs),
      };
   }

   /**
    * The tail of every write that may carry syncs, before any package loads:
    * stores the plan when `write` (a create; an update's plan went with its
    * environment change), hands the environment its syncs, and lands their
    * schemas. The stored syncs are read back when `read` (the request carried
    * some, or the environment is just loaded); otherwise the environment's own
    * are used, so a request that carried none reads nothing else. Lands when the
    * request carried syncs or `land`, so a push that repeats an earlier one
    * retries a landing that failed; the environment's receipts keep that from
    * opening a catalog it has landed in, which a host pushing on a loop needs.
    */
   private async settleSyncs(
      environment: Environment,
      plan: SyncPlan | undefined,
      {
         read,
         land,
         write = false,
      }: { read: boolean; land: boolean; write?: boolean },
   ): Promise<void> {
      const added = plan
         ? write
            ? await this.syncs.apply(environment.getEnvironmentName(), plan)
            : plan.added
         : [];
      if (added.length > 0) {
         // Names only: a sync's settings can hold secrets.
         logger.info("Syncs stored", {
            environmentName: environment.getEnvironmentName(),
            added,
         });
      }
      const names = read
         ? await this.publishSyncs(environment)
         : [...environment.syncs()];
      if (land || plan !== undefined) {
         await environment.landSyncs(names, { reopen: added.length > 0 });
      }
   }

   /** Hands the environment the names of its stored syncs, and returns them. */
   private async publishSyncs(environment: Environment): Promise<string[]> {
      const names = await this.syncs.names(environment.getEnvironmentName());
      environment.setSyncs(names);
      return names;
   }

   /** Creates the schemas of the environment's stored syncs where its landing connections read them. */
   private async landSyncs(environment: Environment): Promise<void> {
      await environment.landSyncs(await this.publishSyncs(environment));
   }

   /**
    * The id of an environment's catalog row: the loaded environment's own, or,
    * for one not yet bound, its row read by name.
    */
   private async catalogIdOf(
      environment: Environment,
      environmentName: string,
   ): Promise<string> {
      const id =
         environment.catalogId() ??
         (
            await this.storageManager
               .getRepository()
               .getEnvironmentByName(environmentName)
         )?.id;
      if (!id) {
         throw new Error(
            `Environment "${environmentName}" not found in database`,
         );
      }
      return id;
   }

   /**
    * One environment request's change, written in one transaction, with the
    * request's syncs when `syncs` is its plan. A failure changes nothing, in the
    * database or (the caller has not applied it yet) in memory, and answers a
    * ConnectionSaveError the caller can retry, or the store's own 400 for a
    * request it refuses.
    */
   private async persistEnvironmentUpdate(
      environmentName: string,
      environmentId: string,
      change: EnvironmentUpdate,
      syncs?: SyncPlan,
   ): Promise<void> {
      try {
         await this.storageManager
            .getRepository()
            .applyEnvironmentChange(environmentId, {
               ...(change.readme !== undefined
                  ? { description: change.readme }
                  : {}),
               ...storedListsOf(change),
               ...(syncs ? { syncs: syncs.decide } : {}),
            });
      } catch (error) {
         // The store refused what the request sent (a secret no key opens): a
         // retry sends the same again.
         if (error instanceof BadRequestError) throw error;
         connectionSaveFailureCounter().add(1, { path: "request" });
         logger.error(
            `Environment "${environmentName}" was not updated: its change could not be saved`,
            {
               environmentName,
               code: errorCodeOf(error),
               ...extractErrorDataFromError(error),
            },
         );
         throw new ConnectionSaveError(
            `Environment "${environmentName}" was not updated: its change could not be saved, and nothing changed. Retry the request.`,
            (change.connections ?? []).map((c) => c.name as string),
         );
      }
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
      // Under the environment's lock: an update, load or create of it in
      // flight finishes first, and none starts until the delete is done.
      return this.withEnvironmentLock(environmentName, () =>
         this.deleteEnvironmentLocked(environmentName),
      );
   }

   /** {@link deleteEnvironment}, holding the environment's lock. */
   private async deleteEnvironmentLocked(
      environmentName: string,
   ): Promise<Environment | undefined> {
      const environment = this.environments.get(
         environmentKeyOf(environmentName),
      );
      if (!environment) {
         return;
      }

      const environmentPath = environment.metadata?.location;
      // Before anything is removed: a folder another environment also
      // serves from is refused, never shared in a delete.
      await this.assertFolderNotShared(environment, environmentPath);
      // Lookups answer 404 from here (composite 1, SD-F7). Then every
      // package is deleted as `DELETE …/packages/{pkg}` deletes it: its
      // runs aborted and settled, and its warehouse tables dropped before
      // anything of it goes, failing closed. A package that cannot be
      // reclaimed fails the environment's delete: the environment returns
      // to live with whatever is left, and a retry finishes it.
      environment.markDeleting(true);
      try {
         // No package write starts from here; one admitted before it (a
         // publish that resolved the environment first) finishes before
         // the packages are listed, so none lands after.
         await environment.drainPackageWrites();
         await this.deleteEveryPackage(environment);
      } catch (error) {
         environment.markDeleting(false);
         throw error;
      }
      // Its node dies once this, and whatever waits on its lock, is done.
      this.environmentNodes.markDeleting(environmentName);

      await environment.closeAllConnections();

      this.environments.delete(environmentKeyOf(environmentName));
      this.versionHolder?.releaseAll(environmentName);
      // The folder goes aside before the row (#2345): a crash or a failed
      // remove after the row must not leave package folders under an
      // environment no row names, which the next boot reads as rows the store
      // lost. Put back when the row's delete fails; a crash between the two
      // is put back at boot (settleDeletedEnvironments).
      const aside = environmentPath
         ? await this.setEnvironmentAside(environmentName, environmentPath)
         : null;
      try {
         await this.deleteEnvironmentFromDatabase(environmentName);
      } catch (error) {
         if (aside && environmentPath) {
            await fs.promises
               .rename(aside, environmentPath)
               .catch((err) =>
                  logger.error(
                     "Could not put back an environment directory after its delete failed",
                     { environmentName, code: errorCodeOf(err) },
                  ),
               );
         }
         throw error;
      }
      // Its row's delete committed: said in the folder set aside, so a boot
      // that finds it left (a failed remove, a crash) removes it whatever
      // the store's log (#2345).
      if (aside) {
         await fs.promises
            .writeFile(path.join(aside, DELETE_COMMITTED), "")
            .catch(() => {});
      }
      const removing = aside ?? environmentPath;
      if (removing) {
         try {
            await fs.promises.rm(removing, {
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

   /**
    * Move an environment's folder to `publisher_data/.deleting/<name>-<uuid>`
    * and return where it went, or null when it is not a folder directly
    * under publisher_data/ or the move failed (the delete then removes it in
    * place, as before).
    */
   private async setEnvironmentAside(
      environmentName: string,
      environmentPath: string,
   ): Promise<string | null> {
      const data = path.join(this.serverRootPath, PUBLISHER_DATA_DIR);
      if (path.resolve(environmentPath) !== path.join(data, environmentName)) {
         return null;
      }
      const aside = safeJoinUnderRoot(
         data,
         DELETING_DIR_NAME,
         `${environmentName}-${crypto.randomUUID()}`,
      );
      try {
         await fs.promises.mkdir(path.dirname(aside), { recursive: true });
         await fs.promises.rename(environmentPath, aside);
         return aside;
      } catch (err) {
         if ((err as NodeJS.ErrnoException).code !== "ENOENT") {
            logger.warn("Could not move an environment directory aside", {
               environmentName,
               code: errorCodeOf(err),
            });
         }
         return null;
      }
   }

   /**
    * Refuse the delete of an environment whose folder is also another
    * registered environment's, or holds it, or lies inside it: 409
    * `ENVIRONMENT_FOLDER_SHARED`. Environments are registered as spelled
    * until 0.28 (SD-Q1), and config may load `Prod` and `prod`, which a
    * case-insensitive file system (macOS's and Windows's defaults) gives one
    * folder; a config `location` may also put one environment's folder
    * inside another's. Deleting one would remove the other's files, its
    * packages' folders included, and leave it registered with its folder
    * gone, so the delete fails closed with nothing removed. Two folders are
    * one when they are one directory on disk (device and inode, read as
    * bigints, which Windows needs), which catches a case-insensitive file
    * system and a symbolic link alike.
    */
   private async assertFolderNotShared(
      environment: Environment,
      environmentPath: string | undefined,
   ): Promise<void> {
      if (!environmentPath) return;
      const own = await folderChain(environmentPath);
      if (own.length === 0) return;
      for (const other of this.environments.values()) {
         if (other === environment) continue;
         const otherPath = other.metadata?.location;
         if (!otherPath) continue;
         const theirs = await folderChain(otherPath);
         if (theirs.length === 0) continue;
         const how =
            own[0] === theirs[0]
               ? "is also"
               : theirs.includes(own[0])
                 ? "holds"
                 : own.includes(theirs[0])
                   ? "lies inside"
                   : undefined;
         if (!how) continue;
         const otherName = other.getEnvironmentName();
         throw new PackageVersionError(
            "ENVIRONMENT_FOLDER_SHARED",
            `Environment ${environment.getEnvironmentName()} was not deleted: its folder ${how} environment ` +
               `${otherName}'s folder${how === "is also" ? " (their names differ only in letter case, and the file system does not tell them apart)" : ""}, ` +
               `so deleting it would delete ${otherName}'s files. Nothing was removed. Remove one of the two from ` +
               `publisher.config.json and restart, or give them folders apart.`,
         );
      }
   }

   /**
    * At boot, after the check for lost rows: each environment folder a
    * delete moved aside. One whose row is still stored (the process stopped
    * before the row's delete) is put back; the rest are removed.
    */
   /**
    * At boot, after the check for lost rows and settleInterruptedWrites
    * decision: each environment create a
    * crash cut while its packages were still under `.creating/`. One whose
    * row was written (cut after the row, before the move) gets its packages
    * moved in, none replacing what is there; one with no row is removed.
    */
   private async settleCreatingEnvironments(): Promise<void> {
      const creating = path.join(
         this.serverRootPath,
         PUBLISHER_DATA_DIR,
         CREATING_DIR_NAME,
      );
      const entries = await fs.promises
         .readdir(creating)
         .catch(() => [] as string[]);
      // A stage whose move failed stays, for the next boot to move in.
      const kept = new Set<string>();
      if (entries.length > 0) {
         const repository = this.storageManager.getRepository();
         const stored = new Map(
            (await repository.listEnvironments()).map((row) => [
               row.name,
               row.id,
            ]),
         );
         for (const entry of entries) {
            // `<name>-<uuid>`: a UUID is 36 characters.
            const name = entry.slice(0, -37);
            const environmentId = name ? stored.get(name) : undefined;
            if (!name || environmentId === undefined) continue;
            const record = await readCreateRecord(path.join(creating, entry));
            // Another create's stage, or one that never reached its row: it
            // goes (the recovery check refused any whose commit is unknown).
            if (record && !createOwnsRow(record, environmentId)) {
               continue;
            }
            try {
               assertSafePackageName(name);
               const environmentPath = path.join(
                  this.serverRootPath,
                  PUBLISHER_DATA_DIR,
                  name,
               );
               const stage = path.join(creating, entry);
               // What the create staged, from its record: a package the cut
               // create already moved in is no longer in the stage.
               if (!record) {
                  throw new Error(`${CREATE_RECORD} cannot be read`);
               }
               await fs.promises.mkdir(environmentPath, { recursive: true });
               const { moved, blocked } = await moveStagedPackages(
                  stage,
                  environmentPath,
                  { keepExisting: true },
               );
               if (blocked.length > 0) {
                  throw new Error(
                     `${blocked.join(", ")} is both staged and in place`,
                  );
               }
               // Their rows, which the cut create never wrote (as
               // writePackageRows would have): the restore below registers
               // stored packages only, so without one a package is unlisted.
               // Every package the create placed, whichever moved it.
               for (const packageName of new Set([
                  ...record.packages,
                  ...moved,
               ])) {
                  assertSafePackageName(packageName);
                  if (
                     await pathPresent(
                        safeJoinUnderRoot(environmentPath, packageName),
                     )
                  ) {
                     await repository.ensurePackage(environmentId, packageName);
                  }
               }
               logger.warn(
                  "Moved in the packages of an environment whose create did not finish",
                  { environmentName: name },
               );
            } catch (err) {
               kept.add(entry);
               logger.error(
                  "Could not move in the packages of an environment whose create did not finish; kept for the next boot",
                  { environmentName: name, code: errorCodeOf(err) },
               );
            }
         }
      }
      // What is left names no environment, and goes.
      for (const entry of entries) {
         if (!kept.has(entry)) await removeSetAside(path.join(creating, entry));
      }
      if (kept.size === 0) await removeSetAside(creating);
   }

   private async settleDeletedEnvironments(): Promise<void> {
      const deleting = path.join(
         this.serverRootPath,
         PUBLISHER_DATA_DIR,
         DELETING_DIR_NAME,
      );
      const entries = await fs.promises
         .readdir(deleting)
         .catch(() => [] as string[]);
      if (entries.length === 0) return;
      const stored = new Set(
         (await this.storageManager.getRepository().listEnvironments()).map(
            (row) => row.name,
         ),
      );
      for (const entry of entries) {
         // `<name>-<uuid>`: a UUID is 36 characters.
         const name = entry.slice(0, -37);
         const target = path.join(
            this.serverRootPath,
            PUBLISHER_DATA_DIR,
            name,
         );
         if (name && stored.has(name)) {
            // Made again meanwhile: both are kept (the boot's check refuses
            // before this runs).
            if (await pathPresent(target)) continue;
            try {
               assertSafePackageName(name);
               await fs.promises.rename(path.join(deleting, entry), target);
               logger.warn(
                  "Put back an environment directory whose delete did not finish",
                  { environmentName: name },
               );
               continue;
            } catch (err) {
               logger.error("Could not put back an environment directory", {
                  environmentName: name,
                  code: errorCodeOf(err),
               });
               continue;
            }
         }
         await removeSetAside(path.join(deleting, entry));
      }
   }

   /**
    * An environment delete's step (c): delete each of its packages, fail
    * closed, as a package delete does: every package registered, every
    * package row, and every package a run record still names (the owed runs
    * of a package deleted before), so nothing it owns outlives it. Throws
    * `DELETE_INCOMPLETE` naming the environment when one cannot be.
    */
   private async deleteEveryPackage(environment: Environment): Promise<void> {
      // Listed again until a listing finds no name not yet deleted: a
      // package a listing missed is deleted by the next. A name listed
      // again (an orchestrated run's record, which the reclaim keeps) is
      // not deleted twice.
      let done = new Set<string>();
      for (;;) {
         const deleted = await this.deleteEveryPackageOnce(environment, done);
         if (deleted.size === 0) return;
         done = new Set([...done, ...deleted]);
      }
   }

   /**
    * One listing of {@link deleteEveryPackage}: deletes each package found
    * that `done` does not hold, and returns the names it deleted.
    */
   private async deleteEveryPackageOnce(
      environment: Environment,
      done: ReadonlySet<string>,
   ): Promise<Set<string>> {
      const deletedNow = new Set<string>();
      const environmentName = environment.getEnvironmentName();
      const repository = this.storageManager.getRepository();
      const row = await repository.getEnvironmentByName(environmentName);
      // One spelling per folded name (SD-A6): the registered one, else the
      // row's, else the first run record's. Another spelling of it, which
      // only a run record can hold (one written before 0.27), would fail
      // the delete's spelling check on every retry, so its runs are
      // reclaimed under that name, under the package's lock, instead.
      const spelled = new Map<string, string>();
      const variants: string[] = [];
      const add = (name: string) => {
         const key = packageKeyOf(name);
         const held = spelled.get(key);
         if (held === undefined) spelled.set(key, name);
         else if (held !== name && !variants.includes(name)) {
            variants.push(name);
         }
      };
      environment.registeredPackageNames().forEach(add);
      if (row) {
         for (const pkg of await repository.listPackages(row.id)) {
            add(pkg.name);
         }
         for (const run of await repository.listEnvironmentMaterializations(
            row.id,
         )) {
            add(run.packageName);
         }
      }
      const steps = [
         ...[...spelled.values()].map((name) => ({ name, variant: false })),
         ...variants.map((name) => ({ name, variant: true })),
      ].sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0));
      for (const { name: packageName, variant } of steps) {
         if (done.has(packageName)) continue;
         deletedNow.add(packageName);
         try {
            if (variant) {
               await environment.withPackageLock(packageName, async () => {
                  await this.hooks.packageReclaim?.(environment, packageName);
               });
               continue;
            }
            await environment.deletePackage(packageName, {
               removeRecords: () =>
                  this.deletePackageFromDatabase(environmentName, packageName),
            });
         } catch (error) {
            if (
               error instanceof PackageVersionError &&
               error.reason === "DELETE_INCOMPLETE"
            ) {
               throw new PackageVersionError(
                  "DELETE_INCOMPLETE",
                  `Environment ${environmentName} was not deleted: ${error.message} ` +
                     `The packages deleted before it stay deleted; delete the environment again to finish.`,
               );
            }
            throw error;
         }
      }
      return deletedNow;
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
      // Redacted: a signed link's userinfo, query and fragment are credentials.
      logger.error(
         `Failed to download or mount location "${redactLocation(location)}"`,
         extractErrorDataFromError(error),
      );
      // What a request for the package would be answered: a refusal's own words, and for a failure it cannot place a fixed text, never git's or an SDK's, which can name this server's paths (the log above has them).
      const message = redactSecrets(
         String(
            internalErrorToHttpError(error as Error, { log: false }).json
               .message,
         ),
         "operator",
      );
      for (const packageName of packageNames) {
         mountErrors.set(packageName, message);
      }
   }

   /**
    * Serve each of `roots` (package name to source directory) from where it
    * is. One whose directory cannot be read is recorded as its load error.
    */
   private async setLiveRoots(
      environment: Environment,
      roots: ReadonlyMap<string, string>,
   ): Promise<void> {
      for (const [packageName, root] of roots) {
         try {
            await environment.setLiveRoot(packageName, root);
            if (!(await fs.promises.stat(root)).isDirectory()) {
               throw new Error(`${root} is not a directory`);
            }
         } catch (error) {
            environment.setPackageMountError(
               packageName,
               `Watch mode could not read the package's source directory: ${errMessage(error)}`,
            );
         }
      }
   }

   /**
    * On a boot that does not watch the environment, publish each configured
    * local package that an earlier boot left with no version and no files
    * under the environment's folder, as the version its publisher.json
    * declares, as a first boot publishes it:
    *
    *  - One only a watched boot ever served has a row (in `stored`) and no
    *    folder, since a watched package is read from its source directory.
    *  - One whose first publish failed has an empty folder and, unless a
    *    watched boot also served it, no row (#3092).
    *
    * One with neither a row nor a folder was deleted, or added to the config
    * since the first boot, and stays absent.
    */
   private async publishUnplacedConfigured(
      environment: Environment,
      packages: ProcessedEnvironment["packages"] | undefined,
      stored: ReadonlySet<string>,
   ): Promise<void> {
      const versions = environment.getVersionService();
      if (
         !versions ||
         !packages ||
         this.inPlaceEnvs.has(environment.getEnvironmentName())
      ) {
         return;
      }
      const unplaced: ProcessedEnvironment["packages"] = [];
      for (const pkg of packages) {
         if (!isLocalPath(pkg.location) || environment.isLive(pkg.name)) {
            continue;
         }
         // A placed package (versions, a copy, an older release's link)
         // has files in its folder: only one without is read from the
         // database.
         const folder = await Promise.resolve()
            .then(() =>
               packageFolderState(
                  safeJoinUnderRoot(environment.getEnvironmentPath(), pkg.name),
               ),
            )
            .catch(() => "missing" as const);
         if (folder === "placed") continue;
         if (folder === "missing" && !stored.has(pkg.name)) continue;
         try {
            if (await versions.hasVersionRecords(pkg.name)) continue;
         } catch (error) {
            // Its records could not be read: the environment's other
            // packages still load. A transient error is left to the
            // package's own load to report; any other is its load error.
            const message = redactSecrets(
               `Could not read the package's versions to publish it: ${errMessage(error)}`,
               "operator",
            );
            logger.warn(message, {
               environmentName: environment.getEnvironmentName(),
               packageName: pkg.name,
            });
            if (!isTransientDatabaseError(error)) {
               environment.setPackageMountError(pkg.name, message, error);
            }
            continue;
         }
         unplaced.push(pkg);
      }
      if (unplaced.length === 0) return;
      logger.info(
         "Publishing configured packages that have no published version and no files in the server root",
         {
            environmentName: environment.getEnvironmentName(),
            packages: unplaced.map((pkg) => pkg.name),
         },
      );
      await this.publishConfiguredPackages(environment, unplaced);
   }

   /**
    * The configured packages of a watched environment that are served from
    * their source directories: each local location that is not an archive,
    * by package name. One that is not a readable directory is set by
    * setLiveRoots as that package's load error, so a watched boot never
    * quietly serves a version an earlier boot published in its place.
    */
   private async configuredLiveRoots(
      environmentName: string,
      packages: readonly { name?: string; location?: string }[] | undefined,
   ): Promise<Map<string, string>> {
      const roots = new Map<string, string>();
      if (!this.inPlaceEnvs.has(environmentName)) return roots;
      for (const pkg of packages ?? []) {
         if (!pkg.name || !pkg.location) continue;
         if (!isLocalPath(pkg.location) || pkg.location.endsWith(".zip")) {
            continue;
         }
         roots.set(pkg.name, this.resolveLocalPath(pkg.location));
      }
      return roots;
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
      // The ref each package's GitHub clone came from (PackageFetched.gitRef).
      const gitRefs = new Map<string, string>();
      // A watched package's source directory, served where it is.
      const liveRoots = new Map<string, string>();

      await fs.promises.mkdir(absoluteTargetPath, { recursive: true });

      const named = refusePackageList(environmentName, packages);

      // Grouped by location so each is downloaded once.
      const locationGroups = new Map<
         string,
         Array<{ name: string; location: string }>
      >();

      for (const _package of named) {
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
         const locationHash = short(sha256Hex(groupedLocation), 16);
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
            const { gitRef } = await this.downloadOrMountLocation(
               groupedLocation,
               tempDownloadPath,
               environmentName,
               "shared",
               packagesForLocation.map((p) => p.name),
            );
            if (gitRef !== undefined) {
               for (const p of packagesForLocation) gitRefs.set(p.name, gitRef);
            }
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
                     // location can reach the watched branch.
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
                  // Watch mode serves a local-dir package from its source
                  // directory, where it is, so source edits live-reload:
                  // nothing is placed under the environment. Not an archive:
                  // its extracted copy is removed after this loop.
                  const isLive =
                     this.inPlaceEnvs.has(environmentName) &&
                     isLocalPath(_package.location) &&
                     !isLocalArchive;
                  if (isLive) {
                     liveRoots.set(packageDir, path.resolve(sourcePath));
                     logger.info(
                        `Watch mode: package "${packageDir}" is served from its source directory "${path.resolve(sourcePath)}" (${++mountedCount}/${totalPackages})`,
                     );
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

      return { path: absoluteTargetPath, mountErrors, gitRefs, liveRoots };
   }

   private async downloadOrMountLocation(
      location: string,
      targetPath: string,
      environmentName: string,
      packageName: string,
      packageNames?: string[],
   ): Promise<PackageFetched> {
      const selected = this.packageSources.forConfiguredLocation(
         location,
         targetPath,
      );
      if (!selected) {
         const named = redactLocation(location);
         const errorMsg = `Invalid package path: "${named}". Must be an absolute mounted path or a GCS, S3, Azure Blob Storage or GitHub URI, or an https URL of a .zip.`;
         logger.error(errorMsg, { environmentName, location: named });
         throw new PackageNotFoundError(errorMsg);
      }
      try {
         logger.info(selected.starting);
         return (
            (await selected.source.fetch(selected.location, targetPath, {
               environmentName,
               packageName,
               progress: { environmentName, packageNames },
            })) ?? {}
         );
      } catch (error) {
         const errorData = extractErrorDataFromError(error);
         logger.error(
            `Failed to ${selected.action} "${selected.subject}"`,
            errorData,
         );
         // A location that failed to fetch keeps its own class, and any other
         // failure its own too: 404 means only that the environment does not
         // hold the package, which a bug or a disk fault is not.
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
         // package instead, as a plain failure of the server's own.
         if (selected.source === this.packageSources.local) {
            throw new Error(
               `Failed to ${selected.action} for package "${packageName}"`,
               { cause: error },
            );
         }
         throw error;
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
      repository.deleteVersionContract &&
      repository.getVersionInputChecks &&
      repository.putVersionInputChecks
      ? (repository as VersionContractStore)
      : undefined;
}

/**
 * What is at a package's folder. `placed` is anything but nothing or an empty
 * directory: version folders, a copy, or an older release's link, which is
 * never followed. A directory that cannot be listed counts as placed, since
 * what it holds is unknown.
 */
async function packageFolderState(
   target: string,
): Promise<"missing" | "empty" | "placed"> {
   const stat = await fs.promises.lstat(target).catch(() => undefined);
   if (!stat) return "missing";
   if (!stat.isDirectory()) return "placed";
   return fs.promises.readdir(target).then(
      (entries) => (entries.length === 0 ? "empty" : "placed"),
      () => "placed",
   );
}

/** Whether anything, a dangling link included, is at `target`. */
async function pathPresent(target: string): Promise<boolean> {
   return fs.promises
      .lstat(target)
      .then(() => true)
      .catch(() => false);
}

/**
 * Refuse a boot whose config or store holds, in one environment, two packages
 * whose names differ only in letter case (SD-A6). A package is keyed by its
 * folded name, and on a case-insensitive file system the two share one
 * folder, so neither can be served safely. No package row or file is
 * changed: the operator removes or renames one and starts again.
 */
function refuseCaseVariantPair(
   where: string,
   environment: string,
   pair: string[],
): never {
   throw new Error(
      `Environment ${environment} ${where} two packages whose names differ only in letter case, ` +
         `${pair[0]} and ${pair[1]}. A package is identified by its name in any case, and on a ` +
         `case-insensitive file system the two would share one folder. Remove or rename one ` +
         `of them, then start the server again.`,
   );
}

/**
 * Refuse a boot whose config declares two environments whose names differ
 * only in letter case: on a case-insensitive file system both resolve to one
 * directory, and share its files. Run before the store opens; nothing is
 * changed, and the operator renames or removes one and starts again.
 */
function refuseCaseVariantConfigEnvironments(
   config: ProcessedPublisherConfig,
): void {
   const pair = caseVariantPairOf(config.environments.map((e) => e.name));
   if (pair) {
      throw new Error(
         `publisher.config.json declares two environments whose names differ only in letter case, ` +
            `${pair[0]} and ${pair[1]}. On a case-insensitive file system the two would share one ` +
            `directory. Remove or rename one of them, then start the server again.`,
      );
   }
}

/** The config's half of {@link refuseCaseVariantPair}, run before the store opens. */
function refuseCaseVariantConfigPackages(
   config: ProcessedPublisherConfig,
): void {
   // Two entries with one name are one environment: their packages are
   // checked together. Environment names are not folded.
   const packagesOf = new Map<string, string[]>();
   for (const environment of config.environments) {
      packagesOf.set(environment.name, [
         ...(packagesOf.get(environment.name) ?? []),
         ...environment.packages.map((p) => p.name),
      ]);
   }
   for (const [environment, names] of packagesOf) {
      const pair = caseVariantPairOf(names);
      if (pair) {
         refuseCaseVariantPair(
            "in publisher.config.json declares",
            environment,
            pair,
         );
      }
   }
}

/** The store's half of {@link refuseCaseVariantPair}, run before any restore. */
async function refuseCaseVariantStorePackages(
   repository: ResourceRepository,
): Promise<void> {
   for (const row of await repository.listEnvironments()) {
      const packages = await repository.listPackages(row.id);
      const pair = caseVariantPairOf(packages.map((p) => p.name));
      if (pair) refuseCaseVariantPair("in publisher.db holds", row.name, pair);
   }
}

/**
 * Warn, code `store_environment_name_case_variant`, for each pair of
 * environments the store holds whose names differ only in letter case (rows
 * an earlier release wrote from a config pair). The boot goes on. Where the
 * file system does not tell the two apart, it can then fail with
 * `store_rows_missing`, since they share one folder.
 */
async function warnOnCaseVariantStoreEnvironments(
   repository: ResourceRepository,
): Promise<void> {
   const seen: string[] = [];
   for (const row of await repository.listEnvironments()) {
      const variant = caseVariantOf(row.name, seen);
      if (variant !== undefined) {
         logger.warn(
            `The store holds two environments whose names differ only in letter case, ${variant} and ${row.name}. Where the file system tells the names apart, both are served: to clear the pair, delete the one that publisher.config.json does not name (DELETE /api/v0/environments/<name>). Where it does not, as by default on macOS and Windows, they share one directory, and the start can fail with store_rows_missing: to clear the pair, start once with --init, which resets the store and everything created through the API.`,
            {
               code: "store_environment_name_case_variant",
               environments: [variant, row.name],
            },
         );
      }
      seen.push(row.name);
   }
}

/**
 * Refuse an environment create whose package list names two packages whose
 * names differ only in letter case (SD-A6): 409 `PACKAGE_NAME_CASE_CONFLICT`, as a publish of
 * either beside the other is.
 */
function refuseCaseVariantPackageList(packages: { name?: string }[]): void {
   const pair = caseVariantPairOf(
      packages.flatMap((p) => (p.name === undefined ? [] : [p.name])),
   );
   if (pair) {
      throw new PackageVersionError(
         "PACKAGE_NAME_CASE_CONFLICT",
         `Packages ${pair[0]} and ${pair[1]} differ only in letter case, and the two would share a folder on a case-insensitive file system. Keep one of them, or rename one so the names differ in more than case.`,
      );
   }
}

/**
 * The on-disk identity (device and inode) of `folder` and of each folder
 * above it, nearest first, so one folder lying inside another is found
 * whatever the case or the links in its path. Empty when `folder` is not
 * there.
 */
async function folderChain(folder: string): Promise<string[]> {
   const chain: string[] = [];
   let at: string;
   try {
      // Its real path, so the folders above it are the real ones.
      at = await fs.promises.realpath(folder);
   } catch {
      return [];
   }
   for (;;) {
      try {
         const stat = await fs.promises.stat(at, { bigint: true });
         chain.push(`${stat.dev}:${stat.ino}`);
      } catch {
         if (chain.length === 0) return [];
      }
      const parent = path.dirname(at);
      if (parent === at) return chain;
      at = parent;
   }
}
