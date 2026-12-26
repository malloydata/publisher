// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { PackageFetched } from "../package_sources";
import { recordDeprecatedFindings } from "../../deprecations/deprecation_notes";
import type { InputVerdict } from "../inputs/refusal";
import { decodeCheckState, encodeCheckState } from "../inputs/check_state";
import {
   coverVerdict,
   ownRefusalOf,
   refusesAnyNew,
   type InputCheckState,
} from "../inputs/verdict";
import { type BindingRecord, recordVerdicts } from "../inputs/binding_record";
import { settings } from "../../settings";
import {
   contractForms,
   ContractTypeUncheckedError,
   type DecodedContract,
   decodeContractInputs,
   inferredContractsOf,
   inputRowsOf,
   type PackageLoadInputs,
} from "../inputs/contract";
import {
   assertContractLocationAllowed,
   contractLoadInputs,
   readContractLocation,
   type LocationContract,
} from "../inputs/contract_location";
import { sameContractInputs } from "../inputs/contract";
import {
   inputCheckMode,
   statusFinding,
   type LoadFinding,
} from "../inputs/binding_check";
import type {
   CapturedVersionContract,
   LastCompile,
   PackageListRecord,
   ReadOutcome,
   ResourceRepository,
   StoredVersionContract,
   VersionContractStore,
} from "../../storage/DatabaseInterface";
import type { TransactionQueries } from "../../storage/duckdb/DuckDBConnection";
import {
   type DigestPeers,
   digestSharedConnections,
} from "../connections/connection_digest_peers";
import { managedScopeOf } from "../connections/types/ducklake_catalog";
import { isUnderStorageLocation } from "../../driver_errors";
import type { GivenValue } from "@malloydata/malloy";
import { recordAnnotationFindings } from "../../materialization_metrics";
import { isUnderPublicDir, reportWritePathProblem } from "../reports/report";
import {
   lazyCounter,
   resetInstrumentsForTesting,
   withoutMetrics,
   withSpan,
} from "../../telemetry";
import { measurePackageOperation } from "../../package_load_metrics";
import { AsyncLocalStorage } from "async_hooks";
import crypto from "crypto";
import * as fs from "fs";
import * as path from "path";
import { components } from "../../api";
import {
   INDEX_MODEL_NAME,
   normalizeModelPath,
   README_NAME,
   PACKAGE_INSTALL_RECORDS_DIR,
   MAX_CONCURRENT_DRY_RUNS,
} from "../../constants";
import {
   BadRequestError,
   BuildPlanRefreshingError,
   ConflictError,
   ConnectionNotFoundError,
   DatabaseBusyError,
   DestinationNotFoundError,
   DryRunCapacityError,
   EnvironmentNotFoundError,
   type ExtractDeclarationFinding,
   ExtractDeclarationsRefusedError,
   InputsGenerationStaleError,
   ContractLocationNotAllowedError,
   CompileSupersededError,
   InputsRefusedError,
   InvalidModelPathError,
   AdmissionRefusedError,
   ManifestBindFailedError,
   PackageAdmissionRefusedError,
   PackageNotFoundError,
   PackageVersionError,
   ServiceUnavailableError,
   WriteRollbackFailedError,
   WriteRolledBackError,
   WriteVerifyError,
   withFilesystemPath,
   PackageLoadTimeoutError,
} from "../../errors";
import { logger } from "../../logger";
import { externalEnv } from "../../settings/external";
import { errorCodeOf } from "../../error_code";
import { syncDirectory, writeFileDurably } from "../core/durable_file";
import { withPackageRelativeErrors } from "../../package_relative_text";
import { redactLocation, redactSecrets } from "../../redaction";
import {
   isTransientDatabaseError,
   TransientTableReadError,
} from "../../transient_database_errors";
import {
   TransientRetries,
   type TransientFailure,
} from "../package/transient_retry";
import {
   mergeConnectionUpdate,
   toPublicConnection,
   toPublicConnections,
} from "../connections/connection_public_view";
import { recordManifestBind } from "../../materialization_metrics";
import { PackageNode, PackageRegistry, type VersionSlot } from "./package_node";
import type { VersionCleanupEvent } from "./version_slot";
import {
   decodeOwner,
   encodeOwner,
   isHostOwner,
   LEGACY_HOST,
   ownerPolicy,
   sameOwner,
   STANDALONE,
   type VersionOwner,
} from "../versions/version_owner";
import { packageKeyOf, type PackageKey } from "../core/registry_keys";
import { retireDuckDBFile } from "../duckdb/duckdb_instance_sharing";
import {
   assertSafeEnvironmentPath,
   assertSafePackageName,
   assertSafeRelativeModelPath,
   caseVariantOf,
   safeJoinUnderRoot,
} from "../../path_safety";
import {
   FreshnessManifest,
   ManifestEntry,
   entryDestination,
} from "../materialization/domain/types";
import {
   confinedPackagePath,
   errMessage,
   ImportOutsidePackageError,
} from "../../utils";
import { isDeepStrictEqual } from "util";
import { pathToFileURL } from "url";
import {
   assembleOverDestinations,
   buildEnvironmentMalloyConfig,
   EnvironmentMalloyConfig,
   InternalConnection,
} from "../connections/connection";
import {
   getStaticConnectionAttributes,
   PACKAGE_SANDBOX_CONNECTION,
   storageDestinationRoot,
   processStorageDestinations,
   processStorageDestinationsOrThrow,
   storageDestinationsEqual,
} from "../connections/connection_config";
import {
   fetchManifestEntries,
   isTransientManifestFetchError,
   MANIFEST_FETCH_TIMEOUT_MS,
   ManifestUnusableError,
   splitManifestEntries,
   type FetchedManifest,
   type ManifestPreread,
} from "../materialization/run/manifest_loader";
import {
   classifyFetchFailure,
   readableManifestLocation,
} from "../package_sources/https_fetch";
import type { RunManifestLoad } from "../materialization/domain/types";
import { BindingCoordinator } from "./binding/binding_coordinator";
import { BindingSources } from "./binding/binding_sources";
import type { KeptTable } from "../materialization/domain/types";
import type { ConnectionsAt, RegisteredManifest } from "../materialization";
import { ApiConnection } from "../package/model";
import {
   destinationOverlaps,
   extractSchemasCurrent,
   refuseListedDestinationSchema,
} from "../connections/destination_overlap";
import {
   createSyncSchemas,
   landingSchemas,
   type LandedSchemas,
   type LandingSchemas,
} from "../syncs/sync_schemas";
import {
   BUILD_PLAN_REFRESH_WAIT_MS,
   type PackageMaterialization,
   SimulationCache,
   simulateBuild,
   simulationNoteMessage,
   snapshotsChangingTables,
} from "../materialization";
import {
   ownedDuckDBCallsInFlight,
   ownsUnopenedDuckDBConnection,
} from "../duckdb/duckdb_hard_close";
import { Package, type InputCheck } from "../package/package";
import { applyLoadGates } from "../package/package_load_gates";
import {
   declaredPackageScope,
   readPackageManifest,
} from "../core/package_manifest";
import type { ExtractEnvironment } from "../extracts/extract_binding";
import { describeExtractColumns } from "../extracts/describe_extract";
import { resolvePatchedSettings } from "../package/package_patch";
import { environmentResource, packageResource } from "../core/api_resource";
import {
   parsePackageName,
   type PackageName,
   VersionRef,
} from "../core/identity";
import {
   isProxyDestination,
   refuseUnderSimulation,
   simulationActive,
} from "../core/simulation";
import {
   callerVisibleMessage,
   compileFailureOf,
   type FailedCompile,
   type UnreadCompile,
} from "../core/last_compile";
import { type PackageListEntry, packageListEntryOf } from "./package_list";
import {
   PackageLifecycle,
   type PackageInfo,
   type PackageLifecycleEvent,
   type LoadScope,
   PackageLoadTracker,
   type StaleCompileError,
} from "../package/package_lifecycle";
import { trackBackgroundWork } from "../core/background_work";
import type { PackageMemoryGovernor } from "../package/package_memory_governor";
import {
   compileSource,
   type CompileScope,
   type CompileSourceResult,
} from "../compile/compile_source";
import { type OverlayFile } from "../compile/request_overlay";

export {
   COMPILE_SCOPES,
   packageRelativeModelPath,
   type CompileScope,
   type TaggedLogMessage,
} from "../compile/compile_source";
import {
   backoffAfter,
   type ConfiguredPublishRetry,
} from "../package/configured_publish_retry";
import { InputCheckQueue } from "./input_check_queue";
import {
   type PlanRefreshOutcome,
   PlanRefreshQueue,
} from "./plan_refresh_queue";
import {
   type SlotLock,
   VersionRegistry,
   VersionService,
} from "../versions/version_service";
import type { UnloadCause } from "../versions/version_cache";
import { versionSpellingKey } from "../../semver";
import { isVersionFault } from "../versions/load_fault";
import { decodeVersionFiles } from "../versions/version_file_hashes";
import { StatusSnapshot } from "./status_snapshot";
import {
   reportSimulationFinished,
   type SimulationReport,
} from "./simulation_report";
import {
   extractStatusesOf,
   materializationDigestOf,
   servingVerdicts,
} from "./status_projection";
import {
   holdsIncompleteUpstreamCheck,
   QUERY_RECHECK_INTERVAL_MS,
   REFUSED_RECHECK_BASE_MS,
   REFUSED_RECHECK_CONCURRENCY,
   REFUSED_RECHECK_MAX_MS,
   refusedRecheckDelay,
   StaleRecheckError,
} from "./refusal_recheck";
import { recordedInliningLimit } from "../connections/types/ducklake_inlining";
import { getPackageLoadWorkerCount } from "../package/load/package_load_pool";
import {
   PENDING_PLACEMENTS_DIR,
   placeableTree,
   readManifestVersion,
   VersionStore,
} from "../versions/version_store";
import {
   commitLoad,
   enterLoadPhase,
   loadCancelledByClient,
   logLoadFailure,
   outsideAnyLoad,
   outsideLoadSignal,
   packageLoadSignal,
   runExclusiveUnlessAborted,
   throwIfLoadAborted,
   waitUnlessAborted,
   withPackageLoadDeadline,
} from "../sessions/package_load_deadline";
import { Lock, locks } from "../locks";
import {
   ownedVersionOf,
   ServingReader,
   servingReaderOf,
} from "../materialization/domain/serving_line";
import { assertTestSeam } from "../../test_seam";
import { canonicalJson, sha256Hex } from "../address/digest";
import {
   storedIdentity,
   UnknownConnectionKeys,
} from "../address/stored_identity";

/**
 * Sibling dirs under `environmentPath` that keep long downloads off the
 * per-package mutex:
 *
 *  - `.staging/<pkg>-<uuid>/` — a download in progress, renamed to the
 *    canonical path under the lock once complete.
 *  - `.retired/<pkg>-<uuid>/` — the previous canonical tree, renamed aside
 *    during a delete, or once a swap commits, and removed after the lock is
 *    released.
 *  - `.restoring/<uuid>/` — a previous tree an install has not committed
 *    past: its `package` file names the package, and the tree is renamed to
 *    its `tree/` before the candidate moves in, and stays there through the
 *    candidate's load, gates and bind and any rollback, so a crash before
 *    the install commits, or before a rollback's tree lands at the canonical
 *    path, is finished at the next boot
 *    ({@link Environment.sweepStaleInstallDirs}), which puts it back. A
 *    namespace of its own, so no ordinary retirement reads as a restore, and
 *    a name that does not grow with the package's.
 *
 * Dot-prefixed so anything that walks an environment for packages never finds
 * a half-downloaded or superseded copy.
 */
export const STAGING_DIR_NAME = ".staging";

/**
 * How many versions' last-bound manifests an environment keeps for the
 * fetch fallback (fetchVersionManifest); the least recently bound go first.
 */
const MAX_LAST_BOUND_MANIFESTS = 256;
/** The bytes of every kept record together, whatever their count: an https manifest read is capped at 64 MiB, other schemes' are not, and the memory governor does not see these. */
const MAX_KEPT_MANIFEST_BYTES = 256 * 1024 * 1024;
/**
 * How many connection edits' changed names an environment keeps, so a load
 * that edits overtook re-derives its plan for every one of them
 * (Environment.connectionsChangedSince). A load overtaken by more edits than
 * this re-derives whatever its plan builds on.
 */
const CONNECTION_CHANGES_KEPT = 64;
const RETIRED_DIR_NAME = ".retired";
/** A configured location's shared download and its archive beside it (EnvironmentStore's `.temp_<sha16(location)>`): a signed location changes, so a crashed one is never reused. */
const CONFIGURED_DOWNLOAD_NAME = /^\.temp_[0-9a-f]{16}(\.zip)?$/;
/**
 * Under `.staging/`: one file per package delete under way, at
 * `.deleting/<pkg>`, holding the name of the `.retired/` entry its folder
 * goes to. Written before the folder goes aside and removed once its rows'
 * delete committed or the folder is back (#2345): the boot settles each one
 * left (settlePackageDeletes), and the sweep keeps it and its entry until
 * then. A `.retired/` entry no intent names is no delete's.
 */
const PACKAGE_DELETES_DIR = path.join(STAGING_DIR_NAME, ".deleting");
/**
 * In a `.retired/<name>.duckdb-<uuid>/` entry: the deleted DuckDB files not
 * yet moved into it, written before the move and removed once it is done,
 * so a restart finishes a move the process did not (resumePendingDuckDBMoves).
 */
const PENDING_DUCKDB_MOVE = "pending-move.json";

/**
 * Move a deleted DuckDB connection's files (by name, directly under the
 * environment) into `retiredDir`, recording the move there first and
 * clearing the record once it is done. Both files or the move fails, and is
 * retried: a WAL left in place would replay into a new database.
 */
async function moveDeletedDuckDBFiles(
   environmentPath: string,
   retiredDir: string,
   files: readonly string[],
): Promise<void> {
   await fs.promises.mkdir(retiredDir, { recursive: true });
   // The entry itself, so the record renamed into it survives a power loss.
   await syncDirectory(path.dirname(retiredDir));
   const marker = safeJoinUnderRoot(retiredDir, PENDING_DUCKDB_MOVE);
   // Written aside, flushed, and renamed over the record, so a stop
   // mid-write (a retry's included) or a power loss never leaves a record
   // the next start cannot read.
   const written = safeJoinUnderRoot(
      retiredDir,
      `${PENDING_DUCKDB_MOVE}.${crypto.randomUUID()}.tmp`,
   );
   try {
      const handle = await fs.promises.open(written, "w");
      try {
         await handle.writeFile(JSON.stringify({ files }), "utf-8");
         await handle.sync();
      } finally {
         await handle.close();
      }
      await fs.promises.rename(written, marker);
      await syncDirectory(retiredDir);
   } catch (error) {
      await fs.promises.rm(written, { force: true }).catch(() => {});
      throw error;
   }
   for (const name of files) {
      try {
         await fs.promises.rename(
            safeJoinUnderRoot(environmentPath, name),
            safeJoinUnderRoot(retiredDir, name),
         );
      } catch (error) {
         if ((error as NodeJS.ErrnoException).code !== "ENOENT") {
            throw error;
         }
      }
   }
   await fs.promises.rm(marker, { force: true });
}

/** The file names a pending-move record lists: plain names, never a path. */
function parsePendingDuckDBMove(text: string): string[] {
   const parsed = JSON.parse(text) as { files?: unknown };
   const files = Array.isArray(parsed.files) ? parsed.files : [];
   const names = files.filter(
      (name): name is string =>
         typeof name === "string" &&
         name.endsWith(".duckdb") !== name.endsWith(".duckdb.wal") &&
         path.basename(name) === name &&
         !name.startsWith("."),
   );
   if (names.length === 0) throw new Error("no file names");
   return names;
}
/**
 * What a published version's load that the deadline refused leaves behind
 * when it stored the contract it captured (keepVersionContract).
 */
function storedCaptureRetained(versionId: string): string {
   return `version ${versionId}'s input contract, captured by this load, was stored before the deadline passed, and stays`;
}

/** Where an install's rollback puts a tree it is bringing back (see above). */
const RESTORING_DIR_NAME = ".restoring";
/** In a `.restoring/<uuid>/` entry: the file naming the package. */
const RESTORING_PACKAGE_FILE = "package";
/** In a `.restoring/<uuid>/` entry: the tree being brought back. */
const RESTORING_TREE_DIR = "tree";
/**
 * In a `.restoring/<uuid>/` entry: written once the install committed past
 * the tree, so a boot removes the entry rather than put the tree back when
 * the install could not move it on or remove it.
 */
const RESTORING_COMMITTED_FILE = "committed";

// A version's rebind that answers 503 (its compile workers are busy) is tried
// this many times, waiting this long times the attempt between tries.
const REBIND_ATTEMPTS = 3;
const REBIND_RETRY_MS = 500;

/** The work a transient failure is tracked for ({@link TransientRetries}). */
type TransientWork = "load" | "rebind" | "bind";

/** An error's text, its credentials masked: it reaches `/status`. */
function errorText(error: unknown): string {
   return redactSecrets(errMessage(error));
}

/** The earlier of two times, either of which may be absent. */
function earliest(
   a: number | undefined,
   b: number | undefined,
): number | undefined {
   if (a === undefined) return b;
   if (b === undefined) return a;
   return Math.min(a, b);
}

/** A load of this copy: of its version when it is one, else of its package. */
function versionScope(pkg: Package): LoadScope | undefined {
   const versionId = pkg.getVersionId();
   return versionId !== undefined ? { versionId } : undefined;
}

/** One piece of work's key in {@link TransientRetries}. */
function transientKey(
   work: TransientWork,
   packageName: string,
   versionId?: string,
): string {
   return JSON.stringify([work, packageName, versionId ?? null]);
}

function parseTransientKey(key: string): {
   work: TransientWork;
   packageName: string;
   versionId?: string;
} {
   const [work, packageName, versionId] = JSON.parse(key) as [
      TransientWork,
      string,
      string | null,
   ];
   return { work, packageName, ...(versionId ? { versionId } : {}) };
}

/**
 * A first load, a version's rebind or a manifest bind that a transient
 * error stopped on every attempt the retries allow: what `/status` reports
 * under `loadErrors` with `transient: true`. `serving` when the package (or
 * version) still serves, from its previous binding or live.
 */
export interface ExhaustedTransientFailure {
   packageName: string;
   versionId?: string;
   work: TransientWork;
   serving: boolean;
   failure: TransientFailure;
}

type ApiPackage = components["schemas"]["Package"];
type ApiPackageStatus = components["schemas"]["PackageStatus"];
type ApiPackageStatusEntry = components["schemas"]["PackageStatusEntry"];
type ApiPackageServingState = components["schemas"]["PackageServingState"];
type ApiNotLoadedReason = components["schemas"]["VersionNotLoadedReason"];
type ApiEnvironment = components["schemas"]["Environment"];
type RetiredConnectionGeneration = {
   label: string;
   releaseConnections: () => Promise<void>;
   timer?: ReturnType<typeof setTimeout>;
};

const RETIRED_CONNECTION_DRAIN_MS = 30_000;

/**
 * The only storage-destination fields any read reports, so a reader never sees
 * warehouse credentials. Also identifies a write entry that only references a
 * stored destination (see {@link Environment.setStorageDestinations}).
 */
const DESTINATION_READ_FIELDS: ReadonlySet<string> = new Set([
   "name",
   "type",
   "resource",
]);

const getQueryAdmissionRejectionsCounter = lazyCounter(
   "publisher_query_admission_rejections_total",
   "Queries rejected with 503 because Environment.assertCanAdmitQuery() observed memory back-pressure",
);
const getPackageAdmissionRejectionsCounter = lazyCounter(
   "publisher_package_admission_rejections_total",
   "Package loads rejected with 503 because Environment.assertCanAdmitNewPackage() observed memory back-pressure",
);

/**
 * Visible for tests; production code never calls this. Resets the
 * lazy caches so a fresh MeterProvider can capture future writes.
 */
export function resetAdmissionTelemetryForTesting(): void {
   assertTestSeam("resetAdmissionTelemetryForTesting");
   resetInstrumentsForTesting();
}

/** What {@link Environment.refuseUpdate} leaves for the update to build from. */
interface CheckedUpdate {
   /** The destinations the update leaves; absent when the body carried none. */
   storageDestinations?: ApiConnection[];
   /** The body's connections, merged over the stored ones; absent when it carried none. */
   connections?: ApiConnection[];
   /** The connections to build, assembled over the destinations the update leaves: `connections`, or the stored ones when only the destinations changed their extract schemas. */
   assembled?: ReturnType<typeof assembleOverDestinations>;
}

/** The environment folder's README, or "" when it has none that reads. */
async function readReadme(environmentPath: string): Promise<string> {
   try {
      return (
         await fs.promises.readFile(
            safeJoinUnderRoot(environmentPath, README_NAME),
         )
      ).toString();
   } catch {
      return "";
   }
}

/** Refuse a readme that is not text, which the file write would fail on as a 500. */
export function refuseReadme(readme: unknown): void {
   if (readme !== undefined && typeof readme !== "string") {
      throw new BadRequestError("An environment's `readme` must be a string");
   }
}

/**
 * An environment in its public view: the one shape a read and a dry run
 * answer. Credentials stay server-side, and a destination shows its name
 * and type only, so an orchestrator can see which a worker holds.
 */
function environmentView(
   metadata: ApiEnvironment,
   connections: ApiConnection[],
   destinations: ApiConnection[],
   packages: ApiEnvironment["packages"],
): ApiEnvironment {
   return {
      ...metadata,
      connections: toPublicConnections(connections),
      storageDestinations: destinations.map(({ name, type }) => ({
         name,
         type,
      })),
      packages,
   };
}

/**
 * Judges a metadata PATCH under the package lock: `body` against `target`,
 * the metadata of the package it is applied to. Returns the body to apply, or
 * throws to refuse it.
 */
export type AdmitUpdate = (body: ApiPackage, target: ApiPackage) => ApiPackage;

/** A fetched manifest's extract entries. */
function extractEntriesOf(
   entries: Record<string, ManifestEntry>,
): ManifestEntry[] {
   return Object.values(entries).filter((e) => e.extract !== undefined);
}

/** The publisher.json fields a metadata write may set. */
type PackageManifestUpdate = {
   name: string;
   description?: string;
   location?: string;
   explores?: string[];
   queryableSources?: "declared" | "all";
   manifestLocation?: string | null;
   scope?: ApiPackage["scope"];
   queryMetadata?: ApiPackage["queryMetadata"];
   materialization?: ApiPackage["materialization"];
};

/**
 * The publisher.json to write: the manifest on disk with `metadata` applied,
 * preserving what the caller did not send.
 */
function mergePackageManifest(
   existingManifest: Record<string, unknown>,
   metadata: PackageManifestUpdate,
): Record<string, unknown> {
   const onDiskMaterialization =
      existingManifest.materialization !== null &&
      typeof existingManifest.materialization === "object" &&
      !Array.isArray(existingManifest.materialization)
         ? (existingManifest.materialization as Record<string, unknown>)
         : undefined;

   // Scope has two homes, `materialization.scope` (canonical) and the root
   // (deprecated), and both are written in sync: root-only would conflict
   // with an existing envelope (see resolvePackageScope), and envelope-only
   // would make an older publisher default a `version` package to `package`.
   // The wire materialization block has no `scope`, so an on-disk envelope
   // value survives a materialization PATCH.
   const resolvedScope =
      metadata.scope ??
      (onDiskMaterialization?.scope as ApiPackage["scope"] | undefined) ??
      (existingManifest.scope as ApiPackage["scope"] | undefined);

   // A materialization PATCH replaces the block wholesale (schedule and
   // freshness are the policy being set), but `queryMetadata` is orthogonal:
   // dropping it on omission would silently untag every build statement.
   // Null preserves too, at both wire homes, since some clients serialize
   // unset fields as null; the clear is an empty bag.
   const preservedQueryMetadata =
      metadata.materialization !== undefined &&
      metadata.materialization?.queryMetadata == null &&
      onDiskMaterialization?.queryMetadata !== undefined
         ? { queryMetadata: onDiskMaterialization.queryMetadata }
         : {};

   const materializationBase: Record<string, unknown> | undefined =
      metadata.materialization !== undefined
         ? { ...metadata.materialization, ...preservedQueryMetadata }
         : onDiskMaterialization !== undefined
           ? { ...onDiskMaterialization }
           : undefined;
   const materializationBlock =
      resolvedScope !== undefined
         ? { ...(materializationBase ?? {}), scope: resolvedScope }
         : materializationBase;

   // `queryMetadata` also has two homes, the other way round: the root is
   // canonical, the envelope deprecated, and both are written so an older
   // publisher reading only the envelope still tags. Precedence matches the
   // manifest resolver: top-level field, then the block, then disk. Null
   // means "not provided" throughout; the clear is an empty bag.
   const resolvedQueryMetadata =
      metadata.queryMetadata ??
      (materializationBlock as { queryMetadata?: unknown } | undefined)
         ?.queryMetadata ??
      (existingManifest as { queryMetadata?: unknown }).queryMetadata;

   // Fields are overwritten only when provided. A convention-derived surface
   // is never written: a read-modify-write PATCH echoes the `index.malloy`
   // surface a GET derived, and freezing it into `explores` would leave the
   // package serving nothing once that file is renamed. Recognized as the
   // exact derived value in a manifest that declares no `explores`.
   const echoesDerivedSurface =
      existingManifest.explores === undefined &&
      Array.isArray(metadata.explores) &&
      metadata.explores.length === 1 &&
      metadata.explores[0] === INDEX_MODEL_NAME;

   return {
      ...existingManifest,
      name: metadata.name,
      // An undefined would be dropped by JSON.stringify, erasing it on disk.
      ...(metadata.description !== undefined
         ? { description: metadata.description }
         : {}),
      ...(metadata.explores !== undefined && !echoesDerivedSurface
         ? { explores: metadata.explores }
         : {}),
      ...(metadata.queryableSources !== undefined
         ? { queryableSources: metadata.queryableSources }
         : {}),
      ...(metadata.manifestLocation !== undefined
         ? { manifestLocation: metadata.manifestLocation }
         : {}),
      ...(resolvedScope !== undefined ? { scope: resolvedScope } : {}),
      ...(resolvedQueryMetadata !== undefined
         ? { queryMetadata: resolvedQueryMetadata }
         : {}),
      // Mirrored into the deprecated home only when it already exists or the
      // caller wrote to it, so a manifest never gains the block being
      // migrated away from.
      ...(materializationBlock !== undefined
         ? {
              materialization: {
                 ...materializationBlock,
                 ...(resolvedQueryMetadata !== undefined
                    ? { queryMetadata: resolvedQueryMetadata }
                    : {}),
              },
           }
         : {}),
   };
}

/**
 * How a package listing is built. `includeLoading` lists a first-time load as
 * a bare entry; `operational` builds the `/status` entries: what a reconcile
 * reads (`PackageStatusEntry`).
 */
/**
 * Background re-reads of version rows a failed read left out of `/status`:
 * the first delay, the cap it doubles up to, and the attempt after which a
 * read still failing is logged as an error. It is retried at the cap until
 * one lands, never given up on.
 */
const STATUS_VERSIONS_RETRY_FIRST_MS = 250;
const STATUS_VERSIONS_RETRY_CAP_MS = 30_000;
const STATUS_VERSIONS_RETRIES_BEFORE_ERROR = 8;

export type PackageListingOptions = {
   includeLoading?: boolean;
   operational?: boolean;
};

/**
 * What a version binds from a set of entries, in one form whoever bound it:
 * the database entries its models compile and bind over, and the `storage=`
 * entries as {@link splitManifestEntries} gives them, keys sorted at every
 * depth. A read of the store and a run's own load compare equal exactly when
 * they bind the same, whatever key order the store (a jsonb column, say)
 * gives back.
 */
function storeBindingSignature(
   database: FreshnessManifest,
   storage: Record<string, ManifestEntry>,
): string {
   return canonicalJson({ database, storage });
}

/**
 * At most this many build plans re-derive at once after a connection edit:
 * two, and never more than the load pool has workers, so with the default
 * single worker they run one at a time (each at background priority, behind
 * publishes and reloads; see LoadPackageJob.background).
 */
function planRefreshConcurrency(): number {
   return Math.max(1, Math.min(2, getPackageLoadWorkerCount()));
}

/**
 * The connection names an edit changed: added, removed, or with a different
 * digest-relevant configuration. A connection that carries a `fingerprint` is
 * digested by that fingerprint alone (applyConnectionFingerprint in
 * connection.ts), so when both sides carry one only the fingerprints are
 * compared: rotating a secret behind a stable fingerprint moves no address and
 * re-derives nothing. Without a fingerprint the stored config is compared
 * whole (secrets included), since a connector's own digest may read any of it.
 *
 * This assumes the host changes a connection's fingerprint whenever a setting
 * changes what its builds compile to (its project, database or default
 * schema, which decide how Malloy resolves a table name): such a change moves
 * the build SQL, and so the address, under a stable fingerprint, and a
 * fingerprint-only comparison would not re-derive it.
 */
export function changedConnectionNames(
   before: readonly ApiConnection[],
   after: readonly ApiConnection[],
): Set<string> {
   const digestInput = (c: ApiConnection): string =>
      c.fingerprint ? `fingerprint:${c.fingerprint}` : JSON.stringify(c);
   const byName = (list: readonly ApiConnection[]) =>
      new Map(list.map((c) => [c.name ?? "", c]));
   const previous = byName(before);
   const next = byName(after);
   const changed = new Set<string>();
   for (const [name, config] of next) {
      const prior = previous.get(name);
      if (!prior) {
         changed.add(name);
      } else if (prior.fingerprint && config.fingerprint) {
         if (prior.fingerprint !== config.fingerprint) changed.add(name);
      } else if (digestInput(prior) !== digestInput(config)) {
         changed.add(name);
      }
   }
   for (const name of previous.keys()) {
      if (!next.has(name)) changed.add(name);
   }
   changed.delete("");
   return changed;
}

/**
 * The connections an edit changed so that a stored table's address on them
 * moves: added, removed, or with another stored identity (its host, database,
 * project or an attached database's name, say). A rotated credential, a
 * changed user, timeout or `fingerprint`, and an edit to `setupSQL` alone
 * move nothing.
 */
export function movedConnectionNames(
   before: readonly ApiConnection[],
   after: readonly ApiConnection[],
): Set<string> {
   const identities = (list: readonly ApiConnection[]) =>
      new Map(list.map((c) => [c.name ?? "", comparedIdentity(c)]));
   const previous = identities(before);
   const next = identities(after);
   const moved = new Set<string>();
   for (const name of new Set([...previous.keys(), ...next.keys()])) {
      if (name && previous.get(name) !== next.get(name)) moved.add(name);
   }
   return moved;
}

/** Nothing to say here: the load logs a key it does not know. */
const quietUnknownKeys = new UnknownConnectionKeys(() => undefined);

/**
 * `config`'s stored identity (address/stored_identity.ts), to compare with
 * another's. One with none of its own is addressed by its driver's digest,
 * which only a constructed connection gives, so it is compared by what its
 * configuration says instead: its identity without `setupSQL`, else what the
 * API shows of it and the connection string no target could be read from.
 */
function comparedIdentity(config: ApiConnection): string {
   const { fingerprint: _f, ...shown } = toPublicConnection(config);
   const withoutSetup = {
      ...config,
      ...(config.duckdbConnection
         ? {
              duckdbConnection: {
                 ...config.duckdbConnection,
                 setupSQL: undefined,
              },
           }
         : {}),
      ...(config.databricksConnection
         ? {
              databricksConnection: {
                 ...config.databricksConnection,
                 setupSQL: undefined,
              },
           }
         : {}),
   };
   const located = storedIdentity(config, {
      unknownKeys: quietUnknownKeys,
      driverDigest: () =>
         storedIdentity(withoutSetup, {
            unknownKeys: quietUnknownKeys,
            driverDigest: () =>
               canonicalJson([
                  { ...shown, withheldFields: undefined },
                  config.postgresConnection?.connectionString ?? null,
               ]),
         }),
   });
   return canonicalJson([config.type ?? null, located]);
}

/**
 * What makes two manifest binds the same bind: the manifest's location, the
 * version it binds, and a SHA-256 of every entry it holds as fetched, both
 * tiers, by source entity id (each entry whole: its table, destination,
 * `dataAsOf`, contract, digests and build fields), and of the configuration
 * of each storage destination those entries name, as the environment holds
 * it now. Any difference in any of them binds in full
 * ({@link Environment.bindManifest}).
 */
export function manifestBindKey(
   manifestLocation: string,
   versionId: string | undefined,
   tableNameManifest: Readonly<Record<string, unknown>>,
   extractEntries: Readonly<Record<string, unknown>>,
   destinations: Readonly<Record<string, unknown>> = {},
): string {
   // The hashed keys keep their spelling, so a bind key is stable.
   const entries = sha256Hex(
      canonicalJson({
         tableNameManifest,
         storageEntries: extractEntries,
         destinations,
      }),
   );
   return canonicalJson({
      manifestLocation,
      versionId: versionId ?? null,
      entries,
   });
}

/** A load failure's `#(extract)` declaration findings, as its record carries them. */
export function extractFindingsOf(error: unknown): {
   extractFindings?: readonly ExtractDeclarationFinding[];
} {
   return error instanceof ExtractDeclarationsRefusedError
      ? { extractFindings: error.findings }
      : {};
}

/**
 * Whether `pkg` serves stored tables a build wrote into its own in-memory
 * sandbox: closing that sandbox loses them until the next build, so memory
 * pressure never unloads such a copy.
 */
function servesTablesFromItsSandbox(pkg: Package): boolean {
   const mz = pkg.materialization();
   if (!mz.binding.hasBoundTableNameManifest()) return false;
   // Unknown connections are taken to include the sandbox.
   const connections = mz.plan.connectionNames();
   return connections === null || connections.has(PACKAGE_SANDBOX_CONNECTION);
}

/**
 * A version's key in this environment's per-version maps: the build
 * registry (registerVersionBuild) and the last-bound manifests.
 */
function versionKey(packageName: string, versionId: string): string {
   return `${packageName}@${versionId}`;
}

/** What {@link Environment.deletePackage} is told about the package it deletes. */
export interface DeletePackageOptions {
   /**
    * The package had published versions, and the caller has already
    * removed their rows.
    */
   versioned?: boolean;
   /**
    * Remove the package's rows, holding the package's lock, so a first
    * versioned publish cannot commit between the delete's decision and
    * the rows going. For a package with versions, before anything else
    * goes: once the rows are gone no request can resolve a version, so
    * none can fetch a version's files again while they are removed. For
    * one without, after it is unloaded, as before. Returns the ids of
    * the versions it removed, whose reclaim then runs; without them,
    * the versions read before it are reclaimed.
    */
   removeRecords?: () => Promise<string[] | void>;
}

/** What an environment request changed: an absent field was not carried. */
export interface EnvironmentUpdate {
   readme?: string;
   /** The connection list's new state, credentials merged in. */
   connections?: ApiConnection[];
   /** The storage destination list's new state. */
   storageDestinations?: ApiConnection[];
}

/** What the package lists read and each compile's result writes. */
type PackageListStore = Pick<
   ResourceRepository,
   "listPackageEntries" | "recordPackageCompile" | "recordVersionCompile"
>;

/** What only the store knows about an environment's row: {@link Environment.bindVersions}. */
export interface VersionRowHooks {
   downloaderFor(
      packageName: string,
      location: string,
   ): (stagingPath: string) => Promise<PackageFetched | void>;
   /** A package went with its last version: drop what is kept on it. */
   packageRemoved?(packageName: string, purgeAttempted?: boolean): void;
   /** Delete what is derived from the package on the transaction that deletes its row. */
   purgeWithPackageRow?(
      packageName: string,
      tx: TransactionQueries,
   ): Promise<void>;
   /** Where a standalone server keeps its versions' input contracts. */
   contracts?: VersionContractStore;
}

export class Environment {
   /** Each package's unversioned copy, while one is loaded. */
   private packages: Map<PackageKey, Package> = new Map();
   /** The package registry (§1.1): one node per registered package. */
   private readonly packageNodes = new PackageRegistry<Package>();
   /**
    * Packages whose unversioned files a first versioned publish has moved
    * aside while it compiles the version (see holdingUnversionedReads):
    * getPackage's lock-free fast path does not serve them until it settles.
    */
   private unversionedReadsHeld = new Set<string>();
   /** See {@link setConfiguredPublishRetry}. */
   private readonly configuredPublishRetries = new Map<
      string,
      ConfiguredPublishRetry
   >();
   /** A retry in flight, per package, shared by the callers waiting on it. */
   private readonly configuredPublishRetriesRunning = new Map<
      string,
      Promise<void>
   >();
   /**
    * First loads, version rebinds and manifest binds a transient database
    * error stopped, each retried in the background up to a cap.
    */
   private readonly transientRetries = new TransientRetries(
      (s) => redactSecrets(s),
      {
         // Each record lives on its work's slot (§1.5): the version's, or
         // the package's unversioned slot.
         get: (key) => this.retrySlot(key)?.retries.get(key),
         set: (key, entry) => {
            const { packageName, versionId } = parseTransientKey(key);
            this.stateSlot(packageName, versionId).retries.set(key, entry);
         },
         delete: (key) => {
            this.retrySlot(key)?.retries.delete(key);
         },
         entries: () => this.everySlot().flatMap((slot) => [...slot.retries]),
      },
   );
   /**
    * Copies whose load stored the contract it captured
    * (keepVersionContract): a write a load the deadline then refuses does
    * not undo, which its timeout names (retainedOnRefusal).
    */
   private readonly storedCaptures = new WeakSet<Package>();
   /**
    * Changes to a manifest bind's retry record that an unversioned copy not
    * serving yet made (a reload's replacement, whose bind runs before it is
    * accepted), applied once it is accepted ({@link commitLoadedPackage}).
    */
   private readonly deferredBindRecords = new WeakMap<
      Package,
      (() => void)[]
   >();
   /**
    * The manifest each version last bound on this worker, as fetched, by
    * `package@version`. A load of a host-owned version binds it when the fetch
    * of that same location fails (a reload, a load after an eviction or a
    * memory unload), rather than serving live (fetchVersionManifest). One read
    * with a credential (a signed link, `credentialed`) is never read again:
    * every rebind binds it, since the stored location has lost the credential
    * (credentialedOrFetched). Kept past the copy (that is its point: a load
    * after an eviction or a memory unload), dropped when the version is
    * archived or deleted or its manifest cleared, and the least recently bound
    * dropped past {@link MAX_LAST_BOUND_MANIFESTS} or {@link MAX_KEPT_MANIFEST_BYTES}.
    * In memory: a restart starts with none, and a credentialed manifest is
    * bound again with a fresh link.
    */
   private readonly lastBoundManifests = new Map<
      string,
      { uri: string; manifest: FetchedManifest }
   >();
   /**
    * The manifests {@link fetchVersionManifest} handed a load in place of a
    * fetch that failed, with that failure: what tells a bind it is binding
    * the last-bound fallback.
    */
   private readonly lastBoundFallbacks = new WeakMap<
      FetchedManifest,
      unknown
   >();
   /** The failures of a read made with a credential (fetchManifestOnce): the location holds none, so nothing retries them by reading it. */
   private readonly credentialedReadFailures = new WeakSet<object>();
   /**
    * The copies serving a last-bound fallback. Never reported to a host's
    * bind or placement as bound to their location (boundManifestOf), so one
    * naming that location fetches and binds it for real; and the real fetch
    * is retried in the background until it binds.
    */
   private readonly boundFromLastBound = new WeakSet<Package>();
   /**
    * The version rules for this environment's packages, bound by the
    * EnvironmentStore once the environment has a registry row. Versioned
    * packages never enter `packages`: their loaded versions live in this
    * service's cache, keyed by (package, version).
    */
   private versionService: VersionService<Package> | null = null;
   /**
    * The one writer of what a loaded copy serves: every bind site's guards
    * are its row of BIND_POLICY, and both tiers are applied through it.
    */
   private readonly bindingCoordinator = new BindingCoordinator<Package>({
      ownerExcludesRunStore: (pkg) =>
         !ownerPolicy(this.copyOwner(pkg)).bindingSources.has("run_store"),
      replan: (pkg) => this.replanIfContainersAppeared(pkg, { bind: true }),
      // A load records its own copy's compile, once it serves.
      recompiled: async (pkg) => {
         if (pkg.getVersionId() !== undefined || !this.isLoadedCopy(pkg)) {
            return;
         }
         await this.recordPackageCompile(
            pkg.getPackageName(),
            pkg.getLastCompile(),
            pkg,
         );
      },
      simulationActive,
      logError: (message, fields) => logger.error(message, fields),
      strictSourceKinds: externalEnv("NODE_ENV") === "test",
   });
   // Lock order, outermost first (docs/design/server-domain.md §2.1,
   // SD-Q14): the store's environment registry and the environment's node,
   // this environment's connectionMutex, its package registry, a package
   // node's lock, then its version slots' locks (in version order when
   // several are held), then the package's placement lock (`packagePlacement`,
   // rank 47), under which only the store's connection is taken. Never take
   // one while holding a later one (AB/BA deadlock); the test-only held set
   // (service/locks) fails a spec that does. A connection edit takes no
   // package lock: the plan refreshes it starts (connectionsChanged) run from
   // a fresh context, holding nothing, and take a package's lock only to
   // install a plan. An environment PATCH is the one path that holds the
   // connection lock and then a package's.
   /**
    * Each package's phase and the problems it carries (load and mount
    * failures, staleness), changed only through {@link transition}.
    */
   private readonly lifecycle: PackageLifecycle;
   /**
    * Loads, reinstalls and recompiles in flight: what `Package.status.loading`
    * reports, and what {@link awaitPackageLoads} waits on. Independent of the
    * lifecycle phase, because a reload runs while the previous copy serves.
    */
   private readonly loadsInFlight = new PackageLoadTracker();
   /** What `GET /status` answers from; see {@link describeForStatus}. */
   private readonly statusSnapshot: StatusSnapshot;
   /** Bumped by every connection edit that can move content addresses. */
   private connectionGeneration = 0;
   /**
    * The connections each recent edit changed, by the generation it made
    * (see {@link connectionsChangedSince}); the newest
    * CONNECTION_CHANGES_KEPT only.
    */
   private connectionChanges: {
      generation: number;
      names: string[];
      /** Those whose stored tables' addresses it moved. */
      moved: string[];
   }[] = [];
   /**
    * The generation of each configured connection's last move, its creation
    * included, by name; none for one never moved since the start. A deleted
    * connection's goes with it.
    */
   private readonly lastMoves = new Map<string, number>();
   /** The names of the environment's syncs as the store last read them: none before it has. */
   private syncNames: readonly string[] = [];
   /** The schemas landed in each storage destination, under the destination's configuration at the time: a changed destination may be another catalog, so its schemas are landed again. */
   private landedSchemas = new Map<
      string,
      { destination: string; schemas: Set<string> }
   >();
   /** Admin schema drops this replica has finished: a landing that began before one keeps no receipt, since its create may have found the schema the drop was removing. */
   private dropsForgotten = 0;
   /** A schema may exist that a connection attached before it cannot read: set when a landing may have made one, cleared by the reopen that follows. */
   private reopenPending = false;
   /**
    * The copies waiting to re-derive their build plan after a connection
    * edit, and the retry of one the load pool failed (see
    * {@link connectionsChanged}). Closed with the environment: no
    * re-derivation is queued or retried after it, so a timer cannot fire
    * against a package whose files are gone.
    */
   private readonly planRefreshes = new PlanRefreshQueue<Package>({
      refresh: (pkg, retryFailed, derived) =>
         this.refreshPlanOf(pkg, retryFailed, derived),
      isDead: (pkg) => !this.isLoadedCopy(pkg),
      isUnavailable: (pkg) => pkg.isBuildPlanUnavailable(),
      concurrency: planRefreshConcurrency,
      // A plan derived while the session broker turned an upstream read
      // away left a source out as incomplete: its timed re-check (a
      // version) or re-derivation reads it.
      onDerived: (pkg) => this.reconcileIncompleteUpstream(pkg),
      describe: (pkg) => ({
         environmentName: this.environmentName,
         packageName: pkg.getPackageName(),
         versionId: pkg.getVersionId(),
      }),
   });
   /**
    * Every environment not yet closed, for {@link cancelAllPlanRefreshes}.
    * Weak, so an environment nobody closes (a test's) can still be collected.
    */
   private static readonly openEnvironments = new Set<WeakRef<Environment>>();
   private readonly openEnvironmentRef = new WeakRef<Environment>(this);
   private malloyConfig: EnvironmentMalloyConfig;
   private readonly connectionMutex: Lock;
   private retiredConnectionGenerations =
      new Set<RetiredConnectionGeneration>();
   private apiConnections: ApiConnection[];
   /**
    * Warehouses materialization builds write to and serve from. A separate
    * list, not a flag on {@link apiConnections}, so every connection consumer
    * excludes destinations structurally: they are unresolvable from a model
    * and may share a name with a connection.
    */
   private destinations: ApiConnection[];
   /**
    * Live Malloy connections for {@link destinations}, outside the namespace
    * packages compile against. Rebuilt (retiring old handles) whenever the
    * list is replaced. Always assigned: the constructor calls
    * `setStorageDestinations`, which builds an unbuilt config even for an
    * unchanged empty list.
    */
   private destinationMalloyConfig!: EnvironmentMalloyConfig;
   /**
    * False when a load could not read the stored destinations: the list is
    * then unknown, not empty, and the database sync must not prune rows
    * against it. An explicit set makes it authoritative again.
    */
   private destinationsAuthoritative = true;
   /**
    * The connection counterpart of {@link destinationsAuthoritative}: false
    * when the list is a fallback (the config standing in for a missing
    * directory, or a reload from config) or torn down, so the database sync
    * must not prune stored connections against it. Only a wholesale
    * replacement of the list (an environment create or PATCH carrying
    * `connections`, or a restore from the stored rows) makes it authoritative
    * again. Adding, updating or deleting one connection edits one entry of
    * whatever list is in memory, so it leaves the flag as it was: a fallback
    * list with one connection added is still a fallback.
    */
   private connectionsAuthoritative = true;
   private environmentPath: string;
   private environmentName: string;
   // Resolves a package's latest persisted manifest entries (both tiers), so
   // serve routing is re-established whenever a package (re)loads, not only
   // after a build. Undefined ⇒ no re-bind on load. See
   // {@link rebindServeBindingsFromLocalStore}.
   //
   // `reader` says who reads the runs: a published version (only its own runs
   // under `scope: version`) or the unversioned slot (see ServingReader).
   private runStoreBindingResolver?: (
      packageName: string,
      reader: ServingReader,
   ) => Promise<Record<string, ManifestEntry>>;
   // The tables a package's newest auto-run lists as kept after a rename
   // (Reclaimer.reclaimRenamedTables), which its warnings name, read again
   // whenever the package (re)loads. Undefined ⇒ none.
   private keptTablesResolver?: (
      packageName: string,
      reader: ServingReader,
   ) => Promise<readonly KeptTable[]>;
   // Whether a package holds run state a delete of it removes: a run record
   // (ResourceRepository.hasPackageRunState).
   // Read only under simulated materialization, which refuses such a delete.
   // Undefined ⇒ none.
   private runStateResolver?: (packageName: string) => Promise<boolean>;
   // Whether an UNVERSIONED package restores its serve bindings from the local
   // store when it loads. Only an environment reloaded from the database at
   // startup does, exactly as before versions existed; one created at runtime
   // (over the API, or from config on its first boot) serves an unversioned
   // package live until a build binds it. A published version always restores
   // its own: the resolver is installed for every environment for them.
   private restoreUnversionedFromLocalStore = false;
   /**
    * What simulated materialization read of each package's tables (column
    * metadata, collations, key counts), by package name: a save reads only
    * its new tables, and an explicit reload clears the package's.
    */
   private readonly simulationCaches = new Map<string, SimulationCache>();
   // Called when a version is archived, to reclaim the tables it alone owns.
   // Set by EnvironmentStore (see setVersionArchivedHook).
   private versionArchivedHook:
      | ((packageName: string, versionId: string) => void)
      | null = null;
   // Called once a version's row is deleted, to stop its builds and reclaim
   // the tables it alone owns. Set by EnvironmentStore (see
   // setVersionDeletedHook).
   private versionDeletedHook:
      | ((packageName: string, versionId: string) => void)
      | null = null;
   // Called before a package is deleted or unloaded, to abort its running
   // builds. It aborts them before it returns and resolves once they settle.
   // Set by EnvironmentStore (see setPackageRetiringHook).
   private packageRetiringHook:
      | ((packageName: string) => Promise<void>)
      | null = null;
   // Called once `latest` moved, holding the move's lock: stops the
   // package's shared-table builds of every other version (SD-F9(ii)) and
   // re-arms the scheduler (SD-E6), each a listener of the store's. Set by
   // EnvironmentStore (see setLatestMovedHook).
   private latestMovedHook:
      | ((packageName: string, versionId: string) => Promise<void>)
      | null = null;
   // Called by a package delete, holding the package's lock and every
   // version's, before anything of the package is removed: drops the
   // warehouse tables its auto-runs built, and throws when any is left, so
   // the delete fails closed. Set by EnvironmentStore (see
   // setPackageReclaimHook).
   private packageReclaimHook: ((packageName: string) => Promise<void>) | null =
      null;
   // Called before an unarchive puts a version back in service, to re-check
   // the destination tables its kept runs name. Set by EnvironmentStore (see
   // setVersionUnarchivedHook).
   private versionUnarchivedHook:
      | ((packageName: string, versionId: string) => Promise<void>)
      | null = null;
   // Called before a publish creates a version's row, to reclaim what a
   // deleted version of that id still owes. Set by EnvironmentStore (see
   // setOwedReclaimHook).
   private owedReclaimHook:
      | ((packageName: string, versionId: string) => Promise<void>)
      | null = null;
   public metadata: ApiEnvironment;
   /**
    * The constructor's read of README.md into `metadata.readme`. `create`
    * waits on it, so the store never records a description it has not read.
    * It never rejects: a missing or unreadable README reads as "".
    */
   private readonly metadataLoaded: Promise<ApiEnvironment>;
   // Owner of the RSS back-pressure flag; null makes the admission gates no-ops.
   private memoryGovernor: PackageMemoryGovernor | null = null;
   // Called with each package the moment it enters `this.packages`. Set by
   // EnvironmentStore (see setPackageLoadedHook); null means nobody listens.
   private packageLoadedHook: ((pkg: Package) => void) | null = null;
   /** Writes a package's row after a request added or changed it (EnvironmentStore). */
   private packageRowHook: ((packageName: string) => Promise<void>) | null =
      null;

   /** Absolute path on disk where this environment's package files live. */
   public getEnvironmentPath(): string {
      return this.environmentPath;
   }

   /** This environment's name (the canonical key used by the API/service). */
   public getEnvironmentName(): string {
      return this.environmentName;
   }

   /**
    * The root of each watched package (watch mode): its source directory,
    * served where it is, by name. Realpath'd when set, so every reader sees
    * one spelling. Every other package's root is `<environmentPath>/<name>`.
    */
   private readonly liveRoots = new Map<string, string>();

   /**
    * Serve `packageName` from `sourceDirectory`, where it is, as watch mode
    * does: nothing is written under the environment's folder. Set before
    * the package first loads. A directory that cannot be read is still the
    * package's root, as given, so a version an earlier boot published is not
    * served in its place; the caller records why it does not load
    * (setPackageMountError).
    */
   public async setLiveRoot(
      packageName: string,
      sourceDirectory: string,
   ): Promise<void> {
      assertSafePackageName(packageName);
      try {
         this.liveRoots.set(
            packageName,
            await fs.promises.realpath(sourceDirectory),
         );
      } catch (error) {
         this.liveRoots.set(packageName, path.resolve(sourceDirectory));
         throw error;
      }
   }

   /** Whether `packageName` is served from its source directory (watch mode). */
   public isLive(packageName: string): boolean {
      return this.liveRoots.has(packageName);
   }

   /** Each watched package's source directory, by package name. */
   public getLiveRoots(): ReadonlyMap<string, string> {
      return this.liveRoots;
   }

   /**
    * Where the unversioned package `packageName` is read and written: its
    * source directory when it is watched, else `<environmentPath>/<name>`.
    * A delete, install or restore moves only the latter, never a source
    * directory.
    */
   public packageRoot(packageName: string): string {
      return (
         this.liveRoots.get(packageName) ??
         safeJoinUnderRoot(this.environmentPath, packageName)
      );
   }

   /**
    * A package folder an older release linked to its source for watch mode
    * (a symlink, or a junction on Windows) is still read: its target becomes
    * that package's live root. Nothing creates such a link any more. A link
    * whose target is gone is left alone, and its package fails to load as
    * before.
    */
   private async adoptLegacyWatchMounts(): Promise<void> {
      const entries = await fs.promises
         .readdir(this.environmentPath, { withFileTypes: true })
         .catch(() => [] as fs.Dirent[]);
      for (const entry of entries) {
         if (!entry.isSymbolicLink() || entry.name.startsWith(".")) continue;
         try {
            assertSafePackageName(entry.name);
         } catch {
            continue;
         }
         const link = safeJoinUnderRoot(this.environmentPath, entry.name);
         const target = await fs.promises.realpath(link).catch(() => undefined);
         if (target === undefined) continue;
         const isDirectory = await fs.promises
            .stat(target)
            .then((stat) => stat.isDirectory())
            .catch(() => false);
         if (!isDirectory) continue;
         this.liveRoots.set(entry.name, target);
         logger.info(
            `Package "${entry.name}" is an older release's watch-mode link; serving its source directory "${target}" where it is`,
            { environmentName: this.environmentName },
         );
      }
   }

   constructor(
      environmentName: string,
      environmentPath: string,
      malloyConfig: EnvironmentMalloyConfig,
      apiConnections: InternalConnection[],
      storageDestinations: ApiConnection[] = [],
   ) {
      // Sanitizer barrier for every downstream `path.join(this.environmentPath, …)`.
      assertSafeEnvironmentPath(environmentPath);
      this.environmentName = environmentName;
      this.environmentPath = environmentPath;
      this.connectionMutex = new Lock("connections", environmentName);
      this.lifecycle = new PackageLifecycle(environmentName);
      this.statusSnapshot = new StatusSnapshot(environmentName);
      Environment.openEnvironments.add(this.openEnvironmentRef);
      this.malloyConfig = malloyConfig;
      this.apiConnections = apiConnections;
      this.destinations = [];
      this.setStorageDestinations(storageDestinations);
      this.metadata = {
         resource: environmentResource(this.environmentName),
         name: this.environmentName,
         location: this.environmentPath,
      };
      this.metadataLoaded = this.reloadEnvironmentMetadata();
   }

   /**
    * Write README.md, then `persist` the request's change: a README that
    * cannot be written writes nothing to the store, and a store write that
    * fails puts the README back as it was (removed, if there was none), so a
    * failed request changes neither.
    */
   private async writeReadmeThenPersist(
      readme: string | undefined,
      persist: () => Promise<void>,
   ): Promise<void> {
      const readmePath = path.join(this.environmentPath, "README.md");
      const previous =
         readme === undefined
            ? undefined
            : await fs.promises.readFile(readmePath, "utf-8").catch(() => null);
      await this.writeEnvironmentReadme(readme);
      try {
         await persist();
      } catch (error) {
         if (readme !== undefined) {
            await (
               previous === null
                  ? fs.promises.rm(readmePath, { force: true })
                  : fs.promises.writeFile(readmePath, previous ?? "", "utf-8")
            ).catch((restoreError: unknown) =>
               logger.error(
                  "Could not put README.md back after the environment's change did not save",
                  {
                     environmentName: this.environmentName,
                     error: restoreError,
                  },
               ),
            );
         }
         throw error;
      }
   }

   private async writeEnvironmentReadme(readme?: string): Promise<void> {
      if (readme === undefined) return;

      const readmePath = path.join(this.environmentPath, "README.md");

      try {
         await fs.promises.writeFile(readmePath, readme, "utf-8");
         logger.info(
            `Updated README.md for environment ${this.environmentName}`,
         );
      } catch (err) {
         logger.error(`Failed to write README.md`, { error: err });
         throw new Error(`Failed to update environment README`, {
            cause: withFilesystemPath(err, readmePath),
         });
      }
   }

   /**
    * Apply a create-or-PATCH body. `persist`, when given, is called once and
    * writes what the body changed (the readme, and each list it carries as
    * the list's new state, with nothing at all for a body that carries
    * none), under the connection lock and after every check that can refuse. The README file is written first and put back if that write
    * fails; memory changes last, so a write that fails leaves the
    * environment as it was.
    */
   public async update(
      payload: ApiEnvironment,
      options: { persist?: (change: EnvironmentUpdate) => Promise<void> } = {},
   ) {
      refuseReadme(payload.readme);
      const payloadConnections = payload.connections;
      if (payloadConnections || payload.storageDestinations !== undefined) {
         await this.runConnectionUpdateExclusive(async () => {
            // Refused before anything changes, under the lock so a keep reference reads the previous update's result and a connection add cannot check against the pair this replaces.
            const checked = this.refuseUpdate(payload);
            const nextDestinations = checked.storageDestinations;
            let nextMalloyConfig:
               | ReturnType<typeof buildEnvironmentMalloyConfig>
               | undefined;
            let nextConnectionsOnly:
               | ReturnType<typeof buildEnvironmentMalloyConfig>
               | undefined;
            if (checked.connections) {
               logger.info(
                  `Updating ${checked.connections.length} connections for environment ${this.environmentName}`,
               );
               const isUpdateConnectionRequest = true;
               nextMalloyConfig = buildEnvironmentMalloyConfig(
                  checked.connections,
                  this.environmentPath,
                  isUpdateConnectionRequest,
                  {
                     destinations: nextDestinations ?? this.destinations,
                     environmentName: this.environmentName,
                     assembled: checked.assembled,
                  },
               );
            } else if (checked.assembled && nextDestinations) {
               // The extract schemas a managed connection reads follow the
               // destinations over its catalog: re-attached with the new ones.
               nextConnectionsOnly = this.reopenedConnections(
                  nextDestinations,
                  checked.assembled,
               );
            }

            // A candidate that is not adopted leaves the session broker with
            // its connections (registered at build).
            try {
               await this.writeReadmeThenPersist(payload.readme, () =>
                  options.persist
                     ? options.persist({
                          ...(payload.readme !== undefined
                             ? { readme: payload.readme }
                             : {}),
                          ...(nextMalloyConfig
                             ? { connections: nextMalloyConfig.apiConnections }
                             : {}),
                          ...(nextDestinations
                             ? { storageDestinations: nextDestinations }
                             : {}),
                       })
                     : Promise.resolve(),
               );
               if (payload.readme !== undefined) {
                  this.metadata.readme = payload.readme;
               }
            } catch (error) {
               await nextMalloyConfig
                  ?.releaseConnections()
                  .catch(() => undefined);
               await nextConnectionsOnly
                  ?.releaseConnections()
                  .catch(() => undefined);
               throw error;
            }
            if (nextDestinations) {
               this.applyStorageDestinations(nextDestinations);
            }
            if (nextConnectionsOnly) {
               this.updateConnections(nextConnectionsOnly);
            }
            if (nextMalloyConfig) {
               this.updateConnections(nextMalloyConfig);
               // A wholesale replacement: the list is now the desired state.
               this.connectionsAuthoritative = true;

               logger.info(
                  `Successfully updated connections for environment ${this.environmentName}`,
                  {
                     apiConnections: this.apiConnections.length,
                     internalConnections: this.apiConnections.length,
                  },
               );
            }
         });
      } else if (payload.readme !== undefined || options.persist) {
         const readme = payload.readme;
         // Under the same lock as a PATCH that carries lists, so two PATCHes
         // cannot leave the file, the store and memory with different readmes.
         // A body that carries neither still persists, since the store's
         // request may carry syncs.
         await this.runConnectionUpdateExclusive(async () => {
            await this.writeReadmeThenPersist(readme, async () => {
               await options.persist?.(readme === undefined ? {} : { readme });
            });
            if (readme !== undefined) this.metadata.readme = readme;
         });
      }

      return this;
   }

   /**
    * Everything {@link update} refuses over its connection and destination
    * lists, with nothing built or registered, and the lists it would leave:
    * the destinations resolved (a body's is refused, not trimmed), the
    * connections merged over the stored ones and assembled, and the pair
    * checked against each other. Runs under the connection lock.
    */
   private refuseUpdate(payload: ApiEnvironment): CheckedUpdate {
      const storageDestinations =
         payload.storageDestinations === undefined
            ? undefined
            : this.resolveStorageDestinations(
                 payload.storageDestinations,
                 true,
              );
      const destinations = storageDestinations ?? this.destinations;
      let connections: ApiConnection[] | undefined;
      let assembled: CheckedUpdate["assembled"];
      if (payload.connections) {
         // The list replaces the stored one wholesale, but reads carry no
         // credentials, so an echoed entry arrives without them. Merging
         // against the stored entry keeps one connection edit in the app
         // from stripping every other connection's credentials.
         connections = payload.connections.map((incoming) => {
            const stored = this.apiConnections.find(
               (existing) => existing.name === incoming.name,
            );
            return stored ? mergeConnectionUpdate(stored, incoming) : incoming;
         });
         assembled = assembleOverDestinations(
            connections,
            destinations,
            this.environmentPath,
         );
      } else if (
         storageDestinations &&
         !extractSchemasCurrent(this.apiConnections, storageDestinations)
      ) {
         assembled = assembleOverDestinations(
            this.apiConnections,
            storageDestinations,
            this.environmentPath,
         );
      }
      refuseListedDestinationSchema(
         connections && assembled
            ? assembled.apiConnections
            : this.apiConnections,
         destinations,
      );
      return { storageDestinations, connections, assembled };
   }

   /** What {@link update} would leave of this environment, in its public view, after every refusal it makes, `refuseChange` standing for the store's own. Changes and registers nothing. */
   public async previewUpdate(
      payload: ApiEnvironment,
      refuseChange: (change: EnvironmentUpdate) => Promise<void>,
   ): Promise<ApiEnvironment> {
      refuseReadme(payload.readme);
      const packages = await this.packageEntries();
      // Read under the lock that checked them, so the answer is one state.
      return this.runConnectionUpdateExclusive(async () => {
         const checked = this.refuseUpdate(payload);
         const connections = checked.connections
            ? checked.assembled?.apiConnections
            : undefined;
         await refuseChange({
            ...(connections ? { connections } : {}),
            ...(checked.storageDestinations
               ? { storageDestinations: checked.storageDestinations }
               : {}),
         });
         return environmentView(
            {
               ...this.metadata,
               ...(payload.readme !== undefined
                  ? { readme: payload.readme }
                  : {}),
            },
            connections ?? this.apiConnections,
            checked.storageDestinations ?? this.destinations,
            packages,
         );
      });
   }

   /** The connections as they stand, built again over `destinations`: each attaches afresh, so it sees the schemas its catalog holds now. */
   private reopenedConnections(
      destinations: ApiConnection[],
      assembled?: CheckedUpdate["assembled"],
   ) {
      return buildEnvironmentMalloyConfig(
         this.apiConnections,
         this.environmentPath,
         true,
         { destinations, environmentName: this.environmentName, assembled },
      );
   }

   /** The schemas of this environment's syncs that land in the catalog `lake` names (folded): what an admin write refuses, since a sync's builder owns them. */
   public syncSchemasIn(lake: ApiConnection): string[] {
      return landingSchemas(
         this.apiConnections,
         this.namedDestinations(),
         this.syncs(),
      )
         .filter(({ destination }) =>
            destinationOverlaps([lake], [destination]).some(
               (o) => o.sameCatalog,
            ),
         )
         .flatMap(({ schemas }) => schemas.map((s) => s.toLowerCase()));
   }

   /** Makes each sync's schema where its landing connection reads it, then re-opens the connections when one was made or `reopen` says a sync was added: one attached earlier scoped its storage secret without it. A pair already landed is not opened again, so a push that repeats one touches no catalog. */
   public async landSyncs(
      names: readonly string[],
      { reopen = false }: { reopen?: boolean } = {},
   ): Promise<void> {
      // Simulated materialization writes nothing to a lake.
      if (simulationActive()) return;
      const { landing, fresh } = await this.runConnectionUpdateExclusive(
         async () => {
            const landing = landingSchemas(
               this.apiConnections,
               this.namedDestinations(),
               names,
            );
            return { landing, fresh: this.notYetLanded(landing) };
         },
      );
      if (landing.length === 0) return;
      const dropsBefore = this.dropsForgotten;
      // Outside the lock: attaching a destination and running DDL is network I/O.
      const made =
         fresh.length > 0
            ? await createSyncSchemas(fresh, {
                 name: this.environmentName,
                 path: this.environmentPath,
              })
            : [];
      if (this.dropsForgotten === dropsBefore) this.recordLanded(made);
      // A pair whose create failed is left out of `made`, and is tried again by the next push.
      const incomplete = made.length < fresh.length;
      // A failed create may have made schemas before it failed, which the retry then finds present.
      if (
         reopen ||
         incomplete ||
         made.some(({ created }) => created.length > 0)
      ) {
         this.reopenPending = true;
      }
      // Every create failed.
      if (!this.reopenPending || (fresh.length > 0 && made.length === 0))
         return;
      await this.runConnectionUpdateExclusive(async () =>
         this.updateConnections(this.reopenedConnections(this.destinations)),
      );
      this.reopenPending = incomplete;
   }

   /** The schemas each destination holds for a sync as the configuration stands now. */
   private activeLanding(): Map<string, Set<string>> {
      return new Map(
         landingSchemas(
            this.apiConnections,
            this.namedDestinations(),
            this.syncNames,
         ).map(({ destination, schemas }) => [
            destination.name ?? "",
            new Set(schemas),
         ]),
      );
   }

   /** Remembers the schemas a landing made whole, but only those still landing here: a sync or connection edited while it ran may have left a schema an admin can drop. */
   private recordLanded(made: readonly LandedSchemas[]): void {
      const active = this.activeLanding();
      for (const entry of made) {
         const name = entry.destination.name ?? "";
         const schemas = entry.schemas.filter((s) => active.get(name)?.has(s));
         if (schemas.length === 0) continue;
         const signature = JSON.stringify(entry.destination);
         const landed = this.landedSchemas.get(name);
         if (landed?.destination !== signature) {
            this.landedSchemas.set(name, {
               destination: signature,
               schemas: new Set(schemas),
            });
         } else {
            for (const schema of schemas) landed.schemas.add(schema);
         }
      }
   }

   /** Forgets each landed schema whose pair has gone: nothing protected it meanwhile, so an admin may have dropped it, and the pair returning must create it again. */
   private forgetUnlandedPairs(): void {
      const active = this.activeLanding();
      for (const [name, landed] of this.landedSchemas) {
         for (const schema of landed.schemas) {
            if (!active.get(name)?.has(schema)) landed.schemas.delete(schema);
         }
      }
   }

   /** Forgets a landed schema of the catalog `lake` names: an admin drop finished, so one that was landed while it ran may now be gone, and the next landing must create it. */
   public forgetLanded(lake: ApiConnection, schema: string): void {
      this.dropsForgotten++;
      const dropped = schema.toLowerCase();
      for (const { destination, schemas } of landingSchemas(
         this.apiConnections,
         this.namedDestinations(),
         this.syncNames,
      )) {
         if (
            !destinationOverlaps([lake], [destination]).some(
               (o) => o.sameCatalog,
            )
         ) {
            continue;
         }
         const landed = this.landedSchemas.get(destination.name ?? "");
         for (const s of schemas) {
            if (s.toLowerCase() === dropped) landed?.schemas.delete(s);
         }
      }
   }

   /** The pairs of `landing` that this environment has not landed under its destinations as they stand. */
   private notYetLanded(landing: readonly LandingSchemas[]): LandingSchemas[] {
      return landing
         .map((entry) => {
            const landed = this.landedSchemas.get(entry.destination.name ?? "");
            const same =
               landed?.destination === JSON.stringify(entry.destination);
            return {
               ...entry,
               schemas: entry.schemas.filter(
                  (schema) => !(same && landed.schemas.has(schema)),
               ),
            };
         })
         .filter((entry) => entry.schemas.length > 0);
   }

   /**
    * Everything {@link create} refuses over its lists, with nothing built or
    * registered, and what it builds from: the connections assembled over the
    * destinations as given, and checked against those that are valid (a boot
    * drops an invalid one with a warning).
    */
   private static refuseCreate(
      connections: ApiConnection[],
      storageDestinations: ApiConnection[],
      environmentPath: string,
   ): {
      destinations: ApiConnection[];
      assembled: ReturnType<typeof assembleOverDestinations>;
   } {
      const assembled = assembleOverDestinations(
         connections,
         storageDestinations,
         environmentPath,
      );
      const destinations = processStorageDestinations(storageDestinations);
      refuseListedDestinationSchema(assembled.apiConnections, destinations);
      return { destinations, assembled };
   }

   /** What {@link create} would leave, in its public view, after every refusal it makes, `refuseChange` standing for the store's own: `packages` are those already stored, since a create installs its own apart, and without a `readme` to write the folder keeps the one it has. Builds and registers nothing. */
   static async previewCreate(
      environmentName: string,
      environmentPath: string,
      connections: ApiConnection[],
      storageDestinations: ApiConnection[],
      refuseChange: (change: EnvironmentUpdate) => Promise<void>,
      packages: PackageListRecord[],
      readme?: string,
   ): Promise<ApiEnvironment> {
      const checked = Environment.refuseCreate(
         connections,
         storageDestinations,
         environmentPath,
      );
      await refuseChange({
         connections: checked.assembled.apiConnections,
         storageDestinations: checked.destinations,
      });
      return environmentView(
         {
            resource: environmentResource(environmentName),
            name: environmentName,
            location: environmentPath,
            readme: readme || (await readReadme(environmentPath)),
         },
         checked.assembled.apiConnections,
         checked.destinations,
         packages.map((record) =>
            packageListEntryOf(environmentName, record, false),
         ),
      );
   }

   static async create(
      environmentName: string,
      environmentPath: string,
      connections: ApiConnection[],
      storageDestinations: ApiConnection[] = [],
   ): Promise<Environment> {
      assertSafeEnvironmentPath(environmentPath);
      if (!(await fs.promises.stat(environmentPath))?.isDirectory()) {
         throw new EnvironmentNotFoundError(
            `Environment path ${environmentPath} not found`,
         );
      }

      const { assembled, destinations } = Environment.refuseCreate(
         connections,
         storageDestinations,
         environmentPath,
      );

      // Before any connection is built: a deleted connection's database a
      // previous run could not move aside must not be opened by one
      // recreated under its name.
      await Environment.resumePendingDuckDBMoves(environmentPath);
      logger.info(`Creating environment with connection configuration`);
      const malloyConfig = buildEnvironmentMalloyConfig(
         connections,
         environmentPath,
         false,
         {
            destinations: storageDestinations,
            environmentName,
            assembled,
         },
      );

      logger.info(
         `Loaded ${malloyConfig.apiConnections.length} connections for environment ${environmentName}`,
         {
            connections: malloyConfig.apiConnections.map((c) => ({
               name: c.name,
               type: c.type,
            })),
         },
      );

      let environment: Environment;
      try {
         environment = new Environment(
            environmentName,
            environmentPath,
            malloyConfig,
            malloyConfig.apiConnections,
            destinations,
         );
      } catch (error) {
         // Nobody else holds the config: its connections' broker members
         // would otherwise keep their databases' caps lowered.
         await malloyConfig.releaseConnections().catch((releaseError) => {
            logger.warn("Releasing a failed environment's connections failed", {
               environmentName,
               errorCode: errorCodeOf(releaseError),
            });
         });
         throw error;
      }

      // Best-effort cleanup of orphans from a crashed install or delete. Takes
      // the validated argument, not `this`, which CodeQL treats as tainted.
      await Environment.sweepStaleInstallDirs(environmentPath);
      await environment.adoptLegacyWatchMounts();
      // Before a caller writes the environment's row: a readme read that lands
      // after it stores no description, and the next reload writes one and
      // moves the row's revision.
      await environment.metadataLoaded;

      return environment;
   }

   public async reloadEnvironmentMetadata(): Promise<ApiEnvironment> {
      const readme = await readReadme(this.environmentPath);
      this.metadata = {
         ...this.metadata,
         resource: environmentResource(this.environmentName),
         name: this.environmentName,
         readme,
      };
      return this.metadata;
   }

   public async compileSource(
      packageName: string,
      modelName: string,
      source: string | undefined,
      includeSql: boolean = false,
      givens?: Record<string, GivenValue>,
      scope: CompileScope = "append",
      versionId: VersionRef = VersionRef.LATEST,
      overlay?: readonly OverlayFile[],
   ): Promise<CompileSourceResult> {
      // A name in another case than the package's own is not found (SD-A6),
      // as in getPackage: its folder would load as a second copy.
      await this.assertPackageSpelling(packageName);
      return compileSource(
         {
            environmentName: this.environmentName,
            packageRoot: (name) => this.packageRoot(name),
            withPackageLock: (name, fn) => this.withPackageLock(name, fn),
            loadPackageLocked: (name) => this._loadOrGetPackageLocked(name),
            // An unversioned package compiles in its single slot; one with
            // published versions in the version the request names (`latest`
            // when none), resolved through the registry.
            versionedPackage: async (name, version, underLock) => {
               if (!this.versionService) return undefined;
               // See getPackage: a refused configured package is published
               // again before it compiles, outside the lock its first version
               // takes.
               // Only the default resolution: a request naming a version
               // that does not exist answers 404 without publishing.
               if (
                  !underLock &&
                  version.requested() === undefined &&
                  !this.hasResident(name) &&
                  this.configuredPublishRetries.has(name)
               ) {
                  await this.retryConfiguredPublish(name);
               }
               if (
                  this.hasResident(name) &&
                  (underLock || version.requested() === undefined)
               ) {
                  return undefined;
               }
               return (
                  await this.versionService.getLoaded(name, version.requested())
               )?.loaded;
            },
         },
         packageName,
         modelName,
         source,
         includeSql,
         givens,
         scope,
         versionId,
         overlay,
      );
   }

   public listApiConnections(): ApiConnection[] {
      return this.apiConnections;
   }

   /**
    * The connections that may share a digest with another of this
    * environment's (connection_digest_peers.ts), as a build reads them.
    */
   public digestSharedConnections(): Promise<DigestPeers> {
      return digestSharedConnections(this.malloyConfig.malloyConfig);
   }

   /**
    * Whether `url` lies under a data path this environment configures: a
    * DuckLake connection's or a storage destination's `storage.bucketUrl`.
    * An object store refusing such a URL is the database's storage
    * credentials at fault, not the query (StorageAccessDeniedError.managed).
    */
   public isConfiguredStorageUrl(url: string): boolean {
      const locations: string[] = [];
      for (const c of [...this.apiConnections, ...this.destinations]) {
         const bucketUrl = (
            c as { ducklakeConnection?: { storage?: { bucketUrl?: unknown } } }
         ).ducklakeConnection?.storage?.bucketUrl;
         if (typeof bucketUrl === "string" && bucketUrl) {
            locations.push(bucketUrl);
         }
      }
      return isUnderStorageLocation(url, locations);
   }

   public getApiConnection(connectionName: string): ApiConnection {
      const connection = this.apiConnections.find(
         (connection) => connection.name === connectionName,
      );
      if (!connection) {
         throw new ConnectionNotFoundError(
            `Connection ${connectionName} not found`,
         );
      }
      return connection;
   }

   /**
    * Replaces the destination list, re-validating every entry however it
    * arrived. An entry carrying only the fields a read reports is resolved
    * against the stored list, so a read-modify-write keeps configs it was never
    * shown. `rejectInvalid` refuses a bad entry (a request body) instead of
    * dropping it (config or a restored row); either way, a destination whose
    * build schema a connection's `readableSchemas` lists throws, which fails an
    * environment's load.
    */
   public setStorageDestinations(
      storageDestinations: ApiConnection[],
      { rejectInvalid = false }: { rejectInvalid?: boolean } = {},
   ): void {
      const next = this.resolveStorageDestinations(
         storageDestinations,
         rejectInvalid,
      );
      refuseListedDestinationSchema(this.apiConnections, next);
      this.applyStorageDestinations(next);
   }

   private resolveStorageDestinations(
      storageDestinations: ApiConnection[],
      rejectInvalid: boolean,
   ): ApiConnection[] {
      // Resolved first so a "keep this one" reference validates as the stored
      // destination it names.
      const requested = Array.isArray(storageDestinations)
         ? storageDestinations.map((destination) =>
              this.resolveDestinationReference(destination),
           )
         : storageDestinations;
      return rejectInvalid
         ? processStorageDestinationsOrThrow(requested)
         : processStorageDestinations(requested);
   }

   private applyStorageDestinations(next: ApiConnection[]): void {
      const previous = this.destinations;
      this.destinations = next;
      this.destinationsAuthoritative = true;
      this.warnOnDestinationOverlap();
      this.forgetUnlandedPairs();

      // An orchestrator re-pushing its desired state on a loop must not
      // re-attach every destination each cycle, so an equal list (ignoring
      // order) is a no-op — but only once a config has been built, since the
      // constructor's call compares two empty lists.
      if (
         this.destinationMalloyConfig &&
         storageDestinationsEqual(previous, this.destinations)
      ) {
         return;
      }

      this.rebuildDestinationMalloyConfig();
      if (previous.length > 0 || this.destinations.length > 0) {
         logger.info(
            `Environment ${this.environmentName} has ${this.destinations.length} storage destination(s)`,
            { destinations: this.destinations.map((d) => d.name) },
         );
      }
   }

   /**
    * Warns when a connection a model can name reaches a storage
    * destination's tables (destination_overlap.ts): a destination holds
    * gated sources' rows ungated, so such a connection lets any package read
    * them by name. A warning only: the operator's configuration decides.
    */
   private warnOnDestinationOverlap(): void {
      for (const overlap of destinationOverlaps(
         this.apiConnections ?? [],
         this.destinations ?? [],
      )) {
         if (overlap.readable) {
            logger.warn(
               `Connection "${overlap.connection}" reaches storage destination "${overlap.destination}": ${overlap.reason}. A destination holds stored tables, gated sources' rows among them with no gate, and models can read them through the connection by name. Never configure a destination's catalog or data path as a connection models can name.`,
               {
                  environmentName: this.environmentName,
                  connection: overlap.connection,
                  destinationName: overlap.destination,
               },
            );
         }
      }
   }

   /**
    * Substitutes the stored destination for a config-less entry naming one.
    * Anything else is returned untouched (an unknown reference then fails
    * validation).
    */
   private resolveDestinationReference(
      destination: ApiConnection,
   ): ApiConnection {
      if (!destination || typeof destination !== "object") {
         return destination;
      }
      const carriesOnlyReportedFields = Object.keys(destination).every(
         (field) => DESTINATION_READ_FIELDS.has(field),
      );
      if (!carriesOnlyReportedFields) {
         return destination;
      }
      return (
         this.namedDestinations().find(
            (stored) => stored.name === destination.name,
         ) ?? destination
      );
   }

   /**
    * Give a loaded package the environment's deployment facts, read live: a
    * connection configured after the load clears its publish warning with no
    * reload.
    */
   private attachDeploymentFacts(_package: Package): void {
      _package.materialization().setDeploymentFacts({
         connectionCanHoldTable: (connectionName) => {
            if (!this.connectionsAuthoritative) return undefined;
            const connection = this.apiConnections.find(
               (c) => c.name === connectionName,
            );
            return connection
               ? getStaticConnectionAttributes(connection.type)?.canPersist
               : undefined;
         },
         versionsOf: (packageName) =>
            this.statusSnapshot.versionsOf(packageName),
         latestOf: (packageName) => this.statusSnapshot.latestOf(packageName),
         planInstaller: () => this.planInstallerFor(_package),
         dataInliningLimit: (name) =>
            recordedInliningLimit(
               (
                  this.namedDestinations().find((d) => d.name === name) ??
                  this.apiConnections.find((c) => c.name === name)
               )?.ducklakeConnection,
            ),
      });
   }

   /**
    * (Re)assemble the destination connections, draining the previous
    * generation's handles. A failure is not fatal: the environment serves on,
    * builds refuse and materialized queries go live.
    */
   private rebuildDestinationMalloyConfig(): void {
      const previous = this.destinationMalloyConfig;
      try {
         // Rooted apart from the connections' files so a destination never
         // shares a pooled DuckDB instance with a same-named connection (see
         // STORAGE_DESTINATIONS_DIR); must exist before the first lookup.
         const destinationRoot = storageDestinationRoot(this.environmentPath);
         // Never a proxy entry: no serve shape or attach may query through
         // it, so it is never a connection here.
         const named = this.namedDestinations();
         if (named.length > 0) {
            fs.mkdirSync(destinationRoot, { recursive: true });
         }
         this.destinationMalloyConfig = buildEnvironmentMalloyConfig(
            named,
            destinationRoot,
            false,
            {
               origin: "storage-destination",
               environmentName: this.environmentName,
            },
         );
      } catch (error) {
         logger.error(
            `Failed to assemble storage destinations for environment ${this.environmentName}; serving without them`,
            { error },
         );
         this.destinationMalloyConfig = buildEnvironmentMalloyConfig(
            [],
            storageDestinationRoot(this.environmentPath),
            false,
            { origin: "storage-destination" },
         );
      }
      if (previous && previous !== this.destinationMalloyConfig) {
         previous.retire();
         this.retireConnectionGeneration(
            `environment ${this.environmentName} destinations`,
            () => previous.releaseConnections(),
         );
      }
   }

   /** The names of the environment's syncs as the store last read them: none before it has. */
   public syncs(): readonly string[] {
      return this.syncNames;
   }

   /** Take the names of the environment's syncs as the store holds them. */
   public setSyncs(names: readonly string[]): void {
      this.syncNames = names;
      this.forgetUnlandedPairs();
   }

   /**
    * After a connection edit, re-derive the build plan of every loaded package
    * and loaded version whose persist sources build on a changed connection
    * (see {@link Package.markBuildPlanStale}): a content address folds in its
    * connection's digest, so the edit can move it. A package whose plan does
    * not touch a changed connection is left alone; one whose plan is
    * unavailable is re-derived, since its connections are unknown.
    */
   private refreshBuildPlans(
      changed: ReadonlySet<string>,
      moved: ReadonlySet<string> = new Set(),
   ): void {
      if (changed.size === 0) return;
      this.connectionGeneration++;
      this.connectionChanges.push({
         generation: this.connectionGeneration,
         names: [...changed].sort(),
         moved: [...moved].sort(),
      });
      if (this.connectionChanges.length > CONNECTION_CHANGES_KEPT) {
         this.connectionChanges.shift();
      }
      const configured = this.connectionNames();
      for (const name of moved) {
         if (configured.has(name)) {
            this.lastMoves.set(name, this.connectionGeneration);
         } else {
            this.lastMoves.delete(name);
         }
      }
      this.connectionsChanged(this.connectionGeneration, changed, moved);
   }

   /**
    * The connection-change event (docs/design/server-domain.md §3.2): the
    * edit that made `generation` changed `changed`. Each loaded copy whose
    * plan builds on one is marked stale at once, so readers wait for it, its
    * stored tables on a connection in `moved` unbound, and queued to re-derive
    * its plan outside its package's lock and install it under that lock, only
    * while `generation` is still current (see
    * {@link refreshPlanOf}). Takes no lock: the edit calls it holding the
    * connection lock, and nothing here nests the package lock inside it.
    */
   private connectionsChanged(
      generation: number,
      changed: ReadonlySet<string>,
      moved: ReadonlySet<string>,
   ): void {
      if (generation !== this.connectionGeneration) return;
      const loaded = [
         ...this.packages.values(),
         ...(this.versionService?.cache.entries() ?? []).map(([, , v]) => v),
      ];
      for (const _package of loaded) {
         if (Environment.planUsesAny(_package, changed)) {
            this.schedulePlanRefresh(_package, changed, moved);
         }
      }
      // A version's inputs may resolve to other tables now (docs/inputs.md,
      // §4, "After a connection edit").
      for (const [
         packageName,
         versionId,
         loaded,
      ] of this.versionService?.cache.entries() ?? []) {
         if (intersects(changed, loaded.checkedConnections())) {
            this.startInputCheck(packageName, versionId);
         }
      }
   }

   /**
    * Compile a copy of a package that may come to serve
    * ({@link copyFindable}), with the generation of the connections it
    * began at.
    */
   private async createCopy(
      packageName: string,
      packagePath: string,
      cleanupOnFailure: boolean,
      options: Parameters<typeof Package.create>[5],
   ): Promise<Package> {
      const generation = this.connectionGeneration;
      const created = await Package.create(
         this.environmentName,
         packageName,
         packagePath,
         () => this.malloyConfig.malloyConfig,
         cleanupOnFailure,
         options,
      );
      this.connectionsKnownTo.set(created, generation);
      return created;
   }

   /**
    * The connection generation each copy was made at, or was last findable
    * at: the edits after it are ones {@link connectionsChanged} did not tell
    * the copy of.
    */
   private readonly connectionsKnownTo = new WeakMap<Package, number>();

   /**
    * Every copy a query can come to read becomes findable through here: the
    * unversioned one as it enters `packages`, a version's as it enters the
    * version cache. Synchronous with that step. {@link connectionsChanged}
    * tells only the copies it can find, so a connection edit made while this
    * one loaded, or waited to be swapped in, is applied to it now, as the
    * edit would have.
    */
   private copyFindable(_package: Package): void {
      const generation = this.connectionsKnownTo.get(_package);
      this.connectionsKnownTo.set(_package, this.connectionGeneration);
      if (generation === undefined) return;
      this.applyConnectionEditsSince(generation, _package);
   }

   /** Mark `_package` with what the connection edits after `generation` did. */
   private applyConnectionEditsSince(
      generation: number,
      _package: Package,
   ): void {
      if (this.connectionGeneration === generation) return;
      const changed = this.connectionsChangedSince(generation);
      if (!Environment.planUsesAny(_package, changed)) return;
      const moved = this.connectionsChangedSince(generation, "moved");
      const all = _package.materialization().plan.connectionNames() ?? [];
      this.schedulePlanRefresh(_package, changed ?? all, moved ?? all);
   }

   /** The connections as they are now, for {@link connectionsMovedSince}. */
   public connectionsNow(): ConnectionsAt {
      return {
         generation: this.connectionGeneration,
         names: this.connectionNames(),
      };
   }

   private connectionNames(): Set<string> {
      return new Set(this.apiConnections.flatMap((c) => c.name ?? []));
   }

   /**
    * Whether an edit after `start` pointed a connection `pkg` builds from
    * elsewhere, or deleted it (created again since or not). Exact however
    * many edits landed, unlike {@link connectionsChangedSince}.
    */
   public connectionsMovedSince(start: ConnectionsAt, pkg: Package): boolean {
      const now = this.connectionNames();
      const moved = new Set([
         ...[...start.names].filter((name) => !now.has(name)),
         ...[...this.lastMoves]
            .filter(([, at]) => at > start.generation)
            .map(([name]) => name),
      ]);
      if (moved.size === 0) return false;
      return (
         Environment.planUsesAny(pkg, moved) ||
         pkg
            .getExtractPlan()
            .some(
               (extract) =>
                  moved.has(extract.originConnection) ||
                  moved.has(extract.connection),
            )
      );
   }

   /**
    * Every connection the edits after `generation` changed, together: a load
    * that two quick edits overtook derived its plan before both, so the
    * latest edit's connections alone would miss the first one's. Undefined
    * when an edit since is older than the changes kept: then any connection
    * may have changed.
    */
   private connectionsChangedSince(
      generation: number,
      which: "names" | "moved" = "names",
   ): Set<string> | undefined {
      if (generation >= this.connectionGeneration) return new Set();
      const since = this.connectionChanges.filter(
         (c) => c.generation > generation,
      );
      if (since.length < this.connectionGeneration - generation) {
         return undefined;
      }
      return new Set(since.flatMap((c) => c[which]));
   }

   /** Whether `_package`'s plan builds on a connection in `changed` (undefined: any). */
   private static planUsesAny(
      _package: Package,
      changed: ReadonlySet<string> | undefined,
   ): boolean {
      if (changed === undefined) return true;
      const names = _package.materialization().plan.connectionNames();
      if (names === null) return true;
      for (const name of names) if (changed.has(name)) return true;
      return false;
   }

   /**
    * Mark `_package`'s plan stale at once, so readers wait for it, unbind its
    * stored tables on `movedConnections`, and queue its re-derivation (see
    * {@link PlanRefreshQueue}).
    */
   private schedulePlanRefresh(
      _package: Package,
      changedConnections: Iterable<string>,
      movedConnections: Iterable<string>,
   ): void {
      if (this.planRefreshes.isClosed()) return;
      const changed = [...changedConnections];
      _package.markBuildPlanStale(changed, movedConnections);
      this.planRefreshes.enqueue(_package, changed);
   }

   /**
    * One queued re-derivation of `pkg`'s plan: compiled in the load pool
    * with no lock held, against the connections of the generation it
    * started at, then installed under the package's lock by
    * {@link installPlanIfCurrent}. A load or bind under the package's lock
    * therefore reads one plan throughout.
    */
   private async refreshPlanOf(
      pkg: Package,
      retryFailed: boolean,
      derived: () => void,
   ): Promise<PlanRefreshOutcome> {
      const generation = this.connectionGeneration;
      let declined: PlanRefreshOutcome | undefined;
      const installed = await pkg.refreshBuildPlan({
         retryFailed,
         // A version's files never change; only the unversioned package a
         // reload replaces can serve an older model than its files.
         isStale: () => this.servesOlderModel(pkg),
         install: async (apply) => {
            derived();
            declined = await this.installPlanIfCurrent(pkg, generation, apply);
            return declined === undefined;
         },
      });
      if (declined) return declined;
      if (installed) return { kind: "derived" };
      return pkg.materialization().plan.lastRefreshFailedTransiently()
         ? { kind: "failedTransiently" }
         : { kind: "failed" };
   }

   /**
    * Under `pkg`'s package lock, `apply` the plan a refresh derived at
    * `generation`, while `pkg` is still the copy served and no connection
    * edit has landed since; otherwise why not. An edit since queued the
    * package again when the plan in force builds on what it changed, and
    * its refresh installs; when it did not, the outcome asks for that.
    */
   private async installPlanIfCurrent(
      pkg: Package,
      generation: number,
      apply: () => void,
   ): Promise<PlanRefreshOutcome | undefined> {
      if (!this.isLoadedCopy(pkg)) return { kind: "gone" };
      try {
         return await this.withPackageLock(pkg.getPackageName(), async () => {
            if (!this.isLoadedCopy(pkg)) return { kind: "gone" };
            if (this.connectionGeneration !== generation) {
               const since = this.connectionsChangedSince(generation);
               // More edits landed than are kept: which connections they
               // changed is not known, and the edit that queued it may have
               // judged by a plan this one replaces, so it is queued again
               // for every connection its plan builds on.
               if (since === undefined) {
                  return {
                     kind: "superseded",
                     requeue:
                        pkg.materialization().plan.connectionNames() ?? [],
                  };
               }
               return Environment.planUsesAny(pkg, since)
                  ? { kind: "superseded" }
                  : { kind: "superseded", requeue: since };
            }
            apply();
            return undefined;
         });
      } catch (error) {
         // The package is being deleted (its lock answers gone): its copy is
         // no longer served.
         if (this.isLoadedCopy(pkg)) throw error;
         return { kind: "gone" };
      }
   }

   /**
    * The `install` for a plan refresh of `pkg` outside the queue (a timed
    * re-derivation, a rebind after drift): installed by
    * {@link installPlanIfCurrent} against the connection generation of now,
    * and queued again when a connection edit superseded it and did not
    * queue it itself.
    */
   private planInstallerFor(
      pkg: Package,
   ): (apply: () => void) => Promise<boolean> {
      const generation = this.connectionGeneration;
      return async (apply) => {
         const outcome = await this.installPlanIfCurrent(
            pkg,
            generation,
            apply,
         );
         if (outcome?.kind === "superseded" && outcome.requeue) {
            this.planRefreshes.enqueue(pkg, outcome.requeue);
         }
         return outcome === undefined;
      };
   }

   /** Whether `_package` is the copy this environment serves (unversioned or a cached version). */
   private isLoadedCopy(_package: Package): boolean {
      if (this.resident(_package.getPackageName()) === _package) return true;
      return (this.versionService?.cache.entries() ?? []).some(
         ([, , version]) => version === _package,
      );
   }

   /**
    * The storage destinations' connections. Never the same object as
    * {@link getEnvironmentMalloyConfig}: the two resolve disjoint name sets.
    */
   public getStorageDestinationMalloyConfig() {
      return this.destinationMalloyConfig.malloyConfig;
   }

   /**
    * What a package's extract binding reads of this environment, each call
    * live: a destination list swap or rebuild needs no reload of a package,
    * and a statement already running keeps the generation it started on.
    */
   public extractEnvironment(): ExtractEnvironment {
      return {
         environmentName: this.environmentName,
         destinations: () => this.namedDestinations(),
         connections: () => this.apiConnections,
         describe: describeExtractColumns,
         destinationConfig: () => this.getStorageDestinationMalloyConfig(),
         root: this.environmentPath,
         snapshotsChangingTables,
      };
   }

   /** The stored destinations could not be read; see {@link destinationsAuthoritative}. */
   public markStorageDestinationsUnknown(): void {
      this.destinationsAuthoritative = false;
   }

   /** See {@link destinationsAuthoritative}. */
   public hasAuthoritativeStorageDestinations(): boolean {
      return this.destinationsAuthoritative;
   }

   /** The connection list is a best guess; see {@link connectionsAuthoritative}. */
   public markConnectionsUnknown(): void {
      this.connectionsAuthoritative = false;
   }

   /** See {@link connectionsAuthoritative}. */
   public hasAuthoritativeConnections(): boolean {
      return this.connectionsAuthoritative;
   }

   /**
    * The destinations with their configs. Deliberately exposed by no
    * controller: a config carries warehouse credentials.
    */
   public listStorageDestinations(): ApiConnection[] {
      return this.destinations;
   }

   public hasStorageDestination(destinationName: string): boolean {
      return this.namedDestinations().some(
         (destination) => destination.name === destinationName,
      );
   }

   /**
    * The destinations a lookup by name may find: every entry but a proxy to
    * another Publisher's connection (`type: "publisher"`), which simulated
    * materialization reads for its type and existing tables only. Skipped
    * where every lookup starts, so nothing builds into such an entry, drops
    * from it or queries through it, whatever name a model or route gives.
    */
   private namedDestinations(): ApiConnection[] {
      return this.destinations.filter((d) => !isProxyDestination(d));
   }

   /**
    * Resolves a storage destination by name. Never falls back to the
    * connection list: an unknown destination must fail rather than write into
    * a same-named connection, the tenant's own warehouse.
    */
   public getStorageDestination(destinationName: string): ApiConnection {
      const destination = this.namedDestinations().find(
         (destination) => destination.name === destinationName,
      );
      if (!destination) {
         throw new DestinationNotFoundError(
            `Storage destination ${destinationName} not found`,
         );
      }
      return destination;
   }

   public async getMalloyConnection(connectionName: string) {
      return this.malloyConfig.malloyConfig.connections.lookupConnection(
         connectionName,
      );
   }

   /** The build port's `managedStorageScope` (build_upstreams.ts). */
   public async managedStorageScope(
      connectionName: string,
   ): Promise<readonly string[] | undefined> {
      return managedScopeOf(
         await this.getMalloyConnection(connectionName),
         connectionName,
      );
   }

   public getEnvironmentMalloyConfig() {
      return this.malloyConfig.malloyConfig;
   }

   public async runConnectionUpdateExclusive<T>(
      fn: () => Promise<T>,
   ): Promise<T> {
      return this.connectionMutex.run(fn);
   }

   private retireConnectionGeneration(
      label: string,
      releaseConnections: () => Promise<void>,
   ): void {
      const generation: RetiredConnectionGeneration = {
         label,
         releaseConnections,
      };
      generation.timer = setTimeout(() => {
         locks.detach(() =>
            this.releaseRetiredConnectionGeneration(generation),
         );
      }, RETIRED_CONNECTION_DRAIN_MS);
      (
         generation.timer as ReturnType<typeof setTimeout> & {
            unref?: () => void;
         }
      ).unref?.();
      this.retiredConnectionGenerations.add(generation);
   }

   private async releaseRetiredConnectionGeneration(
      generation: RetiredConnectionGeneration,
   ): Promise<void> {
      if (!this.retiredConnectionGenerations.delete(generation)) return;

      if (generation.timer) {
         clearTimeout(generation.timer);
      }

      try {
         await generation.releaseConnections();
      } catch (error) {
         logger.error(
            `Error releasing retired connection generation ${generation.label}`,
            { error },
         );
      }
   }

   private async releaseAllRetiredConnectionGenerations(): Promise<void> {
      await Promise.all(
         [...this.retiredConnectionGenerations].map((generation) =>
            this.releaseRetiredConnectionGeneration(generation),
         ),
      );
   }

   /**
    * Snapshot of the packages loaded in memory; never triggers a load, so the
    * materialization scheduler sweeps only what something else loaded.
    * Published versions are swept separately (VersionService.activeVersions),
    * and the scheduler loads a version when its schedule comes due.
    */
   public getLoadedPackages(): Package[] {
      return [...this.packages.values()];
   }

   /**
    * How many compiled copies serve here now: each unversioned copy and each
    * loaded version, as `/status` lists them. Never loads anything.
    */
   public countServingCopies(): number {
      return (
         this.packages.size + (this.versionService?.cache.entries().length ?? 0)
      );
   }

   /** The loaded package whose directory is `path`, with its version id when it is a loaded version rather than the single slot; never loads anything. */
   public loadedPackageAt(
      path: string,
   ): { name: string; versionId?: string } | undefined {
      for (const pkg of this.packages.values()) {
         if (pkg.getPackagePath() === path) {
            return { name: pkg.getPackageName() };
         }
      }
      for (const [name, version, pkg] of this.versionService?.cache.entries() ??
         []) {
         if (pkg.getPackagePath() === path) return { name, versionId: version };
      }
      return undefined;
   }

   /**
    * Whether a compiled copy of `name` is in memory: its single slot, or any
    * of its versions. Never loads anything.
    */
   public hasLoadedPackage(name: string): boolean {
      if (this.hasResident(name)) return true;
      return (
         (this.versionService?.cache.loadedVersionsOf(name).length ?? 0) > 0
      );
   }

   /**
    * The packages this environment holds, as the API describes them. A
    * metadata read: it never loads a package.
    *
    * A resident copy is described without its lock, so a reloading package is
    * listed with `status.loading` (its previous copy still serves) rather than
    * vanishing. A registered package that is not resident (configured and
    * waiting for its first load, or a versioned package whose `latest` is not
    * in memory) is listed by name, `resource` and `status` only, with
    * `status.serving` false; {@link loadRegisteredPackages} loads them, as the
    * boot does.
    *
    * A first-time load has nothing to describe and is listed (name and
    * `status` only) only under `includeLoading`, for orchestrators. A caller
    * that needs a package it can serve now reads `status.serving`: a registered
    * package not in memory is listed with it false, and loads on first use.
    */
   public async listPackages(
      options: PackageListingOptions = {},
   ): Promise<ApiPackage[]> {
      logger.debug("Listing packages", {
         environmentPath: this.environmentPath,
      });
      try {
         const names = new Set<string>([
            ...this.lifecycle.registeredNames(),
            ...(options.includeLoading ? this.loadsInFlight.names() : []),
         ]);
         const packageMetadata = await Promise.all(
            Array.from(names).map((packageName) =>
               this.listedPackage(packageName, options, false),
            ),
         );
         return packageMetadata.filter(
            (metadata): metadata is ApiPackage => metadata !== undefined,
         );
      } catch (error) {
         logger.error("Error listing packages", { error });
         throw error;
      }
   }

   /**
    * Every package of this environment as the package lists answer it, by
    * name: the stored record alone, whatever is in memory, a package that does
    * not compile included. Empty for an environment with no row.
    */
   public async packageEntries(): Promise<PackageListEntry[]> {
      return (await this.packageRecords()).map(({ entry }) => entry);
   }

   /**
    * {@link packageEntries}, each with whether the package ever published: one
    * that never did has nothing to serve.
    */
   public async packageRecords(): Promise<
      { entry: PackageListEntry; neverPublished: boolean }[]
   > {
      const environmentId = this.boundEnvironmentId;
      if (environmentId === null || !this.packageLists) return [];
      // So an entry read after a load or a bind answered says what it left.
      await Promise.all(this.failureDrops);
      const records = await this.packageLists.listPackageEntries(environmentId);
      return records.map((record) => ({
         entry: packageListEntryOf(
            this.environmentName,
            record,
            this.isLive(record.name),
         ),
         neverPublished: record.neverPublished,
      }));
   }

   /**
    * Load every registered package that is not resident, as the boot does
    * for the packages the database holds. A failed load is recorded against
    * its package (see `recordLoadError`), never thrown.
    */
   public async loadRegisteredPackages(): Promise<void> {
      await Promise.all(
         this.lifecycle
            .registeredNames()
            .map((packageName) => this.listedPackage(packageName, {}, true)),
      );
   }

   /**
    * One registered package's entry as {@link listPackages} describes it,
    * loading that package alone when it is not resident. Undefined when the
    * name is not registered (or is not listable, as `listPackages` decides).
    * A load that fails is recorded against this package only.
    */
   public async loadListedPackage(
      packageName: string,
   ): Promise<ApiPackage | undefined> {
      if (!this.lifecycle.isRegistered(packageName)) return undefined;
      return this.listedPackage(packageName, {}, true);
   }

   /**
    * One package's listing entry. With `load`, a registered package that is
    * not resident is loaded first (a failure is recorded against it and the
    * entry is dropped); without, it is described from what is in memory.
    */
   private async listedPackage(
      packageName: string,
      options: PackageListingOptions,
      load: boolean,
   ): Promise<ApiPackage | undefined> {
      const phase = this.lifecycle.phaseOf(packageName);
      if (phase === "unloading") {
         return undefined;
      }
      try {
         const resident = this.resident(packageName);
         // A package whose load failed is reported by its error
         // (getFailedPackages, /status `loadErrors`), never listed beside
         // it: a read that does not load leaves it out, as the load it
         // replaced did by throwing. A failure can be recorded while the
         // package stays registered, so its phase does not say so.
         if (
            !load &&
            resident === undefined &&
            !this.loadsInFlight.has(packageName) &&
            this.lifecycle.hasFailure(packageName)
         ) {
            return undefined;
         }
         // A versioned package is listed as its latest; every other
         // package from its single slot below.
         if (
            resident === undefined &&
            (await this.versionService?.isVersioned(packageName))
         ) {
            // `/status` lists each version instead (see
            // listVersionEntries), so it skips loading the latest.
            if (options.operational) return undefined;
            if (!load)
               return await this.listedUnloadedVersionedPackage(packageName);
            return await this.listedVersionedPackage(packageName);
         }
         // A slim `/status` entry reads only the binding, so it skips
         // the package's metadata and the warnings computed with it.
         const slim = options.operational === true;
         let metadata: ApiPackage | undefined;
         let loaded: Package | undefined;
         let notResident = false;
         if (resident !== undefined) {
            loaded = resident;
            if (slim) return this.statusEntry(packageName, loaded);
            metadata = resident.getPackageMetadata();
         } else if (this.loadsInFlight.has(packageName)) {
            if (!options.includeLoading) {
               return undefined;
            }
            metadata = { name: packageName };
         } else if (phase === "loading") {
            // An interrupted load: reloading it from this read path
            // would repeat the work on every listing.
            return undefined;
         } else if (
            this.transientRetries.pending(transientKey("load", packageName))
         ) {
            // A first load a transient error stopped, waiting on
            // its background retry: listed as not serving, never
            // loaded from this read path.
            if (slim) return this.statusEntry(packageName, undefined);
            if (!options.includeLoading) return undefined;
            metadata = { name: packageName };
         } else if (phase === "absent" || phase === "failed") {
            // Listed only as a load in flight, which has since failed
            // (one that succeeded is resident or versioned): its
            // caller has the error, and a read never loads it.
            return undefined;
         } else if (!load) {
            // Configured, not yet loaded: described by name, never loaded
            // from a read.
            if (slim) return this.statusEntry(packageName, undefined);
            metadata = {
               name: packageName,
               resource: packageResource(this.environmentName, packageName),
            };
            notResident = true;
         } else {
            loaded = await this.getPackage(
               parsePackageName(packageName),
               false,
            );
            if (slim) return this.statusEntry(packageName, loaded);
            metadata = loaded.getPackageMetadata();
         }
         metadata.name = packageName;
         if (options.operational || notResident) {
            metadata.status = this.describePackageStatus(packageName);
         }
         return metadata;
      } catch (error) {
         logger.error(
            `Failed to load package: ${packageName} due to : ${error}`,
         );
         // A transient error the load is retrying is not a
         // failure yet (noteFirstLoadFailure records one once
         // the attempts run out).
         if (this.transientRetries.pending(transientKey("load", packageName))) {
            return undefined;
         }
         // Redacted because getStatus returns it in a response body,
         // and a Postgres/DuckLake ATTACH failure carries the
         // connection string (keyword `password=` or URI userinfo).
         this.transition(packageName, {
            type: "recordLoadError",
            message: redactSecrets(errMessage(error)),
            ...extractFindingsOf(error),
         });
         return undefined;
      }
   }

   /**
    * Where `packageName` was installed from, recorded outside the package
    * directory (see {@link PACKAGE_INSTALL_RECORDS_DIR}).
    */
   private installRecordPath(packageName: string): string {
      return safeJoinUnderRoot(
         this.environmentPath,
         PACKAGE_INSTALL_RECORDS_DIR,
         `${packageName}.json`,
      );
   }

   /**
    * Resolve once no load, reinstall or recompile of the package is in flight,
    * for a caller that must decide against the copy that will be resident.
    */
   public async awaitPackageLoads(packageName: string): Promise<void> {
      await this.loadsInFlight.awaitSettled(packageName);
   }

   /**
    * The `Package.status` the API reports: whether a compiled copy serves, and
    * whether a load is in progress. Lock-free, so it answers during the load.
    * With `versionId`, whether that published version serves, and whether a
    * load of that version (its own, its publish, or one of the whole
    * package) is in progress: a load of another version is not one of its.
    */
   public describePackageStatus(
      packageName: string,
      versionId?: string | null,
   ): ApiPackageStatus {
      const versions = this.versionService;
      const loadingSince = versionId
         ? earliest(
              this.loadsInFlight.sinceForVersion(packageName, versionId),
              versions?.publishingSince(packageName, versionId),
           )
         : this.loadsInFlight.since(packageName);
      // A versioned package serves through its loaded versions.
      const servingVersions = versions
         ? versions.cache.loadedVersionsOf(packageName)
         : [];
      const serving = versionId
         ? servingVersions.includes(versionId)
         : this.hasResident(packageName) || servingVersions.length > 0;
      return {
         serving,
         loading: loadingSince !== undefined,
         ...(loadingSince !== undefined
            ? { loadingSince: new Date(loadingSince).toISOString() }
            : {}),
      };
   }

   /**
    * A package's slim `GET /status` entry: what a reconcile reads, without the
    * package's metadata (see PackageStatusEntry). `loaded` is the copy whose
    * binding it reports, when one is in memory. The binding includes
    * `boundManifestDigest`: with `bound`, what confirms a bind whose
    * response a host did not get, and what tells a manifest rewritten in
    * place from the one bound.
    */
   private statusEntry(
      packageName: string,
      loaded: Package | undefined,
      versionId?: string,
   ): ApiPackageStatusEntry {
      const binding = loaded?.getOperationalFields();
      return {
         name: packageName,
         resource: packageResource(this.environmentName, packageName),
         ...(versionId !== undefined && { versionId }),
         status: this.describePackageStatus(packageName, versionId),
         ...(binding && {
            manifestBindingStatus: binding.manifestBindingStatus,
            boundManifestUri: binding.boundManifestUri,
            boundManifestDigest: binding.boundManifestDigest,
         }),
         ...materializationDigestOf(loaded),
         ...extractStatusesOf(loaded),
      };
   }

   /**
    * `GET …/packages/{packageName}/status`: how this server holds the package,
    * or the named version of it (its `latest` when none is named), right now.
    * Never loads anything: a copy that is not in memory reports
    * `status.serving` false and none of the load fields. 404 for a package
    * this environment does not know.
    */
   public async describeServingState(
      packageName: string,
      versionId: VersionRef = VersionRef.LATEST,
   ): Promise<ApiPackageServingState> {
      assertSafePackageName(packageName);
      const resource = packageResource(this.environmentName, packageName);
      const versions = this.versionService;
      if (
         versions &&
         (versionId.requested() !== undefined ||
            (!this.hasResident(packageName) &&
               (await versions.isVersioned(packageName))))
      ) {
         let named = versionId.requested();
         if (named === undefined) {
            const latest = await versions.latestOf(packageName);
            if (latest === null) {
               return {
                  name: packageName,
                  resource,
                  versionId: null,
                  status: this.describePackageStatus(packageName),
               };
            }
            named = latest;
         }
         // 404 for a version this package lacks.
         const row = await versions.getVersion(packageName, named);
         const loaded = versions.cache.peek(packageName, row.versionId);
         return {
            name: packageName,
            resource,
            versionId: row.versionId,
            loaded: loaded !== undefined,
            archived: row.archived,
            status: this.describePackageStatus(packageName, row.versionId),
            ...this.contentHashField(row, loaded),
            ...this.notLoadedFields(row, loaded !== undefined),
            ...loaded?.getOperationalFields(),
            ...servingVerdicts(loaded),
         };
      }
      const resident = this.resident(packageName);
      if (
         resident === undefined &&
         !this.lifecycle.isRegistered(packageName) &&
         !this.loadsInFlight.has(packageName)
      ) {
         throw new PackageNotFoundError(
            `Package ${packageName} not found in environment ${this.environmentName}`,
         );
      }
      return {
         name: packageName,
         resource,
         status: this.describePackageStatus(packageName),
         ...resident?.getOperationalFields(),
         ...servingVerdicts(resident),
      };
   }

   /**
    * Run `fn` with the package marked as loading (see `loadsInFlight`). Every
    * path that compiles a copy runs inside this, from acceptance (download
    * included) until it settles or rolls back.
    */
   private trackPackageLoad<T>(
      packageName: string,
      fn: () => Promise<T>,
      scope?: LoadScope,
   ): Promise<T> {
      // A load or publish that a connection edit overtook derived its plan
      // under the old connections: re-derive it, and the package's other
      // loaded copies, once it lands (see refreshBuildPlans).
      const generation = this.connectionGeneration;
      const tracked = async (): Promise<T> => {
         let result: T | undefined;
         Environment.loadsRunning++;
         try {
            result = await fn();
            return result;
         } finally {
            Environment.loadsRunning--;
         }
      };
      const tracking = this.loadsInFlight.track(packageName, tracked, scope);
      return tracking.then((result) => {
         if (this.connectionGeneration !== generation) {
            const loaded = [
               ...(result instanceof Package ? [result] : []),
               ...[this.resident(packageName)],
               ...(this.versionService?.cache.entries() ?? [])
                  .filter(([name]) => name === packageName)
                  .map(([, , version]) => version),
            ];
            for (const _package of new Set(loaded)) {
               if (_package) {
                  // Those before it became findable were applied then.
                  const known = this.connectionsKnownTo.get(_package) ?? 0;
                  this.applyConnectionEditsSince(
                     Math.max(generation, known),
                     _package,
                  );
               }
            }
         }
         return result;
      });
   }

   /**
    * Run `fn` holding the package's lock, a field of its node (SD-Q14),
    * which every path that mutates or reads `{environmentPath}/{packageName}/`
    * must go through. A name with no node reserves one under the package
    * registry's lock, so `Sales` and `sales` (one folder on a
    * case-insensitive file system) meet at one node and one lock. Not
    * reentrant: inside `fn`, use the `_xxxLocked` variants or it deadlocks.
    */
   public async withPackageLock<T>(
      packageName: string,
      fn: () => Promise<T>,
   ): Promise<T> {
      assertSafePackageName(packageName);
      const { node, granted } = await this.packageNodes.acquire(packageName);
      // Inside a package load, the wait ends when the load is cancelled.
      return runExclusiveUnlessAborted(
         this.settledOnRelease(node, granted, node.lock),
         "waiting for the package lock",
         fn,
      );
   }

   /**
    * One of a version's locks, on its slot in the package's node (SD-Q14);
    * the acquire is started before this resolves.
    */
   private async versionSlotLock(
      packageName: string,
      versionId: string,
      kind: "versionSlot" | "versionSlotFiles",
   ): Promise<SlotLock> {
      for (;;) {
         const node = await this.packageNodes.nodeFor(packageName);
         // A node that died while this waited for the registry is not
         // locked: ask again, which reserves a new one.
         if (node.life === "dead") continue;
         const slot = node.versionSlot(versionId);
         const lock = kind === "versionSlot" ? slot.lock : slot.filesLock;
         return this.settledOnRelease(node, lock.acquire(), lock, slot);
      }
   }

   /**
    * The slot `versionId`'s runtime state lives on (§1.5), or the package's
    * unversioned slot when there is no version, made when there is none.
    * For a write: a read uses {@link peekSlot}, which makes nothing.
    */
   private stateSlot(
      packageName: string,
      versionId?: string,
   ): VersionSlot<Package> {
      const node = this.packageNodes.nodeForState(packageName);
      return versionId === undefined
         ? node.unversioned
         : node.versionSlot(versionId);
   }

   /** The slot of `versionId` (or the unversioned one) when there is one. */
   private peekSlot(
      packageName: string,
      versionId?: string,
   ): VersionSlot<Package> | undefined {
      const node = this.packageNodes.peek(packageName);
      if (!node) return undefined;
      return versionId === undefined
         ? node.unversioned
         : node.peekVersionSlot(versionId);
   }

   /** The slot a transient retry's record lives on, when there is one. */
   private retrySlot(key: string): VersionSlot<Package> | undefined {
      const { packageName, versionId } = parseTransientKey(key);
      return this.peekSlot(packageName, versionId);
   }

   /** Every slot of every package here, unversioned ones included. */
   private everySlot(): VersionSlot<Package>[] {
      return this.packageNodes
         .allNodes()
         .flatMap((node) => [node.unversioned, ...node.versionSlots()]);
   }

   /** Apply a cleanup event to `versionId`'s slot, when it has one. */
   private applyToSlot(
      packageName: string,
      versionId: string | undefined,
      event: VersionCleanupEvent,
   ): void {
      this.peekSlot(packageName, versionId)?.apply(event);
      this.settleSlots(packageName);
   }

   /** Apply a cleanup event to every version slot of the package. */
   private applyToVersionSlots(
      packageName: string,
      event: VersionCleanupEvent,
   ): void {
      for (const slot of this.packageNodes.peek(packageName)?.versionSlots() ??
         []) {
         slot.apply(event);
      }
      this.settleSlots(packageName);
   }

   /**
    * After a slot's state was cleared: an idle slot goes, and a node no
    * longer registered or in use dies, as when a lock is let go.
    */
   private settleSlots(packageName: string): void {
      const node = this.packageNodes.peek(packageName);
      if (!node) return;
      node.releaseIdleSlots();
      this.packageNodes.settle(node);
   }

   /** A re-check's record goes once nothing of it is left. */
   private dropEmptyRecheck(slot: VersionSlot<Package>): void {
      const recheck = slot.inputs.recheck;
      if (
         recheck &&
         recheck.running === undefined &&
         recheck.previous === undefined &&
         recheck.again === undefined &&
         recheck.byQuery === undefined
      ) {
         slot.inputs.recheck = undefined;
      }
   }

   /** Forget what a manifest bind's retry record counts as binding. */
   private dropBindAttempt(key: string): void {
      this.retrySlot(key)?.bindAttempts.delete(key);
   }

   /**
    * A lock of `node` (or of its `slot`) whose acquire has started: its
    * release lets an idle slot go, and the node die when it is neither
    * registered nor in use any more.
    */
   private settledOnRelease(
      node: PackageNode<Package>,
      granted: Promise<() => void>,
      lock: Pick<Lock, "holding">,
      slot?: VersionSlot<Package>,
   ): SlotLock {
      return {
         acquire: () =>
            granted.then((release) => () => {
               release();
               if (slot) node.releaseSlot(slot);
               this.packageNodes.settle(node);
            }),
         holding: (fn) => lock.holding(fn),
      };
   }

   /**
    * Run `fn` holding the package's placement lock (`placementLock` on its
    * node, #2345): a placement of a new version's folder, or a package
    * delete's move aside through its rows' delete. Last in the lock order
    * but the store's connection.
    */
   public async withPackagePlacement<T>(
      packageName: string,
      fn: () => Promise<T>,
   ): Promise<T> {
      assertSafePackageName(packageName);
      for (;;) {
         const node = await this.packageNodes.nodeFor(packageName);
         // A node that died while this waited for the registry is not
         // locked: ask again, which reserves a new one.
         if (node.life === "dead") continue;
         const lock = node.placementLock;
         const held = this.settledOnRelease(node, lock.acquire(), lock);
         const release = await held.acquire();
         try {
            return await held.holding(fn);
         } finally {
            release();
         }
      }
   }

   /** What `pkg` last bound from the store (settleSharedBindings compares it). */
   private setStoreBindingRead(pkg: Package, signature: string): void {
      pkg.bindingFacts.storeBindingRead = signature;
   }

   /**
    * Read a model file's text, or undefined when there is none. The caller
    * holds the package lock.
    */
   private async _readModelFileLocked(
      target: string,
   ): Promise<string | undefined> {
      try {
         return await fs.promises.readFile(target, "utf8");
      } catch (error) {
         const code = (error as NodeJS.ErrnoException).code;
         // ENOTDIR: a directory on the path is a file, so nothing is here;
         // resolving the directories refuses it (`_resolveModelFileDirLocked`).
         if (code !== "ENOENT" && code !== "ENOTDIR") throw error;
         return undefined;
      }
   }

   /**
    * Settle where a write to `target` really leads, creating nothing, and
    * return the missing directories, deepest first. Caller holds the lock.
    *
    * The target is confined lexically already, but a directory can be a
    * symlink that `mkdir` and the write would follow, so the nearest existing
    * directory (and the file, if a link) must resolve inside the package root
    * and outside `public/` (also reachable by case on a case-insensitive FS).
    */
   private async _resolveModelFileDirLocked(
      packageRoot: string,
      target: string,
   ): Promise<string[]> {
      // A link planted at the file, or a dangling link on the way to it, is
      // refused before anything about where it leads is looked at, with the
      // answer a link out of the package gets, so a write cannot tell a
      // target that exists from one that does not.
      const outside = () =>
         new InvalidModelPathError(
            `Invalid model path: it resolves outside the package.`,
         );
      const isLink = async (p: string) =>
         (
            await fs.promises.lstat(p).catch(() => undefined)
         )?.isSymbolicLink() === true;
      if (await isLink(target)) throw outside();
      // Where the target leads, settled by the package's own walk, which
      // never looks outside the package: a directory link on the way that
      // passes out (and back, or not) is refused here, the same whatever
      // lies outside, before the stats below would follow it.
      try {
         await confinedPackagePath(packageRoot, pathToFileURL(target));
      } catch (error) {
         if (error instanceof ImportOutsidePackageError) throw outside();
         throw error;
      }
      const missing: string[] = [];
      let dir = path.dirname(target);
      while (dir.startsWith(packageRoot)) {
         const stat = await fs.promises.stat(dir).catch((error) => {
            const code = (error as NodeJS.ErrnoException).code;
            // ENOTDIR: an ancestor is a file, found as the walk goes up.
            if (code === "ENOENT" || code === "ENOTDIR") return undefined;
            throw error;
         });
         if (stat === undefined) {
            if (await isLink(dir)) throw outside();
            missing.push(dir);
            dir = path.dirname(dir);
            continue;
         }
         if (!stat.isDirectory())
            throw new InvalidModelPathError(
               `Invalid model path: \`${path.relative(packageRoot, dir).split(path.sep).join("/")}\` ` +
                  `is a file in the package, not a directory.`,
            );
         break;
      }
      const [realRoot, realExisting, realTarget] = await Promise.all([
         fs.promises.realpath(packageRoot),
         fs.promises.realpath(dir).catch(() => undefined),
         // The file itself may be a link; where it leads is checked too.
         missing.length > 0
            ? undefined
            : fs.promises.realpath(target).catch(() => undefined),
      ]);
      for (const real of [realExisting, realTarget]) {
         if (real === undefined) continue;
         if (real !== realRoot && !real.startsWith(`${realRoot}${path.sep}`)) {
            throw new InvalidModelPathError(
               `Invalid model path: it resolves outside the package.`,
            );
         }
         if (
            isUnderPublicDir(
               path.relative(realRoot, real).split(path.sep).join("/"),
            )
         ) {
            throw new InvalidModelPathError(
               `Invalid model path: it resolves into \`public/\`, which is served ` +
                  `as raw static files.`,
            );
         }
      }
      if (realExisting === undefined) {
         throw new InvalidModelPathError(
            `Invalid model path: it resolves outside the package.`,
         );
      }
      return missing;
   }

   /** Make the directories {@link _resolveModelFileDirLocked} found missing; returned deepest first, to take back. */
   private async _createModelFileDirsLocked(
      missing: readonly string[],
   ): Promise<string[]> {
      // Shallowest first to create; returned deepest first to remove.
      const created: string[] = [];
      try {
         for (const next of [...missing].reverse()) {
            await fs.promises.mkdir(next);
            created.unshift(next);
         }
      } catch (error) {
         await this._removeCreatedDirsLocked(created);
         throw error;
      }
      return created;
   }

   /** Take back directories a create made, deepest first; only empty ones go. */
   private async _removeCreatedDirsLocked(dirs: string[]): Promise<void> {
      for (const dir of dirs) {
         await fs.promises.rmdir(dir).catch(() => undefined);
      }
   }

   /**
    * Put text at a model path atomically (temp file renamed over the target),
    * so a reader or a crash sees the old text or the new. Caller holds the
    * lock; the directory exists.
    */
   private async _writeModelFileLocked(
      target: string,
      source: string,
   ): Promise<void> {
      const temporary = `${target}.${crypto.randomUUID()}.tmp`;
      try {
         await fs.promises.writeFile(temporary, source, "utf8");
         await fs.promises.rename(temporary, target);
      } catch (error) {
         await fs.promises.rm(temporary, { force: true });
         throw withFilesystemPath(error, target);
      }
   }

   /**
    * Write one model file and reload its package as one step that either
    * happens or does not.
    *
    * The precondition, write, reload, verification and any restore share one
    * hold of the package lock; as separate locked calls, a second writer could
    * land between write and reload (served under this caller's success) or
    * between a failed reload and the restore (which would revert THEIR write).
    *
    * `check(current, loaded)` refuses by throwing, so two racing saves cannot
    * both pass. `verify(reloaded)` refuses by throwing too; the previous text
    * is then restored (a new file removed), the package reloaded, and
    * {@link WriteRolledBackError} raised, even if that reload fails. If the
    * restore itself fails, {@link WriteRollbackFailedError}: the package may
    * serve the new text.
    *
    * The real path is resolved before the file is read, so nothing outside
    * the package is read through a link. Compile before calling: the lock is
    * not reentrant.
    */
   public async writeModelFileTransactional<T>(
      packageName: string,
      modelPath: string,
      source: string,
      check: (current: string | undefined, loaded: Package | undefined) => void,
      verify: (reloaded: Package) => Promise<T>,
   ): Promise<{ previous: string | undefined; verified: T }> {
      assertSafePackageName(packageName);
      assertSafeRelativeModelPath(modelPath);
      const pathProblem = reportWritePathProblem(modelPath);
      if (pathProblem) throw new InvalidModelPathError(pathProblem);
      return this.withPackageLock(packageName, async () => {
         // A published version takes no in-place write; checked under the
         // lock, so a first versioned publish cannot commit between the
         // caller's own check and the write.
         await this.assertNotVersionedLocked(
            packageName,
            this.resident(packageName),
         );
         const root = this.packageRoot(packageName);
         const target = safeJoinUnderRoot(root, modelPath);
         const missing = await this._resolveModelFileDirLocked(root, target);
         const previous = await this._readModelFileLocked(target);
         check(previous, this.resident(packageName));
         const createdDirs = await this._createModelFileDirsLocked(missing);
         try {
            await this._writeModelFileLocked(target, source);
         } catch (error) {
            // No reload to undo: only a new file and its directories.
            if (previous === undefined) {
               await fs.promises.rm(target, { force: true });
               await this._removeCreatedDirsLocked(createdDirs);
            }
            throw error;
         }
         try {
            const reloaded = await this._loadOrGetPackageLocked(
               packageName,
               true,
            );
            return { previous, verified: await verify(reloaded) };
         } catch (error) {
            try {
               if (previous !== undefined)
                  await this._writeModelFileLocked(target, previous);
               else {
                  await fs.promises.rm(target, { force: true });
                  await this._removeCreatedDirsLocked(createdDirs);
               }
            } catch (restoreError) {
               // The only log line for this write; callers leave it to here.
               logger.error("Report write rollback failed", {
                  packageName,
                  model: modelPath,
                  error: errMessage(error),
                  restoreError: errMessage(restoreError),
               });
               throw new WriteRollbackFailedError(
                  `The package did not reload with the new \`${modelPath}\`, ` +
                     `and putting the previous text back failed too, so the ` +
                     `package may be serving the new text or none. Reload the ` +
                     `package, and check \`${modelPath}\`.`,
                  { cause: restoreError },
               );
            }
            // The previous text is on disk, so this is a rollback even if the
            // reload fails.
            let reloadError: unknown;
            try {
               await this._loadOrGetPackageLocked(packageName, true);
            } catch (e) {
               reloadError = e;
            }
            logger.warn("Report write rolled back", {
               packageName,
               model: modelPath,
               error: errMessage(error),
               ...(reloadError === undefined
                  ? {}
                  : { reloadError: errMessage(reloadError) }),
            });
            // A reload that ran out of time answers as one (504), saying the
            // write was undone: the timed-out load committed nothing, so the
            // package serves what it served before the write.
            if (error instanceof PackageLoadTimeoutError) {
               throw new PackageLoadTimeoutError(
                  error.packageName,
                  error.phase,
                  error.setting,
                  error.limitMs,
                  undefined,
                  `the write was rolled back: ` +
                     (previous === undefined
                        ? `the new \`${modelPath}\` was removed, and the package keeps serving what it served before`
                        : `\`${modelPath}\` has its previous text again, and the previous report keeps serving`) +
                     (reloadError === undefined
                        ? ""
                        : ` (the package did not reload the restored text, and may need a reload)`),
               );
            }
            // Only a refusal worded for the caller is echoed; anything else can carry a server path.
            const reason =
               error instanceof WriteVerifyError ? error.message : undefined;
            throw new WriteRolledBackError(
               `The package did not reload with the new \`${modelPath}\`` +
                  `${reason ? ` (${reason})` : ""}, so the previous text was ` +
                  (reloadError === undefined
                     ? `put back and nothing changed.`
                     : `put back, but the package did not reload it and may ` +
                       `need a reload.`),
               { cause: error },
            );
         }
      });
   }

   private allocateStagingPath(packageName: string): string {
      return safeJoinUnderRoot(
         this.environmentPath,
         STAGING_DIR_NAME,
         `${packageName}-${crypto.randomUUID()}`,
      );
   }

   private allocateRetiredPath(packageName: string): string {
      return safeJoinUnderRoot(
         this.environmentPath,
         RETIRED_DIR_NAME,
         `${packageName}-${crypto.randomUUID()}`,
      );
   }

   /**
    * Best-effort sweep of `.staging/`, `.retired/` and a configured download's `.temp_*` left by a previous run.
    * Safe at startup only: `installPackage`, `deletePackage`, a dry run and the
    * version store write there while serving, so a sweep while serving would
    * delete a tree mid-load.
    * Static so the path derives from the validated argument rather than
    * `this`, whose fields CodeQL's path-injection query treats as tainted.
    */
   public static async sweepStaleInstallDirs(
      environmentPath: string,
   ): Promise<void> {
      assertSafeEnvironmentPath(environmentPath);
      await Environment.finishInterruptedRestores(environmentPath);
      for (const dirName of [STAGING_DIR_NAME, RETIRED_DIR_NAME]) {
         const dir = safeJoinUnderRoot(environmentPath, dirName);
         // Sanitizer barriers in the shape CodeQL's `js/path-injection`
         // query recognises.
         if (dir.indexOf("..") !== -1) continue;
         if (path.basename(dir) !== dirName) continue;
         try {
            // A deleted DuckDB file's move that could not be finished keeps
            // its entry, the only record that the file at its path is the
            // deleted database (resumePendingDuckDBMoves).
            // And `.staging/.placing/`, the markers of placements not yet
            // settled: each goes only once the version store's cleanup has
            // removed its folder or found its row, so a boot cut before that
            // leaves the next boot what tells such a placement from a lost
            // row (#2345).
            // A package delete's intent, and the `.retired/` entry it names,
            // stay too until the boot settles them (settlePackageDeletes).
            const kept =
               dirName === RETIRED_DIR_NAME
                  ? [
                       ...(await Environment.pendingDuckDBMoveEntries(dir)),
                       ...(await Environment.keptByPackageDeletes(
                          environmentPath,
                       )),
                    ]
                  : [
                       path.basename(PENDING_PLACEMENTS_DIR),
                       path.basename(PACKAGE_DELETES_DIR),
                    ];
            if (kept.length === 0) {
               await fs.promises.rm(dir, { recursive: true, force: true });
               continue;
            }
            const entries = await fs.promises.readdir(dir).catch((error) => {
               if ((error as NodeJS.ErrnoException).code === "ENOENT") {
                  return [] as string[];
               }
               throw error;
            });
            for (const entry of entries) {
               if (kept.includes(entry)) continue;
               await fs.promises.rm(safeJoinUnderRoot(dir, entry), {
                  recursive: true,
                  force: true,
               });
            }
            // Gone too when nothing was kept in it.
            await fs.promises.rmdir(dir).catch(() => {});
         } catch (err) {
            logger.warn(`Failed to sweep stale ${dirName} dir at ${dir}`, {
               error: err,
            });
         }
      }
      const leftovers = await fs.promises
         .readdir(environmentPath)
         .catch(() => [] as string[]);
      for (const name of leftovers.filter((n) =>
         CONFIGURED_DOWNLOAD_NAME.test(n),
      )) {
         await fs.promises
            .rm(safeJoinUnderRoot(environmentPath, name), {
               recursive: true,
               force: true,
            })
            .catch((err: unknown) => {
               logger.warn(`Failed to sweep stale ${name} at startup`, {
                  error: err,
               });
            });
      }
   }

   /**
    * The package deletes under way in `environmentPath`: each package's
    * intent, with the `.retired/` entry it names.
    */
   public static async readPackageDeletes(
      environmentPath: string,
   ): Promise<Map<string, string | null>> {
      assertSafeEnvironmentPath(environmentPath);
      const root = safeJoinUnderRoot(environmentPath, PACKAGE_DELETES_DIR);
      const deletes = new Map<string, string | null>();
      for (const packageName of await fs.promises
         .readdir(root)
         .catch(() => [] as string[])) {
         // A write in flight (writeFileDurably's temporary file).
         if (packageName.startsWith(".")) continue;
         const entry = await fs.promises
            .readFile(safeJoinUnderRoot(root, packageName), "utf8")
            .then((text) => text.trim())
            .catch(() => "");
         // Exactly `<pkg>-<uuid>`, or the intent says nothing it can be
         // trusted on (null): see retiredEntriesOf.
         deletes.set(
            packageName,
            isRetiredEntryOf(packageName, entry) ? entry : null,
         );
      }
      return deletes;
   }

   /** Every `.retired/` entry an unsettled package delete accounts for. */
   private static async keptByPackageDeletes(
      environmentPath: string,
   ): Promise<string[]> {
      const kept: string[] = [];
      for (const [packageName, entry] of await Environment.readPackageDeletes(
         environmentPath,
      )) {
         kept.push(
            ...(await Environment.retiredEntriesOf(
               environmentPath,
               packageName,
               entry,
            )),
         );
      }
      return kept;
   }

   /**
    * The `.retired/` entries a package delete's intent accounts for: the one
    * it names, or, for an intent that names none it can be trusted on (torn,
    * or never flushed), every `<pkg>-<uuid>` entry of its package.
    */
   public static async retiredEntriesOf(
      environmentPath: string,
      packageName: string,
      entry: string | null,
   ): Promise<string[]> {
      if (entry !== null) return [entry];
      const retiredRoot = safeJoinUnderRoot(environmentPath, RETIRED_DIR_NAME);
      return (
         await fs.promises.readdir(retiredRoot).catch(() => [] as string[])
      ).filter((name) => isRetiredEntryOf(packageName, name));
   }

   /**
    * At boot, before {@link sweepStaleInstallDirs}: settle each package
    * delete a process stopped part way (#2345). One whose package still has
    * rows did not commit: its folder is put back at `<pkg>/`, unless
    * something is there already, when both are kept. One whose rows are gone
    * committed: its folder is removed. Each intent settled goes.
    */
   public static async settlePackageDeletes(
      environmentPath: string,
      packagesWithRows: ReadonlySet<string>,
   ): Promise<void> {
      assertSafeEnvironmentPath(environmentPath);
      const retiredRoot = safeJoinUnderRoot(environmentPath, RETIRED_DIR_NAME);
      for (const [packageName, entry] of await Environment.readPackageDeletes(
         environmentPath,
      )) {
         try {
            assertSafePackageName(packageName);
            if (entry === null) {
               // Which tree it set aside is unknown: kept while the rows
               // remain (the boot's recovery check refuses that), and every
               // tree of the package removed once they are gone.
               if (packagesWithRows.has(packageName)) {
                  logger.error(
                     "A package delete's intent cannot be read while its rows remain; it and its folders are kept",
                     { packageName },
                  );
                  continue;
               }
               for (const name of await Environment.retiredEntriesOf(
                  environmentPath,
                  packageName,
                  null,
               )) {
                  await fs.promises.rm(safeJoinUnderRoot(retiredRoot, name), {
                     recursive: true,
                     force: true,
                  });
               }
               await Environment.clearPackageDelete(
                  environmentPath,
                  packageName,
               );
               continue;
            }
            const from = await Environment.deletedTree(retiredRoot, entry);
            if (packagesWithRows.has(packageName)) {
               if (from) {
                  const to = safeJoinUnderRoot(environmentPath, packageName);
                  if (await pathExists(to)) {
                     logger.error(
                        "A package delete that did not finish left its folder aside, and another stands in its place; both are kept",
                        { packageName, retired: from },
                     );
                     continue;
                  }
                  await fs.promises.rename(from, to);
                  logger.warn(
                     "Put back a package directory whose delete did not finish",
                     { packageName },
                  );
               }
            } else if (from) {
               await fs.promises.rm(from, { recursive: true, force: true });
            }
            await Environment.clearPackageDelete(environmentPath, packageName);
         } catch (err) {
            logger.error("Could not settle a package delete", {
               packageName,
               error: err,
            });
         }
      }
   }

   /** The `.retired/` entry a package delete's intent names, or null when it is not there. */
   private static async deletedTree(
      retiredRoot: string,
      entry: string,
   ): Promise<string | null> {
      const tree = safeJoinUnderRoot(retiredRoot, entry);
      return (await pathExists(tree)) ? tree : null;
   }

   /**
    * Record a package delete's intent (see PACKAGE_DELETES_DIR), naming the
    * `.retired/` entry its folder goes to. Written whole or not at all: a
    * temporary file renamed into place.
    */
   private async writePackageDelete(
      packageName: string,
      retiredEntry: string,
   ): Promise<void> {
      const root = safeJoinUnderRoot(this.environmentPath, PACKAGE_DELETES_DIR);
      await fs.promises.mkdir(root, { recursive: true });
      // The folders themselves, then the intent: all on disk before the
      // folder goes aside and the rows' delete runs.
      await syncDirectory(this.environmentPath);
      await syncDirectory(path.dirname(root));
      await writeFileDurably(
         safeJoinUnderRoot(root, packageName),
         retiredEntry,
      );
   }

   /**
    * A package delete's rows' delete committed, or its folder is back: its
    * intent goes. A failure is logged; the boot settles what is left.
    */
   private async settledPackageDelete(packageName: string): Promise<void> {
      await Environment.clearPackageDelete(
         this.environmentPath,
         packageName,
      ).catch((error: unknown) =>
         logger.warn("Could not remove a settled package delete's intent", {
            packageName,
            code: errorCodeOf(error),
         }),
      );
   }

   /**
    * Write a package delete's intent, then move the package's folder aside
    * (retirePackageDirectory). Null, with the intent gone, when there was
    * nothing to move.
    */
   private async retirePackageForDelete(
      packageName: string,
   ): Promise<string | null> {
      const retiredPath = this.allocateRetiredPath(packageName);
      await this.writePackageDelete(packageName, path.basename(retiredPath));
      const retired = await this.retirePackageDirectory(
         packageName,
         retiredPath,
      );
      if (!retired) await this.settledPackageDelete(packageName);
      return retired;
   }

   private static async clearPackageDelete(
      environmentPath: string,
      packageName: string,
   ): Promise<void> {
      const root = safeJoinUnderRoot(environmentPath, PACKAGE_DELETES_DIR);
      await fs.promises.rm(safeJoinUnderRoot(root, packageName), {
         force: true,
      });
      await fs.promises.rmdir(root).catch(() => {});
   }

   /** The `.retired/` entries that still record a deleted DuckDB file's move. */
   private static async pendingDuckDBMoveEntries(
      retiredRoot: string,
   ): Promise<string[]> {
      const entries = await fs.promises
         .readdir(retiredRoot)
         .catch(() => [] as string[]);
      const pending: string[] = [];
      for (const entry of entries) {
         const marker = safeJoinUnderRoot(
            retiredRoot,
            entry,
            PENDING_DUCKDB_MOVE,
         );
         if (
            await fs.promises
               .access(marker)
               .then(() => true)
               .catch(() => false)
         ) {
            pending.push(entry);
         }
      }
      return pending;
   }

   /**
    * Finish each deleted DuckDB file's move a previous run recorded and did
    * not finish (an open file cannot be renamed on Windows, and the process
    * stopped before the path was opened again): the files move into their
    * `.retired/` entry, which the sweep then removes. A move that fails here
    * too is registered with the instance sharing, so an open of the path
    * runs it first, or is refused, and never opens the deleted database.
    */
   private static async resumePendingDuckDBMoves(
      environmentPath: string,
   ): Promise<void> {
      const retiredRoot = safeJoinUnderRoot(environmentPath, RETIRED_DIR_NAME);
      for (const entry of await Environment.pendingDuckDBMoveEntries(
         retiredRoot,
      )) {
         const entryPath = safeJoinUnderRoot(retiredRoot, entry);
         let files: string[];
         try {
            files = parsePendingDuckDBMove(
               await fs.promises.readFile(
                  safeJoinUnderRoot(entryPath, PENDING_DUCKDB_MOVE),
                  "utf-8",
               ),
            );
         } catch (error) {
            logger.warn("Could not read a pending DuckDB file move", {
               entry,
               error,
            });
            continue;
         }
         const move = () =>
            moveDeletedDuckDBFiles(environmentPath, entryPath, files);
         try {
            await move();
         } catch (error) {
            logger.warn(
               "Could not finish moving a deleted connection's DuckDB file aside; it moves before its path is next opened",
               { entry, error },
            );
            // One move at a time, and none after one succeeds: a second,
            // racing the open the first let through (two connection
            // generations opening the path), would move the new database
            // aside. As retireDuckDBConnectionFile does.
            let moving: Promise<void> | undefined;
            await retireDuckDBFile(
               safeJoinUnderRoot(environmentPath, files[0]!),
               () =>
                  (moving ??= (async () => {
                     await move();
                     await fs.promises
                        .rm(entryPath, { recursive: true, force: true })
                        .catch(() => {});
                  })().catch((error: unknown) => {
                     moving = undefined;
                     throw error;
                  })),
            );
         }
      }
   }

   /**
    * Finish each install rollback a previous run stopped mid-way: the tree
    * in a `.restoring/<uuid>/` entry is its package's tree, so it goes back
    * to the canonical path, and whatever stands there (the rolled-back
    * install's tree) is moved aside to `.staging/`, which the sweep removes.
    * An entry whose tree is gone (the crash came before it was moved in, or
    * after it landed) is removed. One that cannot be finished is kept, with
    * the canonical tree put back where it stood, for the next boot: the
    * sweep never removes `.restoring/`.
    */
   private static async finishInterruptedRestores(
      environmentPath: string,
   ): Promise<void> {
      const restoringRoot = safeJoinUnderRoot(
         environmentPath,
         RESTORING_DIR_NAME,
      );
      const entries = await fs.promises
         .readdir(restoringRoot)
         .catch(() => [] as string[]);
      for (const entry of entries) {
         let packageName: string | undefined;
         try {
            const entryPath = safeJoinUnderRoot(restoringRoot, entry);
            const tree = safeJoinUnderRoot(entryPath, RESTORING_TREE_DIR);
            // Only a tree that is certainly not there: any other failure to
            // read it keeps the entry.
            const hasTree = await fs.promises.stat(tree).then(
               () => true,
               (error: unknown) => {
                  if (errorCodeOf(error) === "ENOENT") return false;
                  throw error;
               },
            );
            const committed = await fs.promises
               .stat(safeJoinUnderRoot(entryPath, RESTORING_COMMITTED_FILE))
               .then(
                  () => true,
                  () => false,
               );
            if (!hasTree || committed) {
               await fs.promises.rm(entryPath, {
                  recursive: true,
                  force: true,
               });
               continue;
            }
            packageName = (
               await fs.promises.readFile(
                  safeJoinUnderRoot(entryPath, RESTORING_PACKAGE_FILE),
                  "utf-8",
               )
            ).trim();
            const canonical = safeJoinUnderRoot(environmentPath, packageName);
            if (
               !packageName ||
               path.dirname(canonical) !== path.resolve(environmentPath)
            ) {
               throw new Error(
                  `not a package name: ${JSON.stringify(packageName)}`,
               );
            }
            const aside = safeJoinUnderRoot(
               environmentPath,
               STAGING_DIR_NAME,
               crypto.randomUUID(),
            );
            await fs.promises.mkdir(path.dirname(aside), { recursive: true });
            let movedAside = true;
            await fs.promises.rename(canonical, aside).catch((error) => {
               if (errorCodeOf(error) !== "ENOENT") throw error;
               movedAside = false;
            });
            try {
               await fs.promises.rename(tree, canonical);
            } catch (error) {
               if (movedAside) {
                  await fs.promises.rename(aside, canonical).catch(() => {});
               }
               throw error;
            }
            await fs.promises.rm(entryPath, { recursive: true, force: true });
            logger.warn(
               "Finished restoring a package tree an interrupted install rollback left aside",
               { environmentPath, packageName },
            );
         } catch (error) {
            logger.error(
               "Could not finish restoring a package tree an interrupted install rollback left aside; kept for the next boot",
               {
                  environmentPath,
                  entry,
                  packageName,
                  error: errMessage(error),
               },
            );
         }
      }
   }

   /**
    * Remove every `.restoring/` entry that names `packageName`: called under
    * its lock once an install commits a tree, or the package is deleted, so
    * a restore an earlier boot could not finish never replaces the newer
    * tree. Best-effort: an entry it cannot read or remove is logged.
    */
   private async discardPendingRestores(packageName: string): Promise<void> {
      const restoringRoot = safeJoinUnderRoot(
         this.environmentPath,
         RESTORING_DIR_NAME,
      );
      const entries = await fs.promises
         .readdir(restoringRoot)
         .catch(() => [] as string[]);
      for (const entry of entries) {
         try {
            const entryPath = safeJoinUnderRoot(restoringRoot, entry);
            const named = await fs.promises
               .readFile(
                  safeJoinUnderRoot(entryPath, RESTORING_PACKAGE_FILE),
                  "utf-8",
               )
               .catch(() => undefined);
            if (named?.trim() !== packageName) continue;
            await fs.promises.rm(entryPath, { recursive: true, force: true });
            logger.warn(
               "Dropped an unfinished restore of a package that has since been replaced or deleted",
               { environmentName: this.environmentName, packageName, entry },
            );
         } catch (error) {
            logger.warn("Could not drop an unfinished package restore", {
               environmentName: this.environmentName,
               packageName,
               entry,
               error: errMessage(error),
            });
         }
      }
   }

   /**
    * Attach (or detach with `null`) the process-wide memory governor that
    * gates new package allocations.
    */
   public setMemoryGovernor(governor: PackageMemoryGovernor | null): void {
      this.memoryGovernor = governor;
   }

   /**
    * Package loads running in this process, in every environment, including
    * one whose environment was deleted while it ran (its download is not
    * cancelled): what the memory governor's stuck rule reads.
    */
   public static packageLoadsRunning(): number {
      return Environment.loadsRunning;
   }

   private static loadsRunning = 0;

   /**
    * Attach (or detach with `null`) the write of a package's row, awaited
    * after a request adds or changes that package; boot, install and reload
    * never run it.
    */
   public setPackageRowHook(
      hook: ((packageName: string) => Promise<void>) | null,
   ): void {
      this.packageRowHook = hook;
   }

   /**
    * Attach (or detach with `null`) a callback run each time a package enters
    * the package map (boot, add, install, reload). It must only schedule work.
    */
   public setPackageLoadedHook(hook: ((pkg: Package) => void) | null): void {
      this.packageLoadedHook = hook;
   }

   /**
    * Called straight after each `this.packages.set`. A throwing hook is
    * logged and swallowed: an observer must never fail the load.
    */
   private notifyPackageLoaded(pkg: Package): void {
      try {
         this.packageLoadedHook?.(pkg);
      } catch (error) {
         logger.warn("Package-loaded hook failed", {
            environmentName: this.environmentName,
            packageName: pkg.getPackageName(),
            error: errMessage(error),
         });
      }
   }

   /** See {@link runStateResolver}. */
   public setRunStateResolver(
      resolver: (packageName: string) => Promise<boolean>,
   ): void {
      this.runStateResolver = resolver;
   }

   /** See {@link keptTablesResolver}. */
   public setKeptTablesResolver(
      resolver: (
         packageName: string,
         reader: ServingReader,
      ) => Promise<readonly KeptTable[]>,
   ): void {
      this.keptTablesResolver = resolver;
   }

   /** See {@link runStoreBindingResolver}. */
   public setRunStoreBindingResolver(
      resolver: (
         packageName: string,
         reader: ServingReader,
      ) => Promise<Record<string, ManifestEntry>>,
   ): void {
      this.runStoreBindingResolver = resolver;
   }

   /**
    * Let unversioned packages restore their serve bindings from the local
    * store on load, as versions always do. Called for an environment reloaded
    * from the database at startup, the one place the restore ran before
    * versions existed (see {@link restoreUnversionedFromLocalStore}).
    */
   public restoreUnversionedBindingsFromLocalStore(restore = true): void {
      this.restoreUnversionedFromLocalStore = restore;
   }

   /**
    * Attach (or detach with `null`) the callback run when a version is
    * archived, which reclaims the tables that version alone owns. It must
    * only schedule work, and must not throw.
    */
   public setVersionArchivedHook(
      hook: ((packageName: string, versionId: string) => void) | null,
   ): void {
      this.versionArchivedHook = hook;
   }

   /**
    * Attach (or detach with `null`) the callback run before a package is
    * deleted or unloaded, which aborts its running builds: the abort lands
    * before it returns, and the promise resolves once they have settled.
    */
   public setPackageRetiringHook(
      hook: ((packageName: string) => Promise<void>) | null,
   ): void {
      this.packageRetiringHook = hook;
   }

   /**
    * Attach (or detach with `null`) the callback run once `latest` moves:
    * the store's listeners, which stop the builds of the package's shared
    * tables for every other version and re-arm the scheduler. A signal: it
    * must not wait for runs to settle, nor throw.
    */
   public setLatestMovedHook(
      hook: ((packageName: string, versionId: string) => Promise<void>) | null,
   ): void {
      this.latestMovedHook = hook;
   }

   /**
    * Attach (or detach with `null`) the callback a package delete runs
    * before it removes anything: it drops the tables the package's
    * auto-runs built, and throws, failing the delete with the package
    * intact, when any is left.
    */
   public setPackageReclaimHook(
      hook: ((packageName: string) => Promise<void>) | null,
   ): void {
      this.packageReclaimHook = hook;
   }

   /**
    * Abort `packageName`'s running builds. Waited on, outside the package
    * lock (a run takes it to compile), when `settle` is set; a run the
    * waited abort missed, started before the lock was taken, is aborted
    * again under it, unwaited.
    */
   private async abortPackageRuns(
      packageName: string,
      settle: boolean,
   ): Promise<void> {
      const settled = this.packageRetiringHook?.(packageName);
      if (!settled) return;
      const logged = settled.catch((error) => {
         logger.warn("Could not stop a retiring package's builds", {
            environmentName: this.environmentName,
            packageName,
            error,
         });
      });
      if (settle) await logged;
   }

   /**
    * Attach (or detach with `null`) the callback run once a version is
    * deleted, which stops its builds and reclaims the tables that version
    * alone owns. It must only schedule work, and must not throw.
    */
   public setVersionDeletedHook(
      hook: ((packageName: string, versionId: string) => void) | null,
   ): void {
      this.versionDeletedHook = hook;
   }

   /**
    * Set the callback an unarchive runs before it puts a version back in
    * service, which re-checks the storage-destination tables its kept runs
    * name. It must not throw.
    */
   public setVersionUnarchivedHook(
      hook: ((packageName: string, versionId: string) => Promise<void>) | null,
   ): void {
      this.versionUnarchivedHook = hook;
   }

   /**
    * Set the callback a publish runs before it creates a version's row,
    * which reclaims what a deleted version of the same id still owes when
    * the delete's background cleanup has not run yet. It must not throw.
    */
   public setOwedReclaimHook(
      hook: ((packageName: string, versionId: string) => Promise<void>) | null,
   ): void {
      this.owedReclaimHook = hook;
   }

   /**
    * Resolves once no materialization of the version is running: at once
    * when none is, else when the last one settles.
    */
   public versionBuildsSettled(
      packageName: string,
      versionId: string,
   ): Promise<void> {
      if (!this.isVersionBuilding(packageName, versionId)) {
         return Promise.resolve();
      }
      const builds = this.stateSlot(packageName, versionId).builds;
      return new Promise((resolve) => builds.waiters.push(resolve));
   }

   /**
    * Record that a materialization of an unversioned package is running,
    * until the returned release is called: a copy a reload or reinstall
    * replaces meanwhile is the one the build runs through, so its
    * connections are released once the build settles, not on the drain
    * timer while it still builds (see retireReplacedUnversionedCopy).
    */
   public registerUnversionedBuild(packageName: string): () => void {
      this.unversionedBuilds.set(
         packageName,
         (this.unversionedBuilds.get(packageName) ?? 0) + 1,
      );
      let released = false;
      return () => {
         if (released) return;
         released = true;
         const left = (this.unversionedBuilds.get(packageName) ?? 1) - 1;
         if (left > 0) {
            this.unversionedBuilds.set(packageName, left);
            return;
         }
         this.unversionedBuilds.delete(packageName);
         const held = this.pendingUnversionedReleases.get(packageName) ?? [];
         this.pendingUnversionedReleases.delete(packageName);
         for (const copy of held) {
            this.retireConnectionGeneration(`package ${packageName}`, () =>
               copy.releaseConnections(),
            );
         }
      };
   }

   /** Unversioned packages with a materialization running, and how many. */
   private readonly unversionedBuilds = new Map<string, number>();
   /** Replaced unversioned copies held for a build still running (registerUnversionedBuild). */
   private readonly pendingUnversionedReleases = new Map<string, Package[]>();

   /**
    * Release `copy`, an unversioned package's copy a reload or reinstall
    * replaced: drained now, unless a build of the package is running, which
    * may build through it; then once the build settles.
    */
   private retireReplacedUnversionedCopy(
      packageName: string,
      copy: Package,
   ): void {
      if (!this.unversionedBuilds.has(packageName)) {
         this.retireConnectionGeneration(`package ${packageName}`, () =>
            copy.releaseConnections(),
         );
         return;
      }
      const held = this.pendingUnversionedReleases.get(packageName) ?? [];
      held.push(copy);
      this.pendingUnversionedReleases.set(packageName, held);
   }

   /**
    * Record that a materialization of a version is running, until the
    * returned release is called. Called holding the version's lock, so an
    * archive (which takes the same lock) either refuses because the build is
    * running, or commits before the build starts and the build is refused.
    */
   public registerVersionBuild(
      packageName: string,
      versionId: string,
   ): () => void {
      const slot = this.stateSlot(packageName, versionId);
      slot.builds.inFlight++;
      let released = false;
      return () => {
         if (released) return;
         released = true;
         if (--slot.builds.inFlight > 0) return;
         slot.builds.inFlight = 0;
         // Copies taken out of service while the build ran (see
         // takeOutOfService): the build is done with them now.
         const retired = slot.copies.retired.splice(0);
         for (const copy of retired) {
            this.retireConnectionGeneration(
               `package ${packageName} version ${versionId}`,
               () => copy.releaseConnections(),
            );
         }
         // A reclaim of a deleted version waits for its builds to settle.
         for (const resolve of slot.builds.waiters.splice(0)) resolve();
         this.settleSlots(packageName);
      };
   }

   /** A loaded version, without loading it. */
   public peekVersion(
      packageName: string,
      versionId: string,
   ): Package | undefined {
      return this.versionService?.cache.peek(packageName, versionId);
   }

   /** The versions of a package loaded now. */
   public getLoadedVersionIds(packageName: string): string[] {
      return this.versionService?.cache.loadedVersionsOf(packageName) ?? [];
   }

   /**
    * Run `fn` on a loaded version, holding that version's lock, so it never
    * overlaps a manifest rebind or an archive of it. A version that is not
    * loaded is skipped (undefined): it binds from the store when it loads.
    */
   private async withLoadedVersion<T>(
      packageName: string,
      versionId: string,
      what: string,
      fn: (pkg: Package) => Promise<T>,
   ): Promise<T | undefined> {
      const versions = this.versionService;
      if (!versions) return undefined;
      // A rebind of the copy served is a write of the version.
      return versions.withVersionLockForWrite(
         packageName,
         versionId,
         async () => {
            const pkg = versions.cache.peek(packageName, versionId);
            if (!pkg) {
               logger.debug(`Cannot ${what}: the version is not loaded`, {
                  packageName,
                  versionId,
               });
               return undefined;
            }
            return fn(pkg);
         },
      );
   }

   /**
    * Re-establish a package's serve routing from its latest persisted
    * materialization when it (re)loads. Serve bindings live in memory, so
    * without this a restart serves materialized sources live until the next
    * build. Best-effort: a lookup failure leaves the package serving live.
    *
    * The manifest's entries split ({@link splitManifestEntries}) into a
    * stored table's, each in its source's own connection, and an extract's,
    * in a storage destination; both bind through
    * {@link BindingLifecycle.bindCompiled}.
    *
    * Skipped when the package has a `manifestLocation`: the host's manifest is
    * then authoritative, and this rebind (which runs after
    * {@link bindManifestIfConfigured}) would overwrite it with a possibly
    * staler local generation. Skipped too for a version a host owns with no
    * manifest bound ({@link isHostOwned}): the host cleared it to serve live.
    *
    * An unversioned package that does not restore from the store, reloaded
    * over `replaces`, binds what `replaces` bound instead
    * ({@link rebindFromReplaced}).
    */
   private async rebindServeBindingsFromLocalStore(
      pkg: Package,
      replaces?: Package,
   ): Promise<void> {
      if (this.keptTablesResolver) {
         await this.keptTablesResolver(
            pkg.getPackageName(),
            servingReaderOf(pkg),
         )
            .then((kept) => pkg.setKeptTables(kept))
            .catch((err) =>
               logger.warn("Failed to read the tables kept after a rename", {
                  packageName: pkg.getPackageName(),
                  error: errMessage(err),
               }),
            );
      }
      const site = "rebindServeBindingsFromLocalStore";
      const skip = this.bindingCoordinator.skip(pkg, site);
      // Simulation binds no run-store table: an earlier local run's tables
      // would serve beside the simulated ones. It binds a watched package's
      // simulated build instead; every other package serves live.
      if (skip === "simulation") {
         if (await this.simulates(pkg)) await this.bindSimulation(pkg);
         return;
      }
      if (!this.runStoreBindingResolver) return;
      if (
         pkg.getVersionId() === undefined &&
         !this.restoreUnversionedFromLocalStore
      ) {
         if (replaces) await this.rebindFromReplaced(pkg, replaces);
         return;
      }
      if (skip !== undefined) return;
      const packageName = pkg.getPackageName();
      try {
         const rawEntries = await this.runStoreBindingResolver(
            packageName,
            servingReaderOf(pkg),
         );
         const { tableNameManifest, extractEntries, signature } =
            this.splitStoreEntries(pkg, rawEntries);
         if (pkg.getVersionId() !== undefined) {
            this.setStoreBindingRead(pkg, signature);
         }
         if (Object.keys(rawEntries).length === 0) return;
         await this.bindingCoordinator.apply(
            pkg,
            site,
            BindingSources.split("run_store", {
               tableNameManifest,
               extractEntries,
            }),
         );
      } catch (err) {
         logger.warn(
            "Failed to rebind serve bindings from local store on load",
            {
               packageName,
               error: errMessage(err),
            },
         );
      }
   }

   /**
    * Bind a reloaded unversioned package to what the copy it replaces bound:
    * its stored tables and its extracts' generations. Without it a reload
    * (watch mode's, or `?reload=true`) takes every extract offline and sends
    * every stored source live until the next build. Each entry is judged
    * again against the new load: a stored table against its plan, an
    * extract generation against the address it computes now, so an edit
    * that moved either leaves that one unbound. Skipped for a package bound
    * to a host manifest (bindManifestIfConfigured bound it). Best-effort: a
    * failure leaves the package serving as its load left it.
    */
   private async rebindFromReplaced(
      pkg: Package,
      replaces: Package,
   ): Promise<void> {
      const site = "rebindFromReplaced";
      if (this.bindingCoordinator.skip(pkg, site)) return;
      try {
         await this.bindingCoordinator.apply(
            pkg,
            site,
            BindingSources.replaced(replaces),
         );
      } catch (err) {
         logger.warn("Failed to rebind a reloaded package's serve bindings", {
            packageName: pkg.getPackageName(),
            error: errMessage(err),
         });
      }
   }

   /**
    * Whether simulated materialization serves `pkg`: an unversioned package
    * watch mode mounts in place. A published version plans and serves as
    * it does without simulation (live, since nothing binds under it).
    */
   private async simulates(pkg: Package): Promise<boolean> {
      // A package with a `manifestLocation` serves live under simulation,
      // as its `simulation-manifest-bound` warning says.
      return (
         pkg.getVersionId() === undefined &&
         this.bindingCoordinator.skip(pkg, "simulateAndBind") === undefined &&
         this.isLive(pkg.getPackageName())
      );
   }

   /** Forget what simulation read of `packageName`'s tables: an explicit reload's. */
   private clearSimulationCache(packageName: string): void {
      this.simulationCaches.get(packageName)?.clear();
   }

   /**
    * Simulate `pkg`'s build and bind what it predicts, as a run's commit
    * would bind its manifest: the database entries recompile the models
    * over them, the `storage=` entries replace the storage bindings, and
    * every read of their columns answers the prediction
    * (`PackageMaterialization.applySimulation`). Nothing is written. A
    * simulation that fails leaves the package serving live, still
    * `simulated`. Caller holds the package lock.
    *
    * Records no metric: the build, its reads, the plan it derives, and the
    * bind and recompile over its predicted tables run under
    * {@link withoutMetrics}, so a dashboard of builds, refusals, binds and
    * served-copy outcomes never counts a table that does not exist.
    */
   private async bindSimulation(pkg: Package): Promise<void> {
      const finished: { report?: SimulationReport } = {};
      try {
         await withoutMetrics(() => this.simulateAndBind(pkg, finished));
      } finally {
         // The simulation's own report, the one count that measures the
         // simulation itself: recorded once its unmetered scope has ended.
         if (finished.report) reportSimulationFinished(finished.report);
      }
   }

   /**
    * {@link bindSimulation}'s work; it records no metric only under that
    * wrapper. What its build read goes to `finished`, for the wrapper to
    * report outside it.
    */
   private async simulateAndBind(
      pkg: Package,
      finished: { report?: SimulationReport },
   ): Promise<void> {
      const packageName = pkg.getPackageName();
      const mz = pkg.materialization();
      let cache = this.simulationCaches.get(packageName);
      if (!cache) {
         cache = new SimulationCache();
         this.simulationCaches.set(packageName, cache);
      }
      try {
         const simulatedAt = Date.now();
         const build = await simulateBuild({
            pkg,
            environmentName: this.environmentName,
            packageName,
            packagePath: pkg.getPackagePath(),
            cache,
         });
         finished.report = {
            environmentName: this.environmentName,
            packageName,
            tables: build.tables.size,
            reads: build.reads,
            durationMs: Date.now() - simulatedAt,
         };
         for (const n of build.notes) {
            logger.info(simulationNoteMessage(n), {
               environmentName: this.environmentName,
               packageName,
               sourceName: n.sourceName,
               step: n.step,
               code: n.code,
               ...(n.upstreamName ? { upstreamName: n.upstreamName } : {}),
            });
         }
         mz.applySimulation(build);
         const { tableNameManifest, extractEntries } = splitManifestEntries(
            build.entries,
            `simulated build (package ${packageName})`,
            { quiet: true },
         );
         await this.bindingCoordinator.apply(
            pkg,
            "simulateAndBind",
            BindingSources.split("simulated", {
               tableNameManifest,
               extractEntries,
            }),
         );
         logger.info(
            "Simulated materialization bound a package's predicted tables",
            {
               environmentName: this.environmentName,
               packageName,
               databaseTableCount: Object.keys(tableNameManifest).length,
               storageTableCount: Object.keys(extractEntries).length,
            },
         );
      } catch (err) {
         mz.markSimulated();
         logger.warn(
            "Simulated materialization could not simulate a package's build; it serves live",
            {
               environmentName: this.environmentName,
               packageName,
               code: errorCodeOf(err),
            },
         );
      }
   }

   /**
    * Choke point for every path that allocates a new package into the map
    * (cache-miss load, reload, add): 503 under memory back-pressure.
    * `allowAdmission` is an opt-out for a caller that cannot tolerate 503s;
    * none sets it today.
    */
   private assertCanAdmitNewPackage(
      packageName: string,
      reason: string,
      allowAdmission: boolean,
   ): void {
      if (allowAdmission) return;
      if (!this.memoryGovernor?.isBackpressured()) return;
      // Counted before throwing, since callers may swallow the error.
      getPackageAdmissionRejectionsCounter().add(1, {
         environment: this.environmentName,
         reason,
      });
      throw new PackageAdmissionRefusedError(
         `Publisher is under memory pressure and cannot ${reason} (package "${packageName}", environment "${this.environmentName}"). Retry after the server's memory usage drops below the low-water mark (PUBLISHER_MEMORY_LOW_WATER_FRACTION of PUBLISHER_MEMORY_MAX_BYTES), or raise PUBLISHER_MEMORY_MAX_BYTES if you have headroom.`,
      );
   }

   /**
    * Whether there is room for a second copy of a version beside the one
    * served (a re-check loads one, and both are held until it swaps): under
    * a memory governor, only while RSS is below the low-water mark, so the
    * load never pushes the server into back-pressure.
    */
   private hasRoomForSecondCopy(): boolean {
      const status = this.memoryGovernor?.getStatus();
      return !status || status.rssBytes < status.lowWaterBytes;
   }

   /**
    * 503 for a query under memory back-pressure, called by every query path
    * before it runs. {@link assertCanAdmitNewPackage} alone leaves loaded
    * packages queryable; together they mean "no new work of any kind".
    */
   public assertCanAdmitQuery(): void {
      if (!this.memoryGovernor?.isBackpressured()) return;
      // Counted before throwing, since callers may swallow the error.
      getQueryAdmissionRejectionsCounter().add(1, {
         environment: this.environmentName,
      });
      throw new AdmissionRefusedError(
         `Publisher is under memory pressure and cannot accept new queries (environment "${this.environmentName}"). Retry after the server's memory usage drops below the low-water mark (PUBLISHER_MEMORY_LOW_WATER_FRACTION of PUBLISHER_MEMORY_MAX_BYTES), or raise PUBLISHER_MEMORY_MAX_BYTES if you have headroom.`,
      );
   }

   /**
    * The package instance currently being served under `name`, or undefined.
    * Never loads from disk, so a caller can ask "is this still served?"
    * without bringing back a package that was unloaded or deleted.
    */
   public peekPackage(name: string): Package | undefined {
      const unversioned = this.resident(name);
      if (unversioned !== undefined) return unversioned;
      // A versioned package by name means its loaded `latest`.
      return this.versionService?.peekLatestLoaded(name);
   }

   /** The version rules for this environment's packages, once bound. */
   public getVersionService(): VersionService<Package> | null {
      return this.versionService;
   }

   /**
    * Refuse to treat a versioned package as a single slot, on every path that
    * loads, installs or adds one from `<pkg>/`. That folder holds versions,
    * not a package: loading it fails, and installing over it would delete
    * them. Called holding the package lock, so a first versioned publish
    * cannot commit between the check and what the caller does next.
    */
   private async assertNotVersionedLocked(
      packageName: string,
      resident: Package | undefined,
   ): Promise<void> {
      if (
         resident === undefined &&
         this.versionService &&
         (await this.versionService.isVersioned(packageName))
      ) {
         throw new PackageVersionError(
            "PACKAGE_IS_VERSIONED",
            `Package ${packageName} has published versions, which are immutable; it is read by version and changed by publishing a new one.`,
         );
      }
   }

   /**
    * A loaded package's metadata as a response carries it. For a published
    * version that adds the package's current `latestVersion` (it moves, so it
    * is read now, not at load) and the copy's `contentHash`, and the
    * description is the package's own when a request set one (the version's
    * publisher.json description otherwise).
    */
   public async describePackage(pkg: Package): Promise<ApiPackage> {
      const metadata = pkg.getPackageMetadata();
      const versionId = metadata.versionId;
      if (!this.versionService || !versionId) {
         return metadata;
      }
      const packageName = pkg.getPackageName();
      const description =
         await this.versionService.packageDescriptionOf(packageName);
      return {
         ...metadata,
         ...(description !== null ? { description } : {}),
         latestVersion: await this.versionService.latestOf(packageName),
         ...this.contentHashField(undefined, pkg),
      };
   }

   /**
    * A versioned package's entry in a package listing: its `latest`
    * version's metadata, or a bare entry with no version while it has no
    * `latest` yet (explicit promotion, before the first move).
    */
   private async listedVersionedPackage(
      packageName: string,
   ): Promise<ApiPackage> {
      const latest = await this.versionService!.latestOf(packageName);
      if (latest === null) {
         return {
            name: packageName,
            resource: packageResource(this.environmentName, packageName),
            versionId: null,
            latestVersion: null,
         };
      }
      const loaded = await this.getPackage(
         parsePackageName(packageName),
         false,
         {
            versionId: VersionRef.parse(latest),
         },
      );
      return { ...(await this.describePackage(loaded)), name: packageName };
   }

   /**
    * A versioned package's listing entry without loading anything: its
    * `latest` version's metadata when that version is in memory, otherwise
    * name, `resource`, the version ids and `status` (not serving).
    */
   private async listedUnloadedVersionedPackage(
      packageName: string,
   ): Promise<ApiPackage> {
      const loaded = this.versionService!.peekLatestLoaded(packageName);
      if (loaded !== undefined) {
         return {
            ...(await this.describePackage(loaded)),
            name: packageName,
         };
      }
      const latest = await this.versionService!.latestOf(packageName);
      return {
         name: packageName,
         resource: packageResource(this.environmentName, packageName),
         versionId: latest,
         latestVersion: latest,
         status: this.describePackageStatus(packageName),
      };
   }

   /**
    * For `/status`: every version each versioned package here holds, archived
    * and unloaded ones included, so a reconcile that reads it never mistakes
    * a version that is not in memory for one that is missing. A loaded
    * version carries its full metadata (manifest binding included); one that
    * is not carries its name, version, `latestVersion`, `archived` and
    * status. Empty when no package here has versions.
    *
    * With `includeLoading`, a version being published that has no row yet (a
    * version new to its package, before its commit) is listed too, as
    * loading: an orchestrator that dispatched the publish can tell it from an
    * absence by its `versionId`.
    */
   public async listVersionEntries(
      options: { includeLoading?: boolean } = {},
   ): Promise<Map<string, ApiPackageStatusEntry[]>> {
      const entries = new Map<string, ApiPackageStatusEntry[]>();
      if (!this.versionService) return entries;
      const versions = this.versionService;
      // Before the rows: a publish that commits while they are read is then
      // in both, and listed once, from its row.
      const publishing = options.includeLoading
         ? versions.publishingVersions()
         : [];
      const rows = await versions.listAllVersions();
      for (const row of rows) {
         const loaded = versions.cache.peek(row.packageName, row.versionId);
         // What a reconcile reads, not the version's metadata (see
         // PackageStatusEntry).
         const base = this.statusEntry(row.packageName, loaded, row.versionId);
         const list = entries.get(row.packageName) ?? [];
         list.push({
            ...base,
            name: row.packageName,
            versionId: row.versionId,
            latestVersion: row.latest,
            archived: row.archived,
            loaded: loaded !== undefined,
            status: this.describePackageStatus(row.packageName, row.versionId),
            ...this.contentHashField(row, loaded),
            ...this.appliedGenerationField(row.packageName, row.versionId),
            ...this.notLoadedFields(row, loaded !== undefined),
         });
         entries.set(row.packageName, list);
      }
      for (const { packageName, versionId } of publishing) {
         // An unversioned copy still serving keeps its package entry until
         // the first version commits.
         if (this.hasResident(packageName)) continue;
         const list = entries.get(packageName) ?? [];
         if (list.some((entry) => entry.versionId === versionId)) continue;
         list.push({
            name: packageName,
            resource: packageResource(this.environmentName, packageName),
            versionId,
            latestVersion: list[0]?.latestVersion ?? null,
            loaded: false,
            status: this.describePackageStatus(packageName, versionId),
         });
         entries.set(packageName, list);
      }
      return entries;
   }

   /**
    * Read every version row once, for `/status`, when this environment's
    * versions are bound. Every later write refreshes its own package's rows
    * (see {@link refreshStatusVersions}), so a poll reads none. One read at a
    * time: a caller arriving while one runs shares it. A failed read is
    * retried in the background (see {@link scheduleStatusVersionsRetry}).
    */
   public primeStatusVersions(): Promise<void> {
      this.statusVersionsPriming ??= this.readAllStatusVersions().finally(
         () => {
            this.statusVersionsPriming = undefined;
         },
      );
      return this.statusVersionsPriming;
   }

   /**
    * {@link primeStatusVersions} for an environment whose row was just
    * created, which no version row can name yet: primed with none, without
    * reading. Any write after it refreshes its own package's rows as usual.
    */
   public primeStatusVersionsEmpty(): void {
      if (!this.versionService || this.statusVersionsPrimed) return;
      this.statusSnapshot.replaceVersionRecords(
         [],
         this.statusSnapshot.ticket(),
      );
      this.statusVersionsPrimed = true;
      this.statusVersionsRetryAttempt = 0;
   }

   private async readAllStatusVersions(): Promise<void> {
      const versions = this.versionService;
      if (!versions) return;
      const ticket = this.statusSnapshot.ticket();
      try {
         this.statusSnapshot.replaceVersionRecords(
            await versions.listAllVersions(),
            ticket,
         );
         this.statusVersionsPrimed = true;
         this.statusVersionsRetryAttempt = 0;
      } catch (error) {
         logger.error("Could not read package versions for /status", {
            environmentName: this.environmentName,
            error: errMessage(error),
         });
         this.scheduleStatusVersionsRetry();
      }
   }

   /**
    * For `/status` `versionsUnread`: what this environment's version rows, as
    * `/status` lists them, may leave out. One entry with no package while no
    * read of every row has landed (until one does, only loaded versions are
    * listed); otherwise one per package whose last re-read failed. Empty
    * when every row is read. Reads nothing.
    */
   public unreadVersionRows(): { package?: string }[] {
      if (!this.versionService || this.closed) return [];
      if (!this.statusVersionsPrimed) return [{}];
      return this.statusSnapshot
         .dirtyPackages()
         .map((packageName) => ({ package: packageName }));
   }

   /** Whether {@link primeStatusVersions} has read every row. */
   private statusVersionsPrimed = false;
   private statusVersionsPriming: Promise<void> | undefined;
   private statusVersionsRetry: ReturnType<typeof setTimeout> | undefined;
   private statusVersionsRetryAttempt = 0;
   /** Set by {@link closeAllConnections}: nothing is retried after it. */
   private closed = false;

   /**
    * Re-read one package's version rows for `/status` after a write to them,
    * with every package an earlier failed read left dirty, or every row when
    * the first read has not succeeded. Never throws.
    *
    * Between a write's commit and this read landing, `/status` lists the
    * package's rows as they were before the write; the write's caller is
    * answered only after it lands.
    */
   private async refreshStatusVersions(packageName: string): Promise<void> {
      const versions = this.versionService;
      if (!versions) return;
      await this.statusVersionsPriming;
      if (!this.statusVersionsPrimed) return this.primeStatusVersions();
      for (const name of new Set([
         packageName,
         ...this.statusSnapshot.dirtyPackages(),
      ])) {
         await this.statusSnapshot.refreshVersionRecords(name, () =>
            versions.versionRecords(name),
         );
      }
      // A new write: the retries start over.
      this.statusVersionsRetryAttempt = 0;
      if (this.statusSnapshot.dirtyPackages().length > 0) {
         this.scheduleStatusVersionsRetry();
      }
   }

   /**
    * Retry, in the background, the version reads that failed: a committed
    * version missing from `/status` reads as absent to the control plane,
    * which would dispatch it again. Backs off from 250 ms to 30 s, then
    * retries every 30 s until a read lands; a write to any package starts
    * the backoff over. Meanwhile `/status` lists what it last read, plus the
    * versions this server holds loaded (see {@link statusVersionEntries}).
    */
   private scheduleStatusVersionsRetry(): void {
      if (this.closed || this.statusVersionsRetry !== undefined) return;
      const attempt = this.statusVersionsRetryAttempt++;
      if (attempt === STATUS_VERSIONS_RETRIES_BEFORE_ERROR) {
         logger.error(
            "Still cannot re-read package versions for /status; retrying every 30 s",
            {
               environmentName: this.environmentName,
               primed: this.statusVersionsPrimed,
               packages: this.statusSnapshot.dirtyPackages(),
            },
         );
      }
      this.statusVersionsRetry = setTimeout(
         () => {
            this.statusVersionsRetry = undefined;
            locks.detach(() => this.retryStatusVersions());
         },
         Math.min(
            STATUS_VERSIONS_RETRY_FIRST_MS *
               2 ** Math.min(attempt, STATUS_VERSIONS_RETRIES_BEFORE_ERROR),
            STATUS_VERSIONS_RETRY_CAP_MS,
         ),
      );
      this.statusVersionsRetry.unref?.();
   }

   private async retryStatusVersions(): Promise<void> {
      const versions = this.versionService;
      if (!versions || this.closed) return;
      if (!this.statusVersionsPrimed) {
         await this.primeStatusVersions();
         return;
      }
      for (const name of this.statusSnapshot.dirtyPackages()) {
         await this.statusSnapshot.refreshVersionRecords(name, () =>
            versions.versionRecords(name),
         );
      }
      if (this.statusSnapshot.dirtyPackages().length > 0) {
         this.scheduleStatusVersionsRetry();
      } else {
         this.statusVersionsRetryAttempt = 0;
      }
   }

   /**
    * This environment as `GET /status` lists it, from what it holds in
    * memory: no package metadata is built, nothing is read from the database
    * and nothing is loaded. The same entries {@link serialize} with
    * `operational`, plus {@link listVersionEntries}, would give, except that a
    * package registered from config and not loaded yet is not listed here
    * (`/status` reports only what is in memory).
    */
   public describeForStatus(
      options: Pick<PackageListingOptions, "includeLoading"> = {},
   ): ApiEnvironment {
      const versionEntries = this.statusVersionEntries(options);
      // A watched package is served from its source directory: listed
      // unversioned even when versions an unwatched boot published are kept.
      const packages = [
         ...this.statusPackageEntries(options).filter(
            (entry) =>
               !versionEntries.has(entry.name ?? "") ||
               this.isLive(entry.name ?? ""),
         ),
         ...[...versionEntries.values()].flat(),
      ];
      return {
         ...this.metadata,
         connections: toPublicConnections(this.listApiConnections()).map(
            (connection) => ({ ...connection, attributes: undefined }),
         ),
         storageDestinations: this.destinations.map(({ name, type }) => ({
            name,
            type,
         })),
         packages,
      };
   }

   /** The unversioned entries of {@link describeForStatus}; see listPackages. */
   private statusPackageEntries(
      options: Pick<PackageListingOptions, "includeLoading">,
   ): ApiPackageStatusEntry[] {
      const names = new Set<string>([
         ...this.lifecycle.registeredNames(),
         ...(options.includeLoading ? this.loadsInFlight.names() : []),
      ]);
      const entries: ApiPackageStatusEntry[] = [];
      for (const packageName of names) {
         if (this.lifecycle.phaseOf(packageName) === "unloading") continue;
         const resident = this.resident(packageName);
         if (resident === undefined) {
            // A versioned package is listed by its versions; a load in flight
            // only on request; anything else (configured and not loaded, an
            // interrupted or failed load) is not listed, and never loaded.
            // A watched one serves its source, whatever versions it keeps.
            if (
               this.statusSnapshot.isVersioned(packageName) &&
               !this.isLive(packageName)
            ) {
               continue;
            }
            if (options.includeLoading && this.loadsInFlight.has(packageName)) {
               entries.push({
                  name: packageName,
                  status: this.describePackageStatus(packageName),
               });
            }
            continue;
         }
         entries.push(this.slimStatusEntry(packageName, resident));
      }
      return entries;
   }

   /** The version entries of {@link describeForStatus}; see listVersionEntries. */
   private statusVersionEntries(
      options: Pick<PackageListingOptions, "includeLoading">,
   ): Map<string, ApiPackageStatusEntry[]> {
      const entries = new Map<string, ApiPackageStatusEntry[]>();
      const versions = this.versionService;
      if (!versions) return entries;
      for (const row of this.statusSnapshot.versionRows()) {
         const loaded = versions.cache.peek(row.packageName, row.versionId);
         const base = this.slimStatusEntry(
            row.packageName,
            loaded,
            row.versionId,
         );
         const list = entries.get(row.packageName) ?? [];
         list.push({
            ...base,
            name: row.packageName,
            versionId: row.versionId,
            latestVersion: row.latest,
            archived: row.archived,
            loaded: loaded !== undefined,
            status: this.describePackageStatus(row.packageName, row.versionId),
            ...this.contentHashField(row, loaded),
            ...this.appliedGenerationField(row.packageName, row.versionId),
            ...this.notLoadedFields(row, loaded !== undefined),
         });
         entries.set(row.packageName, list);
      }
      // While a package's rows may be out of date (its last read failed, or
      // no read has landed yet), a version this server holds loaded is
      // listed even when the rows it holds lack it: it was committed, since
      // only a committed version is cached past its publish, and an absent
      // one reads to the control plane as one to dispatch again. Its
      // `latestVersion` is the package's as last read, as for a version
      // still publishing below.
      const unread = this.statusVersionsPrimed
         ? new Set(this.statusSnapshot.dirtyPackages())
         : undefined;
      if (unread === undefined || unread.size > 0) {
         for (const [
            packageName,
            versionId,
            loaded,
         ] of versions.cache.entries()) {
            if (unread !== undefined && !unread.has(packageName)) continue;
            if (this.hasResident(packageName)) continue;
            const list = entries.get(packageName) ?? [];
            if (list.some((entry) => entry.versionId === versionId)) continue;
            const base = this.slimStatusEntry(packageName, loaded, versionId);
            list.push({
               ...base,
               name: packageName,
               versionId,
               latestVersion: list[0]?.latestVersion ?? null,
               // An archived version is unloaded, so a loaded one is in service.
               archived: false,
               loaded: true,
               status: this.describePackageStatus(packageName, versionId),
               ...this.contentHashField(undefined, loaded),
               ...this.appliedGenerationField(packageName, versionId),
            });
            entries.set(packageName, list);
         }
      }
      if (options.includeLoading) {
         for (const {
            packageName,
            versionId,
         } of versions.publishingVersions()) {
            if (this.hasResident(packageName)) continue;
            const list = entries.get(packageName) ?? [];
            if (list.some((entry) => entry.versionId === versionId)) continue;
            list.push({
               name: packageName,
               resource: packageResource(this.environmentName, packageName),
               versionId,
               latestVersion: list[0]?.latestVersion ?? null,
               loaded: false,
               status: this.describePackageStatus(packageName, versionId),
            });
            entries.set(packageName, list);
         }
      }
      return entries;
   }

   /**
    * A copy's entry, or, when it cannot be read, the bare entry {@link undescribedEntry} gives: one package that
    * throws must not fail the whole poll.
    */
   private slimStatusEntry(
      packageName: string,
      loaded: Package | undefined,
      versionId?: string,
   ): ApiPackageStatusEntry {
      try {
         return this.statusEntry(packageName, loaded, versionId);
      } catch (error) {
         return this.undescribedEntry(packageName, versionId, error);
      }
   }

   /**
    * The entry of a package or version whose `/status` entry threw while it
    * was built: its name, version and status, with `describeError`. Listed
    * rather than left out, which would read to a host as deleted.
    */
   private undescribedEntry(
      packageName: string,
      versionId: string | undefined,
      error: unknown,
   ): ApiPackageStatusEntry {
      logger.error("Could not describe a package for /status", {
         environmentName: this.environmentName,
         packageName,
         versionId,
         error: errorText(error),
      });
      return {
         name: packageName,
         resource: packageResource(this.environmentName, packageName),
         ...(versionId !== undefined && { versionId }),
         status: this.describePackageStatus(packageName, versionId),
         describeError: errorText(error),
      };
   }

   /**
    * The id of this environment's catalog row, once it is bound (every
    * served environment is): what a write of one of its resources keys its
    * row by, without reading the environment's row.
    */
   public catalogId(): string | null {
      return this.boundEnvironmentId;
   }

   /**
    * Give this environment its version rules, backed by the registry rows of
    * `environmentId`. Idempotent per id. `hooks` are what only the store
    * knows: how to fetch a location, and how to write the package's row.
    *
    * The version rules are one object for the environment's whole life
    * (docs/design/server-domain.md, Appendix F, SD-Q6): bound again to
    * another row id (the environment's row was deleted under it and minted
    * anew), they keep their locks, pending rebinds and in-flight publishes,
    * read and write the new row, forget what they read from the old one and
    * release their cached copies ({@link VersionService.rebindRow}).
    */
   public bindVersions(
      registry: VersionRegistry,
      environmentId: string,
      hooks: VersionRowHooks,
   ): VersionService<Package> {
      if (this.versionService && this.boundEnvironmentId === environmentId) {
         return this.versionService;
      }
      this.boundEnvironmentId = environmentId;
      this.packageLists = registry;
      this.contractStore = hooks.contracts;
      this.versionHooks = hooks;
      if (this.versionService) {
         this.versionService.rebindRow(environmentId);
         return this.versionService;
      }
      // The host reads the row id and the store's hooks at each call, so a
      // rebind replaces them in place.
      const rowHooks = (): VersionRowHooks => this.versionHooks!;
      this.versionService = new VersionService<Package>(
         registry,
         environmentId,
         new VersionStore(this.environmentPath),
         {
            loadVersion: async (packageName, versionPath, version, options) => {
               // What an earlier copy's rebind or bind left; a failure of
               // this load's own bind is recorded afresh, and kept.
               const earlier = this.versionTransientFailures(
                  packageName,
                  version.versionId,
               );
               const loaded = await this.trackPackageLoad(
                  packageName,
                  () =>
                     this.loadVersionPackage(
                        packageName,
                        versionPath,
                        version,
                        options?.refreshSchemas === true,
                        options?.contractLocation,
                        options?.accepted === true,
                        options?.aheadOfBind === true,
                        options?.registered === true,
                     ),
                  { versionId: version.versionId },
               );
               // Forgotten only once this copy is cached (onVersionCached):
               // a copy that never serves leaves them standing.
               this.failuresBeforeLoad.set(loaded, earlier);
               return loaded;
            },
            // The version a publish names reports loading from the publish
            // itself (describePackageStatus), so its siblings do not.
            trackPublish: (packageName, fn) =>
               this.trackPackageLoad(packageName, fn, "publish"),
            releaseVersion: (packageName, versionId, loaded) =>
               this.releaseVersionCopy(packageName, versionId, loaded),
            retainedOnRefusal: (_packageName, versionId, loaded) =>
               this.storedCaptures.has(loaded)
                  ? storedCaptureRetained(versionId)
                  : undefined,
            bindVersionManifest: (loaded, manifestPath, options) =>
               this.bindVersionManifest(loaded, manifestPath, options),
            adoptBoundVersion: (loaded) => this.markHostOwned(loaded, true),
            isHostMarkFailure: (error) => this.isHostMarkFailure(error),
            downloaderFor: (packageName, location) =>
               rowHooks().downloaderFor(packageName, location),
            admit: (packageName, reason) =>
               this.assertCanAdmitNewPackage(packageName, reason, false),
            withPackageWrite: (fn) => this.withPackageWrite(fn),
            assertAcceptingPackageWrites: () =>
               this.assertAcceptingPackageWrites(),
            withPackageLock: (packageName, fn) =>
               this.withPackageLock(packageName, fn),
            versionSlotLock: (packageName, versionId, kind) =>
               this.versionSlotLock(packageName, versionId, kind),
            withPackagePlacement: (packageName, fn) =>
               this.withPackagePlacement(packageName, fn),
            versionPhaseSlot: (packageName, versionId) =>
               this.stateSlot(packageName, versionId),
            peekVersionPhaseSlot: (packageName, versionId) =>
               this.peekSlot(packageName, versionId),
            versionPhaseSlotsOf: (packageName) =>
               this.packageNodes.peek(packageName)?.versionSlots() ?? [],
            holdingUnversionedReads: async (packageName, fn) => {
               this.unversionedReadsHeld.add(packageName);
               try {
                  return await fn();
               } finally {
                  this.unversionedReadsHeld.delete(packageName);
               }
            },
            isWatchMounted: async (packageName) => this.isLive(packageName),
            // `scope` is a package attribute (SD-K-D5): its latest version's.
            notePackageScope: (packageName, scope) => {
               const node = this.packageNode(packageName);
               if (node) node.scope = scope;
            },
            assertNoPackageCaseConflict: (packageName) =>
               this.assertNoPackageCaseConflict(packageName),
            retireUnversioned: (packageName) => {
               const unversioned = this.resident(packageName);
               if (!unversioned) return;
               this.dropResident(packageName);
               this.retireConnectionGeneration(`package ${packageName}`, () =>
                  unversioned.releaseConnections(),
               );
            },
            // A manifest whose bind failed is not bound, so naming it again
            // binds it again rather than answering for a bind that failed.
            // A copy serving the last-bound fallback, or a manifest kept from a
            // credentialed read (whose stored location lost its signature), is
            // not bound to its location either: the manifest there may have
            // been rewritten. Undefined, not null, so a clear still clears
            // what it names.
            boundManifestOf: (loaded) =>
               loaded.materialization().binding.bindingState()
                  .manifestBindingStatus === "bind_failed" ||
               this.boundFromLastBound.has(loaded) ||
               loaded.bindingFacts.boundManifest?.manifest.credentialed === true
                  ? undefined
                  : (loaded.getManifestLocation() ?? null),
            shareManifestFetches: (fn, preread) =>
               this.shareManifestFetches(fn, preread),
            prefetchManifest: (location) => this.prefetchManifest(location),
            forgetPrefetchedManifest: (location) =>
               this.sharedManifestFetches.getStore()?.fetches.delete(location),
            hostMarked: (loaded) => isHostOwner(this.copyOwner(loaded)),
            isVersionBuilding: (packageName, versionId) =>
               this.isVersionBuilding(packageName, versionId),
            onVersionArchived: (packageName, versionId) => {
               // An archived version never loads: nothing falls back.
               this.lastBoundManifests.delete(
                  versionKey(packageName, versionId),
               );
               // Archived reports itself; its rebind and bind failures end.
               this.forgetVersionTransientFailures(
                  this.versionTransientFailures(packageName, versionId),
               );
               // After-release work: its reclaim takes the version's lock
               // again, so it holds nothing this archive holds.
               const archived = this.versionArchivedHook;
               if (archived) {
                  locks.detach(() => {
                     archived(packageName, versionId);
                     return Promise.resolve();
                  });
               }
            },
            recheckUnarchived: async (packageName, versionId) => {
               await this.versionUnarchivedHook?.(packageName, versionId);
            },
            // Only a version with no row: its publish rolled back, so the
            // host mark its load set names nothing.
            publishRolledBack: (packageName, versionId) => {
               this.forgetHostMark(packageName, versionId);
            },
            onVersionDeleted: (packageName, versionId) => {
               this.forgetVersionTransientFailures(
                  this.versionTransientFailures(packageName, versionId),
               );
               // A version published again under this id starts unmarked,
               // with no binding record applied.
               this.lastBoundManifests.delete(
                  versionKey(packageName, versionId),
               );
               this.applyToSlot(packageName, versionId, { type: "delete" });
               const deleted = this.versionDeletedHook;
               if (deleted) {
                  locks.detach(() => {
                     deleted(packageName, versionId);
                     return Promise.resolve();
                  });
               }
            },
            reclaimOwedBy: async (packageName, versionId) => {
               await this.owedReclaimHook?.(packageName, versionId);
            },
            // A delete of the package's last version removes the package,
            // so it stops the package's builds and reclaims their tables
            // first, as deletePackage does.
            stopPackageRuns: (packageName) =>
               this.abortPackageRuns(packageName, true),
            reclaimRemovedPackage: async (packageName) => {
               locks.detach(() => this.abortPackageRuns(packageName, false));
               await this.packageReclaimHook?.(packageName);
            },
            get purgeWithPackageRow() {
               const purge = rowHooks().purgeWithPackageRow;
               return purge
                  ? (packageName: string, tx: TransactionQueries) =>
                       purge(packageName, tx)
                  : undefined;
            },
            loadedContractLocationOf: (loaded) =>
               loaded.getLoadedContractLocation(),
            holdsCapturedContract: (loaded) =>
               loaded.getInputContract() !== undefined &&
               loaded.getLoadedContractLocation() === undefined,
            capturedContractOf: (loaded) => this.capturedContractOf(loaded),
            lastCompileOf: (loaded) => {
               const compile = loaded.getLastCompile();
               return loaded.compiledAgainstContract() &&
                  compile?.result !== "unread"
                  ? compile
                  : undefined;
            },
            compileFailureOf: (error) =>
               error instanceof Error
                  ? this.failedVersionCompiles.get(error)
                  : undefined,
            discardVersionContract: async (packageName, versionId) => {
               const store = this.contractStore;
               if (!store) return;
               await store
                  .deleteVersionContract(
                     this.boundEnvironmentId!,
                     packageName,
                     versionId,
                  )
                  .catch((error) =>
                     logger.warn(
                        "Could not discard a refused publish's contract",
                        {
                           packageName,
                           versionId,
                           code: errorCodeOf(error),
                        },
                     ),
                  );
            },
            applyBindingRecord: (packageName, versionId, loaded, record) =>
               this.applyBindingRecord(
                  packageName,
                  versionId,
                  record,
                  "placement",
                  loaded,
               ),
            checkBindingRecord: (packageName, versionId, loaded, record) =>
               this.checkBindingRecord(packageName, versionId, record, loaded),
            discardBindingRecord: (packageName, versionId) =>
               this.forgetBindingRecord(packageName, versionId),
            // Read once, here: the contract a copy loaded already is
            // compared with (VersionHost.recordContractLocation).
            recordContractLocation: async (packageName, version, location) => {
               const contract = await this.readContractLocationFor(location);
               // With no store to record it in, nothing puts back the
               // verdicts a load in the request keeps (a bind's load in
               // place of the copy served): the restore does, here.
               const storeless =
                  !this.contractStore || this.boundEnvironmentId === null;
               const verdictsBefore = this.peekSlot(
                  packageName,
                  version.versionId,
               )?.inputs.lastVerdicts;
               const restoreRow = await this.recordVersionContractLocation(
                  packageName,
                  version,
                  location,
                  true,
               );
               return {
                  restore: async () => {
                     await restoreRow();
                     if (!storeless) return;
                     const slot = verdictsBefore
                        ? this.stateSlot(packageName, version.versionId)
                        : this.peekSlot(packageName, version.versionId);
                     if (slot) slot.inputs.lastVerdicts = verdictsBefore;
                  },
                  sameContract: (loaded) => {
                     // Only contracts read whole, on both sides: one that
                     // left an input out (or a later format) loads, so a
                     // copy's check never stands in for what it could not
                     // read, and its warning for one never outlives it.
                     const own = loaded.getInputContract();
                     return (
                        own !== undefined &&
                        !loaded.leftContractInputsOut() &&
                        contract.contract !== undefined &&
                        contract.skipped.length === 0 &&
                        sameContractInputs(own, contract.contract)
                     );
                  },
               };
            },
            adoptContractLocation: (loaded, location) =>
               loaded.setLoadedContractLocation(location),
            discardUnservedCopy: (packageName, versionId, loaded) => {
               const slot = this.peekSlot(packageName, versionId);
               // Only this copy: a newer load's stands.
               if (slot && slot.copies.accepted?.deref() === loaded) {
                  slot.copies.accepted = undefined;
               }
            },
            packageRemoved: (packageName, purgeAttempted) => {
               this.forgetPackageHostMarks(packageName);
               this.clearPackageLoadFailure(packageName);
               this.transition(packageName, { type: "unregister" });
               rowHooks().packageRemoved?.(packageName, purgeAttempted);
            },
            recordsChanged: (packageName) =>
               this.refreshStatusVersions(packageName),
            versionFindable: (loaded) => this.copyFindable(loaded),
            onVersionCached: (_packageName, _versionId, loaded) => {
               const earlier = this.failuresBeforeLoad.get(loaded);
               this.failuresBeforeLoad.delete(loaded);
               if (earlier) this.forgetVersionTransientFailures(earlier);
               // Served from here: its binds mark it as any copy's do.
               this.copiesAheadOfBind.delete(loaded);
            },
            onVersionSettled: (packageName, _versionId, loaded) =>
               this.dropEarlierFailure(packageName, loaded),
            latestMoved: async (packageName, versionId) => {
               await this.latestMovedHook?.(packageName, versionId);
            },
            onVersionLoaded: (packageName, loaded, isLatest) => {
               this.transition(packageName, { type: "versionServing" });
               this.reconcileRefusedRecheck(packageName, loaded);
               this.checkInputsOnceServed(packageName, loaded);
               locks.detach(() =>
                  this.settleSharedBindings(packageName, loaded),
               );
               // The package's load failure, and the retrieval index (keyed
               // by package name), both belong to the version a request
               // without a version reaches: only `latest` clears or feeds them.
               if (isLatest) {
                  this.clearPackageLoadFailure(packageName);
                  this.notifyPackageLoaded(loaded);
               }
            },
         },
      );
      return this.versionService;
   }

   private boundEnvironmentId: string | null = null;
   /** The rows the package lists read, and each compile's result writes. */
   private packageLists: PackageListStore | undefined;
   /** The store's hooks for the bound row ({@link bindVersions}). */
   private versionHooks: VersionRowHooks | undefined;
   /** Where this server keeps its versions' input contracts; none without a store. */
   private contractStore: VersionContractStore | undefined;
   // Each version's verdicts, binding records and re-checks are fields of
   // its slot (VersionSlotInputs, §1.5): what its last load reached, kept
   // past an eviction for the same content; the binding record it last
   // applied, with its digest and the refusals it set; the copy a load
   // accepted; the re-check under way; and the query re-check's cooldown.
   /**
    * How many times each package's binding records were forgotten by a
    * package delete: a push that read its version's row across one is
    * refused, never applied to a version gone.
    */
   private readonly packageRecordsRetired = new Map<string, number>();

   /**
    * The verdicts `version`'s last load reached, kept past an eviction, for
    * the same content only: a version deleted and published again under its
    * id inherits nothing.
    */
   private lastVerdictsFor(
      packageName: string,
      version: { versionId: string; contentHash?: string },
   ): ReadonlyMap<string, InputVerdict> | undefined {
      const last = this.peekSlot(packageName, version.versionId)?.inputs
         .lastVerdicts;
      return last && last.contentHash === version.contentHash
         ? last.verdicts
         : undefined;
   }

   /** The content each version's copy was loaded for: what its check is stored for. */
   private readonly contentOf = new WeakMap<Package, string>();

   /** The background checks, by package and version: a connection edit starts one per loaded version. */
   private readonly inputCheckQueue = new InputCheckQueue(
      BACKGROUND_CHECK_LIMITS,
   );

   /**
    * `loaded`, a version's copy, now serves: check its inputs in the
    * background, or keep what a check found already.
    */
   private checkInputsOnceServed(packageName: string, loaded: Package): void {
      const versionId = loaded.getVersionId();
      if (versionId === undefined) return;
      if (loaded.inputsAreChecked()) {
         locks.detach(() =>
            this.keepInputCheck(packageName, versionId, loaded),
         );
      } else {
         this.startInputCheck(packageName, versionId);
      }
   }

   /**
    * Check the inputs of the copy served of a version in the background
    * (docs/inputs.md, §4): after a load, a bind or a connection edit. One
    * already running covers it, by checking again.
    */
   private startInputCheck(packageName: string, versionId: string): void {
      if (this.closed) return;
      const recheck = this.peekSlot(packageName, versionId)?.inputs.recheck;
      if (recheck?.running) {
         recheck.again = true;
         return;
      }
      const served = () =>
         this.versionService?.cache.peek(packageName, versionId);
      const add = async () =>
         this.inputCheckQueue.add(JSON.stringify([packageName, versionId]), {
            connections: () => {
               // Each package's sandbox is its own, so it is no shared limit.
               const names = new Set(served()?.checkedConnections());
               names.delete(PACKAGE_SANDBOX_CONNECTION);
               return names;
            },
            run: async () => {
               if (this.closed || !served()) return;
               try {
                  await this.recheckVersion(
                     packageName,
                     versionId,
                     "background",
                  );
               } catch (error) {
                  if (error instanceof StaleRecheckError || this.closed) return;
                  logger.warn(
                     "A background check of a version's inputs failed",
                     { packageName, versionId, code: errorCodeOf(error) },
                  );
                  // Nobody waits for it, so the timer runs it again.
                  const copy = served();
                  copy?.noteInputCheckFailed();
                  if (copy) this.reconcileRefusedRecheck(packageName, copy);
               }
            },
         });
      locks.detach(() => outsideAnyLoad(add));
   }

   /**
    * What `version`'s last check found: the copy served of it, else the
    * check the store could not take, else this server's store. A store that
    * cannot be read has none, and the load starts from the verdicts in
    * memory.
    */
   private async lastInputCheck(
      packageName: string,
      version: { versionId: string; contentHash?: string },
   ): Promise<InputCheckState | undefined> {
      const { versionId, contentHash } = version;
      if (contentHash === undefined) return undefined;
      const served = this.versionService?.cache.peek(packageName, versionId);
      if (served && this.contentOf.get(served) === contentHash) {
         const held = served.inputCheckState();
         // A copy loaded with no contract read no input: what a check
         // found under one is in the store.
         if (held?.contract !== undefined) return held;
         if (held) {
            const kept = await this.keptInputCheck(packageName, version);
            return withKeptInputs(held, kept.state);
         }
      }
      return (await this.keptInputCheck(packageName, version)).state;
   }

   /**
    * The check of `version` the store could not take, else the one it holds;
    * `unread` when the store could not be read.
    */
   private async keptInputCheck(
      packageName: string,
      { versionId, contentHash }: { versionId: string; contentHash?: string },
   ): Promise<{ state?: InputCheckState; unread?: true }> {
      const unsaved = this.peekSlot(packageName, versionId)?.inputs
         .unsavedCheck;
      if (unsaved && unsaved.contentHash === contentHash) {
         return { state: unsaved.state };
      }
      const environmentId = this.boundEnvironmentId;
      if (!this.contractStore || environmentId === null) return {};
      try {
         const stored = await this.contractStore.getVersionInputChecks(
            environmentId,
            packageName,
            versionId,
         );
         return stored && stored.contentHash === contentHash
            ? { state: decodeCheckState(stored.checkState) }
            : {};
      } catch (error) {
         logger.warn("Could not read a version's last input check", {
            packageName,
            versionId,
            code: errorCodeOf(error),
         });
         return { unread: true };
      }
   }

   /**
    * Keep what `loaded`'s last check found, for the version's next load. A
    * failed write is logged, and that load starts from the check held in
    * memory: the store still has the one before. A copy loaded with no
    * contract keeps what the store holds of the inputs, which it did not
    * read; when the store cannot say what that is, it keeps nothing.
    */
   private async keepInputCheck(
      packageName: string,
      versionId: string,
      loaded: Package,
   ): Promise<void> {
      const environmentId = this.boundEnvironmentId;
      const contentHash = this.contentOf.get(loaded);
      let state = loaded.inputCheckState();
      if (
         this.closed ||
         !this.contractStore ||
         environmentId === null ||
         contentHash === undefined ||
         !state
      ) {
         return;
      }
      if (state.contract === undefined) {
         const kept = await this.keptInputCheck(packageName, {
            versionId,
            contentHash,
         });
         if (kept.unread || this.closed) return;
         state = withKeptInputs(state, kept.state);
      }
      // Read before the store until the write is in.
      const unsavedCheck = { contentHash, state };
      this.stateSlot(packageName, versionId).inputs.unsavedCheck = unsavedCheck;
      try {
         await this.contractStore.putVersionInputChecks(
            environmentId,
            packageName,
            versionId,
            { contentHash, checkState: encodeCheckState(state) },
         );
         const slot = this.peekSlot(packageName, versionId);
         if (slot?.inputs.unsavedCheck === unsavedCheck) {
            slot.inputs.unsavedCheck = undefined;
         }
         this.settleSlots(packageName);
      } catch (error) {
         logger.warn("Could not keep a version's input check", {
            packageName,
            versionId,
            code: errorCodeOf(error),
         });
      }
   }

   /** Keep `loaded`'s verdicts past an eviction, for the same content. */
   private keepVerdicts(
      packageName: string,
      versionId: string,
      loaded: Package,
   ): void {
      const verdicts = loaded.getInputVerdicts();
      const slot = verdicts
         ? this.stateSlot(packageName, versionId)
         : this.peekSlot(packageName, versionId);
      if (!slot) return;
      slot.inputs.lastVerdicts = verdicts
         ? { contentHash: this.contentOf.get(loaded), verdicts }
         : undefined;
   }

   /**
    * Check a published version's inputs again (docs/inputs.md, §4, "On a
    * re-check"), and its extracts' origins: read fresh, holding no lock and
    * compiling no model, then installed on the copy served in one step. A
    * handle whose check does not finish keeps its verdict; one that passes
    * after a refusal is healed. A version not loaded is loaded first, and so
    * is one whose copy no check settles ({@link recheckNeedsLoad}), under
    * the package's lock and then the version's, as a reload is. Returns the
    * copy now served. One runs at a time per version: a caller that waits for
    * the answer gets one read after it asked, so while one runs it shares the
    * next with any other such caller; the rest join the one running. Once
    * the environment closes, whoever waits is refused with 404.
    */
   public recheckVersion(
      packageName: string,
      versionId: string,
      trigger: RecheckTrigger,
      /**
       * The copy a timed re-check (`timer` or `sweep`) was scheduled for: if it is no longer the
       * one served once the locks are held, the re-check loads nothing and
       * rejects with {@link StaleRecheckError}.
       */
      scheduledFor?: Package,
   ): Promise<Package> {
      const recheck = this.peekSlot(packageName, versionId)?.inputs.recheck;
      const running = recheck?.running;
      if (running) {
         if (scheduledFor !== undefined) return running;
         if (AWAITED_TRIGGERS.has(trigger)) {
            // A caller that may need a load gets one, a run waiting or not.
            const forRun = (recheck.nextForRun ??= { only: true });
            if (trigger !== "run") forRun.only = false;
            const next = () =>
               this.recheckVersion(
                  packageName,
                  versionId,
                  trigger === "run" && !forRun.only ? "reload" : trigger,
               );
            recheck.next ??= running
               .then(
                  () => undefined,
                  () => undefined,
               )
               .then(next);
            return recheck.next;
         }
         // A timed re-check it joined may find its copy gone and check
         // nothing: that is no answer to this caller, which then runs its
         // own (or joins the one started since).
         const background = recheck.background === true;
         return running.then(
            // Nor is a background one, of a copy only a load settles.
            (now) =>
               background && this.recheckNeedsLoad(now, trigger)
                  ? this.recheckVersion(packageName, versionId, trigger)
                  : now,
            (error: unknown) => {
               if (!(error instanceof StaleRecheckError)) throw error;
               return this.recheckVersion(packageName, versionId, trigger);
            },
         );
      }
      // Outside its caller's load: others share it, and its timer outlives it.
      const started = outsideAnyLoad(() =>
         this.recheckVersionOnce(packageName, versionId, trigger, scheduledFor),
      );
      const slot = this.stateSlot(packageName, versionId);
      slot.inputs.recheck = {
         ...slot.inputs.recheck,
         running: started,
         background: LOADS_NOTHING.has(trigger) ? true : undefined,
         again: undefined,
         next: undefined,
         nextForRun: undefined,
      };
      const done = () => {
         const recheck = slot.inputs.recheck;
         if (recheck?.running !== started) return;
         recheck.running = undefined;
         recheck.background = undefined;
         const again = recheck.again === true;
         recheck.again = undefined;
         const next = recheck.next;
         recheck.next = undefined;
         recheck.nextForRun = undefined;
         this.dropEmptyRecheck(slot);
         this.settleSlots(packageName);
         if (!again) return;
         // The next one reads after what asked again; if it fails, a
         // background one still does.
         const start = () => this.startInputCheck(packageName, versionId);
         if (next) next.catch(start);
         else start();
      };
      void started.then(done, done);
      return started;
   }

   /**
    * Check what `pkg`'s inputs hold now, for a run about to build from it:
    * the copy to build. A version held to no contract has none to break, and
    * with `refuseOnDrift` off nothing is refused, so neither is checked.
    */
   public async checkInputsForRun(pkg: Package): Promise<Package> {
      const versionId = pkg.getVersionId();
      if (
         versionId === undefined ||
         !pkg.getInputContract() ||
         inputCheckMode() !== "enforce"
      ) {
         return pkg;
      }
      const checked = this.recheckVersion(
         pkg.getPackageName(),
         versionId,
         "run",
      );
      // Bounded as one check is, which may wait behind another here.
      const { promise: late, resolve } = Promise.withResolvers<Package>();
      const timer = setTimeout(
         () => resolve(pkg),
         settings.get("packageLoad.jobTimeoutMs"),
      );
      try {
         return await Promise.race([checked, late]);
      } finally {
         clearTimeout(timer);
      }
   }

   /** 404 once closed: a check has no connections left to read. */
   private assertOpenForChecks(): void {
      if (!this.closed) return;
      throw new EnvironmentNotFoundError(
         `Environment ${this.environmentName} not found: it is closed`,
      );
   }

   private async recheckVersionOnce(
      packageName: string,
      versionId: string,
      trigger: RecheckTrigger,
      scheduledFor?: Package,
   ): Promise<Package> {
      this.assertOpenForChecks();
      const versions = this.versionService;
      if (!versions) {
         throw new BadRequestError(
            `Package ${packageName} has no published versions to check.`,
         );
      }
      const before = versions.cache.peek(packageName, versionId);
      const verdictsBefore = before?.getInputVerdicts();
      if (scheduledFor && before !== scheduledFor) {
         throw new StaleRecheckError(packageName, versionId);
      }
      let loaded = before;
      if (!loaded || this.recheckNeedsLoad(loaded, trigger)) {
         loaded = await this.reloadForRecheck(
            versions,
            packageName,
            versionId,
            trigger,
            scheduledFor,
         );
      }
      if (loaded === before || !loaded.inputsAreChecked()) {
         loaded = await this.checkServedInputs(
            packageName,
            versionId,
            loaded,
            trigger === "query" ? "query" : "load",
         );
      }
      // A re-check that could not read all it checks backs the query trigger
      // off, so a query failing for the whole of an incident does not reload
      // the version every minute, as does a query-started re-check that
      // refuses nothing the copy it replaced did not: the warehouse's
      // rejection was not an input's drift (a typo, a type mistake, a table
      // no input holds), and the next such query would reload the version
      // for nothing again. One that completes and refuses something new, or
      // any other trigger's that completes, resets it.
      if (
         (trigger === "query" &&
            !refusesAnyNew(verdictsBefore, loaded.getInputVerdicts())) ||
         loaded
            .getInputFindings()
            .some((f) => f.code === "load-check-incomplete")
      ) {
         const slot = this.stateSlot(packageName, versionId);
         slot.inputs.queryRecheck = {
            ...slot.inputs.queryRecheck,
            interval: Math.min(
               (slot.inputs.queryRecheck?.interval ??
                  QUERY_RECHECK_INTERVAL_MS) * 2,
               REFUSED_RECHECK_MAX_MS,
            ),
         };
      } else {
         const slot = this.peekSlot(packageName, versionId);
         const queryRecheck = slot?.inputs.queryRecheck;
         if (slot && queryRecheck) {
            queryRecheck.interval = undefined;
            if (queryRecheck.at === undefined)
               slot.inputs.queryRecheck = undefined;
         }
      }
      logger.info("Re-checked a published version's inputs", {
         packageName,
         versionId,
         trigger,
         refusedInputs: loaded.refusedInputCount(),
      });
      return loaded;
   }

   /**
    * Whether a re-check loads the copy again first: it compiled inputs live,
    * or left out what only a load reads (`Package.checkNeedsLoad`), or its
    * contract could not be read. A background check never does: it follows a
    * load, which would follow it. Nor does a run's, which builds the copy it
    * has.
    */
   private recheckNeedsLoad(loaded: Package, trigger: RecheckTrigger): boolean {
      return (
         !LOADS_NOTHING.has(trigger) &&
         (loaded.checkNeedsLoad() ||
            loaded.bindingFacts.storeUnread ||
            holdsIncompleteUpstreamCheck(loaded))
      );
   }

   /**
    * Read what `first`'s inputs hold now and install it on the copy served.
    * What was read for a copy, models or connections replaced meanwhile is
    * dropped and read again, so a stale answer never decides.
    */
   private async checkServedInputs(
      packageName: string,
      versionId: string,
      first: Package,
      phase: "load" | "query",
   ): Promise<Package> {
      const served = () =>
         this.versionService?.cache.peek(packageName, versionId);
      let copy = first;
      let check: InputCheck;
      for (;;) {
         const generation = this.connectionGeneration;
         check = await copy.readInputCheck();
         // Closing: its connections are going, so what it read says nothing.
         this.assertOpenForChecks();
         const now = served();
         if (now && now !== copy) {
            copy = now;
            continue;
         }
         const changed = this.connectionsChangedSince(generation);
         if (!changed || intersects(changed, copy.checkedConnections())) {
            continue;
         }
         if (copy.applyInputCheck(check, new Date(), phase, "recheck")) break;
      }
      // What asked for another check until here is covered by this one.
      const recheck = this.peekSlot(packageName, versionId)?.inputs.recheck;
      if (recheck) recheck.again = undefined;
      // A host's refusal stands over the server's own check.
      this.reapplyHostRefusals(
         packageName,
         { versionId, contentHash: this.contentOf.get(copy) },
         copy,
      );
      if (served() === copy) {
         this.keepVerdicts(packageName, versionId, copy);
         // A refusal or heal in place starts or stops its timer.
         this.reconcileRefusedRecheck(packageName, copy);
         await this.keepInputCheck(packageName, versionId, copy);
      }
      // The build plan and `/status` say what each extract's origin holds.
      if (check.extracts && check.extracts !== "unread") {
         await copy.refreshExtracts();
      }
      return copy;
   }

   /** Load a version's copy again for a re-check, or for the first time. */
   private reloadForRecheck(
      versions: VersionService<Package>,
      packageName: string,
      versionId: string,
      trigger: RecheckTrigger,
      scheduledFor: Package | undefined,
   ): Promise<Package> {
      return this.withPackageLock(packageName, () =>
         versions.withVersionLockForWrite(packageName, versionId, async () => {
            const resident = versions.cache.peek(packageName, versionId);
            // A timed re-check whose copy unloaded, or was replaced, while
            // it waited for the locks: never load the version for it.
            if (scheduledFor && resident !== scheduledFor) {
               throw new StaleRecheckError(packageName, versionId);
            }
            if (resident) {
               // Admitted before the new copy loads, so memory pressure
               // answers 503 with the copy still serving.
               this.assertCanAdmitNewPackage(
                  packageName,
                  "re-check a version's inputs",
                  false,
               );
               const slot = this.stateSlot(packageName, versionId);
               slot.inputs.recheck = {
                  ...slot.inputs.recheck,
                  previous: { verdicts: resident.getInputVerdicts() },
               };
            }
            // No room for a second copy (RSS between the governor's low- and
            // high-water marks): the copy served is taken out of service
            // first, and the version loads on its next
            // request if this load fails. A build of the version may still
            // be running on it: its connections are released once the build
            // settles.
            const beside =
               resident !== undefined && this.hasRoomForSecondCopy();
            if (resident && !beside) {
               logger.info(
                  "No memory headroom for a second copy: a re-check reloads the version in place",
                  { packageName, versionId, trigger },
               );
               this.takeOutOfService(packageName, versionId);
            }
            if (trigger === "query") {
               const slot = this.stateSlot(packageName, versionId);
               slot.inputs.recheck = { ...slot.inputs.recheck, byQuery: true };
            }
            try {
               // The new copy loads beside the one served, which serves on
               // until it takes its place, and if its load fails or times
               // out. A build of the version may still be running on the
               // copy replaced: its connections are released once the build
               // settles.
               if (beside) {
                  const fresh = await versions.reloadBeside(
                     packageName,
                     versionId,
                     (previous) =>
                        this.releaseVersionCopy(
                           packageName,
                           versionId,
                           previous,
                        ),
                  );
                  // The environment closed while it loaded: its copies were
                  // released, and this one must not outlive it.
                  if (this.closed) versions.cache.evict(packageName, versionId);
                  return fresh;
               }
               const now = await versions.getLoaded(packageName, versionId);
               if (!now) {
                  throw new BadRequestError(
                     `Version ${versionId} of package ${packageName} is not published here.`,
                  );
               }
               if (this.closed) versions.cache.evict(packageName, versionId);
               return now.loaded;
            } finally {
               const slot = this.peekSlot(packageName, versionId);
               const recheck = slot?.inputs.recheck;
               if (slot && recheck) {
                  recheck.previous = undefined;
                  recheck.byQuery = undefined;
                  this.dropEmptyRecheck(slot);
               }
            }
         }),
      );
   }

   /**
    * The re-check a query runs when the warehouse rejects what it read (a
    * column or table that does not exist): at most once a minute per
    * version, in the background. Its findings carry the query's phase.
    */
   public recheckAfterQueryRejection(
      packageName: string,
      versionId: string,
   ): void {
      const slot = this.stateSlot(packageName, versionId);
      const last = slot.inputs.queryRecheck?.at;
      const now = Date.now();
      const interval =
         slot.inputs.queryRecheck?.interval ?? QUERY_RECHECK_INTERVAL_MS;
      if (last !== undefined && now - last < interval) return;
      slot.inputs.queryRecheck = { ...slot.inputs.queryRecheck, at: now };
      locks.detach(() =>
         this.recheckVersion(packageName, versionId, "query").catch((error) =>
            logger.warn("A query's re-check of a version's inputs failed", {
               packageName,
               versionId,
               code: errorCodeOf(error),
            }),
         ),
      );
   }

   /**
    * Check the named handles of a version again (docs/inputs.md, §6, "New
    * data arrived"): the internal entry point a producer's event calls. A
    * version re-checks every input it reads; `handles` is what changed.
    */
   public async recheckHandles(
      packageName: string,
      versionId: string,
      handles: readonly { connectionName: string; handle: string }[],
   ): Promise<void> {
      if (handles.length === 0) return;
      await this.recheckVersion(packageName, versionId, "handles");
   }

   // Each version re-checked on Publisher's own timer while it holds a
   // refusal a missing table made (docs/inputs.md, §4, "On Publisher's own
   // timer") keeps it on its slot (`inputs.refusedRecheck`): the copy it was
   // scheduled for, held weakly, how many re-checks in a row found it still
   // refused, and the timer; and the attempt of one under way
   // (`inputs.refusedCarried`), which the copy it loads carries on.
   /**
    * Whether `loaded` is re-checked on the timer: it holds a refusal a
    * missing table made, found by this server's own check, it loaded
    * unchecked because the contract store could not be read, or its plan
    * left a source out because the session broker turned away the catalog
    * read of a table it reads (`upstream_check_incomplete`).
    */
   private needsTimedRecheck(loaded: Package): boolean {
      return (
         holdsTableRefusal(loaded) ||
         loaded.inputCheckUnfinished() ||
         loaded.bindingFacts.storeUnread ||
         holdsIncompleteUpstreamCheck(loaded)
      );
   }
   /**
    * Each unversioned package whose plan left a source out as
    * `upstream_check_incomplete`, with how many timed re-derivations found it
    * still so and the next one's timer: a version is re-checked instead
    * ({@link needsTimedRecheck}).
    */
   private readonly incompleteUpstreamRefreshes = new WeakMap<
      Package,
      { attempt: number; timer: ReturnType<typeof setTimeout> }
   >();

   /**
    * Re-derive `pkg`'s plan on Publisher's own timer, backed off as the timed
    * re-check is, while it is the unversioned copy served and its plan left a
    * source out because the session broker turned away an upstream catalog
    * read (`upstream_check_incomplete`): the re-derivation reads that table
    * again and plans the source once it can. A version is re-checked by
    * {@link scheduleRefusedRecheck} instead.
    */
   private scheduleIncompleteUpstreamRefresh(pkg: Package): void {
      const prior = this.incompleteUpstreamRefreshes.get(pkg);
      if (prior) clearTimeout(prior.timer);
      if (
         pkg.getVersionId() !== undefined ||
         this.closed ||
         this.planRefreshes.isClosed() ||
         !holdsIncompleteUpstreamCheck(pkg)
      ) {
         this.incompleteUpstreamRefreshes.delete(pkg);
         return;
      }
      const attempt = prior ? prior.attempt + 1 : 0;
      const timer = setTimeout(
         () => {
            if (this.planRefreshes.isClosed() || !this.isLoadedCopy(pkg)) {
               return;
            }
            pkg.markBuildPlanStale();
            const again = () => this.scheduleIncompleteUpstreamRefresh(pkg);
            locks.detach(() =>
               trackBackgroundWork(() =>
                  pkg.refreshBuildPlan({
                     keepOnFailure: true,
                     isStale: () => this.servesOlderModel(pkg),
                     install: this.planInstallerFor(pkg),
                  }),
               ).then(again, again),
            );
         },
         refusedRecheckDelay(
            attempt,
            this.refusedRecheckBaseMs,
            this.refusedRecheckMaxMs,
         ),
      );
      timer.unref?.();
      this.incompleteUpstreamRefreshes.set(pkg, { attempt, timer });
   }

   /**
    * Start or stop `pkg`'s timer for a plan that leaves a source out as
    * `upstream_check_incomplete`, after its plan was derived again: a
    * version's timed re-check, or an unversioned package's re-derivation.
    */
   private reconcileIncompleteUpstream(pkg: Package): void {
      const versionId = pkg.getVersionId();
      if (versionId === undefined) {
         if (this.resident(pkg.getPackageName()) === pkg) {
            this.scheduleIncompleteUpstreamRefresh(pkg);
         }
         return;
      }
      this.reconcileRefusedRecheck(pkg.getPackageName(), pkg);
   }

   /** The timed re-checks running now, the sweep's included: at most {@link REFUSED_RECHECK_CONCURRENCY}. */
   private timedRechecksRunning = 0;
   /**
    * The opt-in sweep's interval (`inputs.recheckSweepSeconds`), in ms: every
    * loaded version holding no refusal the timer follows is re-checked this
    * often, by the timed re-check's path ({@link scheduleRefusedRecheck}).
    * 0 is off.
    */
   private recheckSweepMs = settings.get("inputs.recheckSweepSeconds") * 1000;
   /** The first re-check's delay, doubled each time one finds the table still refused. */
   private refusedRecheckBaseMs = REFUSED_RECHECK_BASE_MS;
   /** The most a re-check of refused tables waits. */
   private refusedRecheckMaxMs = REFUSED_RECHECK_MAX_MS;

   /**
    * Re-check `loaded`, a version's copy now served, on a timer while it
    * holds a refusal a missing table made, so the version
    * heals with no host action once the table is back, or while its last
    * check did not finish, or it loaded unchecked because the contract store
    * could not be read. Backed off: each
    * re-check that finds it still refused doubles the wait, up to
    * {@link REFUSED_RECHECK_MAX_MS}. A copy with no such refusal stops it,
    * unless the opt-in sweep is on ({@link recheckSweepMs}): then it is
    * re-checked every sweep interval, so drift no query hit is found.
    */
   private scheduleRefusedRecheck(
      packageName: string,
      loaded: Package,
      backOff = true,
   ): void {
      const versionId = loaded.getVersionId();
      if (versionId === undefined) return;
      const slot = this.stateSlot(packageName, versionId);
      const prior = slot.inputs.refusedRecheck;
      if (prior) clearTimeout(prior.timer);
      const carried = slot.inputs.refusedCarried;
      slot.inputs.refusedCarried = undefined;
      const refused = this.needsTimedRecheck(loaded);
      // The sweep re-checks a copy the refused-table timer does not follow.
      const sweep = !refused && this.recheckSweepMs > 0;
      if (
         this.closed ||
         this.planRefreshes.isClosed() ||
         (!refused && !sweep)
      ) {
         slot.inputs.refusedRecheck = undefined;
         this.settleSlots(packageName);
         return;
      }
      // A sweep has no backoff; a refusal it finds starts the timer's at 0.
      const last = prior?.sweep ? undefined : (prior?.attempt ?? carried);
      const attempt = sweep
         ? 0
         : last === undefined
           ? 0
           : backOff
             ? last + 1
             : last;
      const delay = sweep
         ? refusedRecheckDelay(0, this.recheckSweepMs, this.recheckSweepMs)
         : refusedRecheckDelay(
              attempt,
              this.refusedRecheckBaseMs,
              this.refusedRecheckMaxMs,
           );
      const copy = new WeakRef(loaded);
      const due = () => {
         const served = copy.deref();
         // The version unloaded, or another copy took its place (which
         // schedules its own): nothing to re-check here.
         if (
            !served ||
            this.versionService?.cache.peek(packageName, versionId) !== served
         ) {
            const now = this.peekSlot(packageName, versionId);
            if (now?.inputs.refusedRecheck?.copy === copy) {
               now.inputs.refusedRecheck = undefined;
            }
            return;
         }
         // At most REFUSED_RECHECK_CONCURRENCY at once in the environment:
         // one more waits its turn, at the same step of its backoff. A sweep
         // leaves one of them to a refused version's re-check, so a sweep
         // over many healthy versions never holds a refusal's heal back.
         const cap = sweep
            ? REFUSED_RECHECK_CONCURRENCY - 1
            : REFUSED_RECHECK_CONCURRENCY;
         if (this.timedRechecksRunning >= cap) {
            this.scheduleRefusedRecheck(packageName, served, false);
            return;
         }
         // The copy the re-check loads schedules the next one as it serves;
         // a re-check that failed leaves this copy serving, tried again later.
         if (!sweep) {
            this.stateSlot(packageName, versionId).inputs.refusedCarried =
               attempt;
         }
         this.timedRechecksRunning++;
         const running = this.recheckVersion(
            packageName,
            versionId,
            sweep ? "sweep" : "timer",
            served,
         );
         void running.then(
            (now) => {
               this.timedRechecksRunning--;
               // The copy it loaded keeps a timer while it still refuses,
               // even if its served notice (which waits on reading
               // `latest`) never comes.
               if (
                  this.versionService?.cache.peek(packageName, versionId) !==
                  now
               ) {
                  return;
               }
               if (now === served) {
                  // Checked in place: still refused, it waits longer.
                  this.scheduleRefusedRecheck(packageName, now);
               } else {
                  this.reconcileRefusedRecheck(packageName, now);
               }
            },
            () => this.timedRechecksRunning--,
         );
         void running.catch((error) => {
            // The copy it was scheduled for left service before the
            // re-check reached it: nothing to re-check.
            if (error instanceof StaleRecheckError || this.closed) return;
            logger.warn(
               sweep
                  ? "A sweep's re-check of a version's inputs failed"
                  : "A timed re-check of a version's refused inputs failed",
               {
                  packageName,
                  versionId,
                  code: errorCodeOf(error),
               },
            );
            if (
               this.versionService?.cache.peek(packageName, versionId) ===
               served
            ) {
               this.scheduleRefusedRecheck(packageName, served);
            }
         });
      };
      // Not in the scope of the check or load that sets it, which may be cut.
      const timer = outsideAnyLoad(() => setTimeout(due, delay));
      timer.unref?.();
      slot.inputs.refusedRecheck = { copy, attempt, timer, sweep };
   }

   /**
    * Start, keep or stop `loaded`'s timed re-check as its verdicts stand
    * now, while it is the copy served: one holding a missing table's refusal
    * keeps the timer it has, or gets one; one that holds none has its timer
    * stopped, or, with the sweep on, keeps or gets the sweep's.
    */
   private reconcileRefusedRecheck(packageName: string, loaded: Package): void {
      const versionId = loaded.getVersionId();
      if (versionId === undefined) return;
      if (this.versionService?.cache.peek(packageName, versionId) !== loaded) {
         return;
      }
      const entry = this.peekSlot(packageName, versionId)?.inputs
         .refusedRecheck;
      const refused = this.needsTimedRecheck(loaded);
      if (!refused) {
         const slot = this.peekSlot(packageName, versionId);
         if (slot) slot.inputs.refusedCarried = undefined;
         if (this.recheckSweepMs <= 0) {
            this.stopRefusedRecheck(packageName, versionId, loaded);
            return;
         }
      }
      // The timer it has, if it is this copy's and of the kind it needs: a
      // refusal found or healed in place moves it between the two.
      if (
         entry &&
         entry.copy.deref() === loaded &&
         (entry.sweep ?? false) === !refused
      ) {
         return;
      }
      this.scheduleRefusedRecheck(packageName, loaded);
   }

   /** Stop `loaded`'s timed re-check: it no longer serves. */
   private stopRefusedRecheck(
      packageName: string,
      versionId: string,
      loaded: Package,
   ): void {
      const slot = this.peekSlot(packageName, versionId);
      const entry = slot?.inputs.refusedRecheck;
      if (slot && entry && entry.copy.deref() === loaded) {
         clearTimeout(entry.timer);
         slot.inputs.refusedRecheck = undefined;
      }
   }

   /**
    * The generation of the binding record a version has applied (docs/
    * inputs.md, §3, I13), or null when none has been applied here since the
    * server started. A refusal or heal this server reaches itself (a load,
    * a re-check) is reported beside it, so its host can record it.
    */
   public appliedGenerationOf(
      packageName: string,
      versionId: string,
   ): number | null {
      return (
         this.peekSlot(packageName, versionId)?.inputs.appliedGeneration ?? null
      );
   }

   /**
    * A version's `contentHash`, for its `/status` entry and its status read:
    * the loaded copy's own (`contentOf`), never its row's, since a version
    * deleted and published again can have a row for other content than the
    * copy still in memory; the row's when no copy is loaded. Nothing for a
    * loaded copy whose hash was not recorded: a guess would hide that case.
    */
   private contentHashField(
      row: { contentHash: string } | undefined,
      loaded: Package | undefined,
   ): { contentHash?: string } {
      const contentHash = loaded
         ? this.contentHashOf(loaded)
         : row?.contentHash;
      return contentHash === undefined ? {} : { contentHash };
   }

   /** The `contentHash` a loaded version's copy was loaded from; undefined for a package without versions. */
   public contentHashOf(loaded: Package): string | undefined {
      return this.contentOf.get(loaded);
   }

   /**
    * Why a published version is not loaded, for its `/status` entry and its
    * status read; nothing while it is. `archived`, which never loads, first;
    * then what the cache last saw happen to it (its load failed, memory
    * pressure unloaded it, a failed rebind took it out of service); else
    * `not_requested`, which loads when a request next names it.
    */
   private notLoadedFields(
      row: { packageName: string; versionId: string; archived: boolean },
      loaded: boolean,
   ): { notLoadedReason?: ApiNotLoadedReason; notLoadedMessage?: string } {
      if (loaded) return {};
      if (row.archived) {
         return {
            notLoadedReason: "archived",
            notLoadedMessage:
               "The version is archived, so it is never loaded. Unarchive it to serve it.",
         };
      }
      const cause = this.versionService?.cache.notLoadedCause(
         row.packageName,
         row.versionId,
      );
      switch (cause?.kind) {
         case "load_failed":
            return {
               notLoadedReason: "load_failed",
               notLoadedMessage: `The version's last load failed; a request that names it tries again. ${errorText(cause.error)}`,
            };
         case "bind_failed":
            return {
               notLoadedReason: "bind_failed",
               notLoadedMessage: `The version was taken out of service because its serve bindings could not be bound again; a request that names it loads it again. ${errorText(cause.error)}`,
            };
         case "memory_unloaded":
            return {
               notLoadedReason: "memory_unloaded",
               notLoadedMessage:
                  "The version was unloaded under memory pressure. It loads again when a request next names it.",
            };
         default:
            return {
               notLoadedReason: "not_requested",
               notLoadedMessage:
                  "The version has not been loaded since the server started. It loads when a request next names it.",
            };
      }
   }

   /** A `/status` version entry's `appliedGeneration`, when one is applied. */
   private appliedGenerationField(
      packageName: string,
      versionId: string,
   ): { appliedGeneration?: number } {
      const generation = this.appliedGenerationOf(packageName, versionId);
      return generation !== null ? { appliedGeneration: generation } : {};
   }

   /**
    * A host's push of a version's binding record (docs/inputs.md, §3, I13),
    * under the version's lock: refuse and heal are flags on the copy served,
    * set with no reload and no recompile. `loaded` is a copy of the version
    * the caller loaded, whose contract names the handles a record may set
    * when no copy is served by the time the lock is held. A push no newer
    * than the applied generation is refused (409) and applies nothing.
    * Returns the copy served, or `loaded`.
    */
   public async pushBindingRecord(
      packageName: string,
      versionId: string,
      record: BindingRecord,
      loaded: Package,
      /**
       * The version row the caller resolved `loaded` from: under the lock,
       * the push applies only to that same published instance, never to
       * one archived, deleted or published again while it waited.
       */
      resolved?: { contentHash: string; createdAt: Date },
   ): Promise<Package> {
      const versions = this.versionService;
      if (!versions) {
         throw new BadRequestError(
            `Package ${packageName} has no published versions.`,
         );
      }
      return versions.withVersionLockForWrite(
         packageName,
         versionId,
         async () => {
            // A package delete takes the package's lock, not this one: one that
            // forgets the package's records while the row is read here would
            // otherwise see this push recreate them for a version now gone.
            const retiredBefore =
               this.packageRecordsRetired.get(packageName) ?? 0;
            const now = await versions.getVersion(packageName, versionId);
            if (
               (this.packageRecordsRetired.get(packageName) ?? 0) !==
               retiredBefore
            ) {
               throw new PackageVersionError(
                  "VERSION_NOT_FOUND",
                  `Version ${versionId} of package ${packageName} was deleted while the push waited; its binding record was not applied.`,
               );
            }
            if (now.archived) {
               throw new PackageVersionError(
                  "VERSION_ARCHIVED",
                  `Version ${versionId} of package ${packageName} was archived; its binding record was not applied.`,
               );
            }
            if (
               resolved &&
               (now.contentHash !== resolved.contentHash ||
                  now.createdAt.getTime() !== resolved.createdAt.getTime())
            ) {
               throw new PackageVersionError(
                  "VERSION_CONFLICT",
                  `Version ${versionId} of package ${packageName} was published again while the push waited; push the record again.`,
               );
            }
            this.applyBindingRecord(
               packageName,
               versionId,
               record,
               "push",
               loaded,
               now.contentHash,
            );
            return versions.cache.peek(packageName, versionId) ?? loaded;
         },
      );
   }

   /**
    * Apply a binding record to a version (docs/inputs.md, §3, I13 and I16),
    * holding its lock: its verdicts on the copy served (or on `copy`, the one
    * a placement is about to serve), and on the verdicts a later load of the
    * version keeps for a check that does not finish; then its generation.
    * A record no newer than the applied generation is stale: a push answers
    * 409, and a placement's is passed over, the newer record standing. A
    * record naming a handle the version does not read, or a binding-target
    * change, is refused (400) before anything is applied.
    */
   private applyBindingRecord(
      packageName: string,
      versionId: string,
      record: BindingRecord,
      mode: "push" | "placement",
      copy: Package | undefined,
      /** The version's content, when the caller holds its row. */
      contentHash?: string,
   ): void {
      const inputs = this.peekSlot(packageName, versionId)?.inputs;
      const applied = inputs?.appliedGeneration;
      if (applied !== undefined && record.generation <= applied) {
         if (mode === "push") {
            // A retry of the push applied (the same record, at the generation
            // applied): it is applied already, so nothing changes.
            if (
               record.generation === applied &&
               inputs?.appliedRecordDigest === bindingRecordDigest(record)
            ) {
               logger.info(
                  "A binding record already applied was pushed again; nothing changes",
                  { packageName, versionId, generation: record.generation },
               );
               return;
            }
            throw new InputsGenerationStaleError(applied, record.generation);
         }
         logger.info(
            "A placement's binding record is older than the one applied; the applied one stands",
            {
               packageName,
               versionId,
               generation: record.generation,
               appliedGeneration: applied,
            },
         );
         return;
      }
      const served = this.versionService?.cache.peek(packageName, versionId);
      // The copy served, the one a placement is about to serve, and one a
      // load accepted that has not reached the cache yet.
      const slot = this.stateSlot(packageName, versionId);
      const pending = slot.copies.accepted?.deref();
      const targets = [
         ...new Set(
            [pending, served, copy].filter(
               (p): p is Package => p !== undefined,
            ),
         ),
      ];
      // A version placed with no contract (a host's, before its capture
      // load) holds no handle a record can name: a placement's record is
      // passed over, as a stale one is, and the placement serves live. A
      // push is still refused (400).
      // The copy the placement is about to serve decides, when it names one.
      if (
         mode === "placement" &&
         (copy ?? targets[0])?.getInputContract() === undefined
      ) {
         logger.warn(
            "A placement's binding record was passed over: the version has no input contract",
            { packageName, versionId, generation: record.generation },
         );
         // And on /status, beside the version's other findings, on this
         // copy and on each later load of the version.
         const at = new Date();
         for (const target of targets) {
            target.notePassedOverRecord(record.generation, at);
         }
         slot.inputs.passedOverGeneration = record.generation;
         return;
      }
      const at = new Date();
      const verdicts = recordVerdicts(
         record,
         targets[0]?.getInputContract(),
         at,
      );
      let appliedTo: Package | undefined;
      for (const target of targets) {
         if (target.applyRecordedVerdicts(verdicts, at)) appliedTo ??= target;
      }
      // A heal the record set on the copy served stops its timed re-check.
      // A refusal it set starts none: the host owns it (holdsTableRefusal).
      if (served) this.reconcileRefusedRecheck(packageName, served);
      // Kept for the content they were set on: the version's, or the one
      // its last load reached them for.
      const prior = slot.inputs.lastVerdicts;
      const forContent = contentHash ?? prior?.contentHash;
      // A refusal stands until a newer record heals it: every later load of
      // the version applies it again over its own check.
      const held = slot.inputs.hostRefusals;
      const refusals = new Map(
         held && held.contentHash === forContent ? held.verdicts : [],
      );
      for (const [k, v] of verdicts) {
         if (v.verdict === "refused") refusals.set(k, v);
         else refusals.delete(k);
      }
      slot.inputs.hostRefusals =
         refusals.size > 0
            ? { contentHash: forContent, verdicts: refusals }
            : undefined;
      if (appliedTo) {
         const now = appliedTo.getInputVerdicts();
         if (now) {
            slot.inputs.lastVerdicts = {
               contentHash: forContent,
               verdicts: now,
            };
         }
      } else if (inputCheckMode() === "enforce") {
         // No copy to set them on: the next load keeps them.
         const kept = new Map(
            prior && prior.contentHash === forContent ? prior.verdicts : [],
         );
         // A host's refusal over the server's own keeps it beneath.
         for (const [k, v] of verdicts) {
            kept.set(k, coverVerdict(v, kept.get(k)));
         }
         slot.inputs.lastVerdicts = { contentHash: forContent, verdicts: kept };
      }
      slot.inputs.appliedGeneration = record.generation;
      slot.inputs.appliedRecordDigest = bindingRecordDigest(record);
      slot.inputs.passedOverGeneration = undefined;
      logger.info("Applied a version's binding record", {
         packageName,
         versionId,
         mode,
         generation: record.generation,
         refusedInputs: [...verdicts.values()].filter(
            (v) => v.verdict === "refused",
         ).length,
      });
   }

   /**
    * Check a placement's or a manifest bind's binding record against
    * `loaded`'s contract, applying nothing ({@link applyBindingRecord}'s
    * 400s). A record no newer than the applied generation is passed over.
    */
   private checkBindingRecord(
      packageName: string,
      versionId: string,
      record: BindingRecord,
      loaded: Package,
   ): void {
      const applied = this.peekSlot(packageName, versionId)?.inputs
         .appliedGeneration;
      if (applied !== undefined && record.generation <= applied) return;
      // Passed over by the apply as well (applyBindingRecord).
      if (loaded.getInputContract() === undefined) return;
      recordVerdicts(record, loaded.getInputContract(), new Date());
   }

   /**
    * Apply the refusals `version`'s binding records set to `loaded` again,
    * after a load's or a re-check's own check: that check reads each input
    * fresh and would heal a handle the host refused, while the version still
    * reports the generation that refused it. A host's heal is not applied
    * again: a handle this server's own check refuses stays refused.
    */
   private reapplyHostRefusals(
      packageName: string,
      version: { versionId: string; contentHash?: string },
      loaded: Package,
   ): void {
      const held = this.peekSlot(packageName, version.versionId)?.inputs
         .hostRefusals;
      if (
         !held ||
         (held.contentHash !== undefined &&
            held.contentHash !== version.contentHash)
      ) {
         return;
      }
      loaded.applyRecordedVerdicts(held.verdicts, new Date());
   }

   /**
    * Forget what this server holds of a version's binding record: its
    * applied generation, the verdicts a later load keeps, and its compiled
    * copy. For a version whose row is gone, or a publish refused before its
    * row was written, so a retry of that publish applies its record again.
    */
   private forgetBindingRecord(packageName: string, versionId: string): void {
      this.applyToSlot(packageName, versionId, { type: "recordDiscarded" });
   }

   /** {@link forgetBindingRecord} for every version of `packageName`. */
   private forgetPackageBindingRecords(packageName: string): void {
      this.packageRecordsRetired.set(
         packageName,
         (this.packageRecordsRetired.get(packageName) ?? 0) + 1,
      );
      this.applyToVersionSlots(packageName, { type: "packageRetired" });
   }

   /** `/status` `degraded` for this environment's loaded versions (docs/inputs.md, §6). */
   public degradedForStatus(): {
      package: string;
      versionId: string;
      refused: { source: string; code: string; findingId: string }[];
      hiddenRefused: number;
      refusedInputs: number;
      appliedGeneration?: number;
   }[] {
      return (this.versionService?.cache.entries() ?? []).flatMap(
         ([packageName, versionId, loaded]) => {
            const degraded = loaded.degradedForStatus();
            const generation = this.appliedGenerationOf(packageName, versionId);
            return degraded
               ? [
                    {
                       package: packageName,
                       versionId,
                       ...degraded,
                       ...(generation !== null
                          ? { appliedGeneration: generation }
                          : {}),
                    },
                 ]
               : [];
         },
      );
   }

   /** How many inputs of this environment's loaded versions are refused. */
   public refusedInputCount(): number {
      let n = 0;
      for (const [, , loaded] of this.versionService?.cache.entries() ?? []) {
         n += loaded.refusedInputCount();
      }
      return n;
   }

   /**
    * The `detectedAt` `/status` last reported for each bound-manifest entry
    * finding (`load-table-entry-missing`, `load-table-entry-declined`), by
    * its id: a new copy finds it again, and its first time is kept. Holds
    * only what the last read reported.
    */
   private bindEntryFoundAt = new Map<string, string>();

   /** `/status` `inputFindings` for this environment's loaded versions. */
   public inputFindingsForStatus(): {
      package: string;
      versionId: string;
      findings: LoadFinding[];
   }[] {
      // Read off the copies the cache holds: a version is reported only
      // while an accepted copy of it is served (a refused publish's copy
      // never enters the cache; an evicted or deleted one leaves it).
      const since = new Map<string, string>();
      const reported = (this.versionService?.cache.entries() ?? []).flatMap(
         ([packageName, versionId, loaded]) => {
            const findings = loaded.getInputFindings().map((f) => {
               if (!BIND_ENTRY_CODES.has(f.code)) return statusFinding(f);
               // Held from the first read that found it, across the copies
               // a re-check or a sweep loads, while every read finds it.
               const at = this.bindEntryFoundAt.get(f.id) ?? f.detectedAt;
               since.set(f.id, at);
               return statusFinding({ ...f, detectedAt: at });
            });
            return findings.length > 0
               ? [{ package: packageName, versionId, findings }]
               : [];
         },
      );
      this.bindEntryFoundAt = since;
      return reported;
   }

   /**
    * Record where a version's host keeps its input contract, named on a bind
    * or a reload (docs/inputs.md, §2): read now, so a location that does not
    * hold a contract is refused, and read in place of capturing at the
    * version's next load. A server with no store keeps none. Returns what
    * puts the version's row back as it was, for a caller whose request fails
    * after the location is recorded.
    */
   public async recordVersionContractLocation(
      packageName: string,
      version: { versionId: string; contentHash: string },
      location: string,
      /** Already checked and read by the caller, which need not be again. */
      validated = false,
   ): Promise<() => Promise<void>> {
      if (!validated) {
         await this.readContractLocationFor(location);
      }
      const store = this.contractStore;
      const environmentId = this.boundEnvironmentId;
      if (!store || environmentId === null) return async () => {};
      const previous = await store.getVersionContract(
         environmentId,
         packageName,
         version.versionId,
      );
      // The verdicts kept for the location in force: a load against this
      // one replaces them, and a restore puts them back with it.
      const previousVerdicts = this.peekSlot(packageName, version.versionId)
         ?.inputs.lastVerdicts;
      await store.setVersionContractLocation(
         environmentId,
         packageName,
         version.versionId,
         location,
         version.contentHash,
      );
      // Restores only what this request wrote: a row that names another
      // location now holds a newer write, which is never undone, and a row a
      // capture filled since keeps its contract.
      return async () => {
         const current = await store.getVersionContract(
            environmentId,
            packageName,
            version.versionId,
         );
         if (!current || current.contractLocation !== location) return;
         const slot = previousVerdicts
            ? this.stateSlot(packageName, version.versionId)
            : this.peekSlot(packageName, version.versionId);
         if (slot) slot.inputs.lastVerdicts = previousVerdicts;
         if (previous === null && current.contract === null) {
            await store.deleteVersionContract(
               environmentId,
               packageName,
               version.versionId,
            );
            return;
         }
         await store.setVersionContractLocation(
            environmentId,
            packageName,
            version.versionId,
            previous?.contractLocation ?? null,
            previous?.contentHash ?? version.contentHash,
         );
      };
   }

   /**
    * The contract at `location`, which must be under this environment's
    * package storage or a `contractLocationRoots` root
    * (`assertContractLocationAllowed`): read at the path that was checked.
    * Anything else is a 400.
    */
   public async readContractLocationFor(
      location: string,
   ): Promise<LocationContract> {
      const resolved = await assertContractLocationAllowed(location, {
         storageRoot: this.environmentPath,
         roots: settings.get("contractLocationRoots"),
      });
      return readContractLocation(resolved);
   }

   /**
    * A reload's input-contract requests for one published version (docs/
    * inputs.md, §2): record the `contractLocation` its host names, then,
    * with `strict`, run the capture load; a capture that fails puts the
    * previous location back. Under the package's lock and then the
    * version's (the order a publish takes them), so a record, a capture and
    * its restore never interleave with another reload's, a manifest bind's
    * or a placement's write of the same version's location.
    */
   public async reloadVersionInputs(
      packageName: string,
      version: { versionId: string; contentHash: string; hostOwned: boolean },
      inputs: { strict?: boolean; contractLocation?: string },
   ): Promise<ReturnType<Package["inputsAnswer"]>> {
      const versions = this.versionService;
      const locked = <T>(fn: () => Promise<T>): Promise<T> =>
         this.withPackageLock(packageName, () =>
            versions
               ? versions.withVersionLockForWrite(
                    packageName,
                    version.versionId,
                    fn,
                 )
               : fn(),
         );
      return locked(async () => {
         // Re-read under the locks: a version deleted and published again
         // under the same id while this request waited is other content,
         // and a location named for the content resolved before is not its.
         if (versions) {
            const now = await versions.getVersion(
               packageName,
               version.versionId,
            );
            if (now.contentHash !== version.contentHash) {
               throw new ConflictError(
                  `Version ${version.versionId} of package ${packageName} was published again while this reload waited; send it again.`,
               );
            }
         }
         const restoreLocation = inputs.contractLocation
            ? await this.recordVersionContractLocation(
                 packageName,
                 version,
                 inputs.contractLocation,
              )
            : undefined;
         if (!inputs.strict) return {};
         try {
            return await this.captureVersionContractLocked(
               packageName,
               version,
            );
         } catch (error) {
            await restoreLocation?.().catch((restoreError) =>
               logger.error(
                  "Could not restore a version's contract location after its capture load failed",
                  {
                     packageName,
                     versionId: version.versionId,
                     error: restoreError,
                  },
               ),
            );
            throw error;
         }
      });
   }

   /**
    * A host's capture load (docs/inputs.md, §2 and §4): a one-time strict
    * load of a published version that has no contract yet, from its own
    * folder, which captures the contract and returns it, in both forms, for
    * the host to keep and name as `contractLocation` from then on. The
    * version being served is left as it is. A standalone version that
    * stored its own contract, with no location that reads, answers that
    * one, writing nothing. Refused for a version whose location reads, and for a
    * standalone one whose stored contract is for other content.
    */
   public async captureVersionContract(
      packageName: string,
      version: { versionId: string; contentHash: string; hostOwned: boolean },
   ): Promise<ReturnType<Package["inputsAnswer"]>> {
      // Under the package's lock, so two capture loads of one version
      // cannot both find no contract and both store one.
      return this.withPackageLock(packageName, () =>
         this.captureVersionContractLocked(packageName, version),
      );
   }

   /**
    * The input contract this server holds for a published version (docs/
    * inputs.md, §2, `GET …/versions/{v}/contract`): the one at the location
    * its host recorded for this content, while that reads (`host`); else,
    * for a version no host owns, the one this server captured and stored
    * for this content (`captured`); else null. A host's version (host-owned,
    * or bound to a manifest) never answers a stored capture: its contract is
    * the host's. As a capture load counts them, a recorded location that
    * holds no contract, or one no longer allowed, is none (item 26); a read
    * that failed otherwise (a timeout, the network) throws. A row for other
    * content, or a stored contract that does not decode, is none. Loads,
    * compiles and writes nothing: a recorded location is read as a bind
    * reads one.
    */
   public async storedVersionContract(
      packageName: string,
      version: {
         versionId: string;
         contentHash: string;
         hostOwned: boolean;
         manifestPath: string | null;
      },
   ): Promise<{
      origin: "host" | "captured";
      contract: DecodedContract["contract"];
   } | null> {
      const { versionId } = version;
      const stored = await this.storedContractOf(packageName, versionId);
      if (stored === "unread") {
         throw new Error(
            `Could not read whether version ${versionId} of package ${packageName} has a contract; retry.`,
         );
      }
      if (!stored || stored.contentHash !== version.contentHash) return null;
      if (stored.contractLocation) {
         try {
            const read = await this.readContractLocationFor(
               stored.contractLocation,
            );
            // A contract in a later format is none this release reads; one
            // that left inputs out answers what it read.
            if (read.contract !== undefined) {
               return { origin: "host", contract: read.contract };
            }
            logger.warn(
               "A version's recorded contract location holds a contract this release cannot read",
               { packageName, versionId },
            );
         } catch (error) {
            // Nothing there, not a contract, or a location no longer
            // allowed (a BadRequestError, CONTRACT_UNREADABLE included) is
            // no contract; any other failure is the server's, answered 500.
            if (!(error instanceof BadRequestError)) throw error;
            logger.warn(
               "A version's recorded contract location holds no contract",
               { packageName, versionId, code: errorCodeOf(error) },
            );
         }
      }
      // A host mark this server holds but could not write to the row is
      // the host's too.
      if (
         !ownerPolicy(rowOwner(version)).capturesContract ||
         version.manifestPath !== null ||
         !ownerPolicy(
            this.peekSlot(packageName, versionId)?.owner ?? STANDALONE,
         ).capturesContract
      ) {
         return null;
      }
      if (!stored.contract) return null;
      try {
         return {
            origin: "captured",
            contract: decodeContractInputs(JSON.parse(stored.contract))
               .contract,
         };
      } catch {
         return null;
      }
   }

   private async captureVersionContractLocked(
      packageName: string,
      version: { versionId: string; contentHash: string; hostOwned: boolean },
   ): Promise<ReturnType<Package["inputsAnswer"]>> {
      const { versionId } = version;
      const stored = await this.storedContractOf(packageName, versionId);
      if (stored === "unread") {
         throw new Error(
            `Could not read whether version ${versionId} of package ${packageName} has a contract; retry.`,
         );
      }
      // Checked before the version is loaded: a standalone version's first
      // load captures its contract, which is this request's capture, not
      // one it had before.
      const resident = this.versionService?.cache.peek(packageName, versionId);
      // A host's version has a contract once its host names where it keeps
      // it; until then a capture load may run again (its answer may have
      // been lost). Standalone, once one is stored.
      // A resident standalone copy that captured a contract the store never
      // kept (its write failed) is no baseline yet: kept now, strictly, and
      // answered, so a retry after storage recovers succeeds. That holds
      // over a row left for other content too: the copy captured over it
      // because it is not this version's, and stays resident, so no later
      // read of it loads, or writes, again.
      const storedForOtherContent =
         stored !== null &&
         stored !== undefined &&
         stored.contentHash !== version.contentHash;
      if (
         ownerPolicy(rowOwner(version)).capturesContract &&
         ((!stored?.contractLocation && !stored?.contract) ||
            storedForOtherContent) &&
         resident?.capturedInputContract() &&
         resident.getInputContract() !== undefined
      ) {
         await this.keepVersionContract(
            packageName,
            version,
            resident,
            undefined,
            true,
         );
         return resident.inputsAnswer();
      }
      // A stored contract that cannot be read is no contract: its capture
      // load is how it is captured again.
      const storedReadable =
         Boolean(stored?.contract) && decodesAsContract(stored!.contract!);
      // So is a recorded location that cannot be read now (decided item 26):
      // the version compiles live, unchecked, until this load captures it.
      // Only a location recorded for this content: one left by other
      // content (a version deleted and published again under its id) is
      // not this version's, as a load reads it (`versionContractFor`). One
      // this release cannot decode at all (a newer format) is no contract
      // either.
      const locationReadable =
         stored?.contractLocation && stored.contentHash === version.contentHash
            ? await this.readContractLocationFor(stored.contractLocation).then(
                 (read) => read.contract !== undefined,
                 () => false,
              )
            : false;
      // A standalone version that captured its own contract, with no
      // location named or one that cannot be read now: the capture load
      // answers the contract it stored, as a host's capture answers its own,
      // so a host can backfill it or recover a lost location. Nothing is
      // written, recompiled or re-baselined (item 26): it answers the same
      // until a location that reads is named.
      if (
         ownerPolicy(rowOwner(version)).capturesContract &&
         !locationReadable &&
         storedReadable &&
         stored!.contentHash === version.contentHash
      ) {
         const machine = JSON.parse(stored!.contract!) as {
            [key: string]: unknown;
         };
         const { contract } = decodeContractInputs(machine);
         return {
            inferredContracts: inferredContractsOf(contract),
            inputs: inputRowsOf(contract),
            // The machine form as stored, every input in it: a host keeps
            // it and names it, and a worker that reads it leaves out, and
            // says so, what it cannot decode, as this one did. The text
            // form and the rows are what this release read.
            contract: { ...contractForms(contract), schema: machine },
         };
      }
      // Once a location is recorded it is the version's contract, as a load
      // reads it (`versionContractFor`): a copy loaded does not count, so an
      // unreadable location with no stored capture is captured again.
      const hasContract =
         locationReadable ||
         (ownerPolicy(rowOwner(version)).capturesContract &&
            !stored?.contractLocation &&
            (storedReadable || resident?.getInputContract() !== undefined));
      // A stored contract captured from other content is not this
      // version's, and is never captured over (item 26).
      if (
         !locationReadable &&
         ownerPolicy(rowOwner(version)).capturesContract &&
         storedReadable &&
         stored!.contentHash !== version.contentHash
      ) {
         // A copy resident here that captured nothing (its load could not
         // read the store) is not loaded again by a read: only once it is
         // evicted, or the server restarts.
         const recovery = resident
            ? "The copy loaded here captured none, and loads again, capturing this content's in its place, only after this server restarts or evicts it; send the capture load again then"
            : "Load the version once (its load captures this content's contract in its place) and send the capture load again";
         throw new BadRequestError(
            `Version ${versionId} of package ${packageName} has a stored contract captured from other content, which is not this version's. ${recovery}, or name the version's contract with contractLocation.`,
         );
      }
      if (hasContract) {
         throw new BadRequestError(
            `Version ${versionId} of package ${packageName} already has a contract; strict=true reloads only a version with none.`,
         );
      }
      const served = (
         await this.versionService?.getLoaded(packageName, versionId)
      )?.loaded;
      if (!served) {
         throw new Error(
            `Version ${versionId} of package ${packageName} is not published here.`,
         );
      }
      // The load just above captured it (a standalone version's first load):
      // that is the capture, kept before it is answered. That load kept it
      // already unless its write failed: written once, strictly, only then.
      if (
         ownerPolicy(rowOwner(version)).capturesContract &&
         served.capturedInputContract() &&
         served.getInputContract() !== undefined
      ) {
         const kept = await this.storedContractOf(packageName, versionId);
         const keptAlready =
            kept !== "unread" &&
            kept?.contentHash === version.contentHash &&
            kept.contract === JSON.stringify(served.getInputContract());
         if (!keptAlready) {
            await this.keepVersionContract(
               packageName,
               version,
               served,
               undefined,
               true,
            );
         }
         return served.inputsAnswer();
      }
      // A second full compile of the version beside the copy it serves:
      // admitted as any load is, so memory pressure answers 503 (docs/
      // inputs.md, decided 2026-12-12). It queues for a package-load worker
      // like every load.
      this.assertCanAdmitNewPackage(
         packageName,
         "capture a version's input contract",
         false,
      );
      const capture = await Package.create(
         this.environmentName,
         packageName,
         served.getPackagePath(),
         () => this.malloyConfig.malloyConfig,
         false,
         {
            dryRun: true,
            versionId,
            extracts: this.extractEnvironment(),
            refreshSchemas: true,
            inputs: { capture: true },
         },
      );
      try {
         const answer = capture.inputsAnswer();
         // A capture its findings refused (a declared type the check cannot
         // declare): the author's to fix, answered with them, never as a
         // server failure.
         const findings = capture
            .getInputFindings()
            .filter((f) => f.code === "load-input-type-unchecked");
         if (!answer.contract && findings.length > 0) {
            throw new InputsRefusedError(findings.map(statusFinding), {
               message: `Version ${versionId} of package ${packageName} loaded, but no contract could be captured: ${findings
                  .map((f) => `${f.message} ${f.why}`)
                  .join(" ")}`,
               suggestions: [
                  "The model declares a type for an input that the binding check cannot verify, so no contract could be captured. The findings name the input and its columns.",
                  "The package author must change that declaration to types the check can verify, then publish a new version. Sending the capture load again answers the same.",
               ],
            });
         }
         if (!answer.contract) {
            throw new Error(
               `Version ${versionId} of package ${packageName} loaded, but no contract was captured.`,
            );
         }
         // The host keeps a host's version's contract; this server keeps a
         // standalone one.
         if (ownerPolicy(rowOwner(version)).capturesContract) {
            await this.keepVersionContract(
               packageName,
               version,
               capture,
               undefined,
               true,
            );
         }
         return answer;
      } finally {
         await Environment.releasePackageConnections(
            capture,
            `capture load of ${packageName} ${versionId}`,
         );
      }
   }

   /**
    * The input contract a version loads with (docs/inputs.md, §2): the one
    * its host keeps at a `contractLocation` (named on this placement, or on
    * an earlier placement, bind or reload), else the one this server stored
    * for the version's content. With neither, a standalone server's load
    * captures one; a version a host owns, or one placed naming a host's
    * manifest, is loaded live, since a worker never infers a host's contract
    * (the host's capture load does).
    */
   private async versionContractFor(
      packageName: string,
      version: {
         versionId: string;
         hostOwned: boolean;
         contentHash?: string;
         manifestPath: string | null;
      },
      contractLocation: string | undefined,
   ): Promise<{
      load: PackageLoadInputs;
      location?: string;
      /** The store could not be read: the copy compiles unchecked, and is re-checked on a timer. */
      storeUnread?: true;
   }> {
      // One the request names is the caller's: refused (400) when it is not
      // allowed or holds no contract, whatever the store holds.
      // One that holds a contract this release cannot decode, in part or
      // whole, compiles what it cannot read live, with a warning: a format
      // change, or a rollback across one, never refuses a placement.
      if (contractLocation !== undefined) {
         return {
            load: contractLoadInputs(
               await this.readContractLocationFor(contractLocation),
            ),
            location: contractLocation,
         };
      }
      const read = await this.storedContractOf(packageName, version.versionId);
      // A store that could not be read is not a version with no contract:
      // compile live, and capture nothing that would replace its contract.
      if (read === "unread") {
         return {
            load: {
               capture: false,
               unreadable: "the server's store could not be read",
            },
            storeUnread: true,
         };
      }
      const stored = read;
      // A recorded location is read only for the content it was recorded
      // for (a publish refused after its load leaves one behind).
      const recorded =
         stored?.contractLocation &&
         stored.contentHash !== null &&
         version.contentHash !== undefined &&
         stored.contentHash === version.contentHash
            ? stored.contractLocation
            : undefined;
      // One recorded earlier that cannot be read now compiles live, as
      // before contracts, and says so (observe mode).
      if (recorded !== undefined) {
         try {
            return {
               load: contractLoadInputs(
                  await this.readContractLocationFor(recorded),
               ),
               location: recorded,
            };
         } catch (error) {
            const cause = (error as { cause?: unknown }).cause;
            const unchecked =
               cause instanceof ContractTypeUncheckedError
                  ? [cause.unchecked]
                  : undefined;
            logger.warn(
               "A version's recorded contract location could not be read; it compiles live",
               {
                  packageName,
                  versionId: version.versionId,
                  code: errorCodeOf(error),
               },
            );
            // A location the roots no longer admit (a contractLocationRoots
            // change since it was recorded) says so, so an operator can tell
            // it from one that holds nothing.
            return {
               load: {
                  capture: false,
                  unreadable:
                     error instanceof ContractLocationNotAllowedError
                        ? "the location its host recorded is no longer one this server may read (it is outside its package storage and every contractLocationRoots root)"
                        : "the location its host recorded could not be read",
                  ...(unchecked ? { uncheckedTypes: unchecked } : {}),
               },
            };
         }
      }
      // A host's version (host-owned, or placed naming its manifest) is
      // held only to the contract its host keeps: a capture this server
      // stored for it (0.25.x captured on a host's cold placement) is not
      // read, and the version compiles live until a location is named.
      const hosts =
         !ownerPolicy(rowOwner(version)).capturesContract ||
         version.manifestPath !== null;
      if (hosts && stored?.contract) {
         logger.info(
            "A host's version has a contract this server captured; it is not read, and the version compiles live until its host names one",
            { packageName, versionId: version.versionId },
         );
      }
      if (
         !hosts &&
         stored?.contract &&
         (version.contentHash === undefined ||
            stored.contentHash === version.contentHash)
      ) {
         try {
            const { contract, skipped } = decodeContractInputs(
               JSON.parse(stored.contract),
            );
            return {
               load: {
                  contract,
                  ...(skipped.length > 0
                     ? { skippedInputs: skipped }
                     : { completes: true }),
               },
            };
         } catch (error) {
            const unchecked =
               error instanceof ContractTypeUncheckedError
                  ? [error.unchecked]
                  : undefined;
            // Never captured again on its own: a capture now would adopt
            // whatever changed since as the version's baseline (inputs.md,
            // decided 2026-12-12). It compiles live and says so; a reload
            // with strict=true captures it again.
            logger.warn(
               "A version's stored contract is unreadable; it compiles live, unchecked",
               {
                  packageName,
                  versionId: version.versionId,
                  error: errMessage(error),
               },
            );
            return {
               load: {
                  capture: false,
                  unreadable:
                     "the contract this server stored could not be read",
                  ...(unchecked ? { uncheckedTypes: unchecked } : {}),
               },
            };
         }
      }
      // A version that names a host's build manifest is the host's from its
      // placement on, before its row is marked (a placement loads with
      // `hostOwned: false`, the mark waiting on the manifest's bind): its
      // contract is the host's capture load's, never inferred here.
      // A host's version with no contract of its host's compiles live,
      // unchecked, and says so on every load (load-contract-absent), so a
      // reload, an eviction or a restart reports it again.
      return hosts
         ? {
              load: {
                 capture: false,
                 contractAbsent: stored?.contract
                    ? "capture_set_aside"
                    : "no_location",
              },
           }
         : { load: { capture: true } };
   }

   /** This server's row for the version's contract; none without a store, or on a failed read. */
   private async storedContractOf(
      packageName: string,
      versionId: string,
   ): Promise<StoredVersionContract | null | "unread"> {
      const store = this.contractStore;
      const environmentId = this.boundEnvironmentId;
      if (!store || environmentId === null) return null;
      try {
         return await store.getVersionContract(
            environmentId,
            packageName,
            versionId,
         );
      } catch (error) {
         logger.warn("Could not read a version's stored contract", {
            packageName,
            versionId,
            error: errMessage(error),
         });
         return "unread";
      }
   }

   /**
    * The contract `loaded`'s load captured, in the form the store keeps, for
    * a publish's commit to write with the version's row; undefined when it
    * captured none or this server keeps no contracts.
    */
   private capturedContractOf(
      loaded: Package,
   ): CapturedVersionContract | undefined {
      if (!this.contractStore || this.boundEnvironmentId === null) {
         return undefined;
      }
      const contract = loaded.getInputContract();
      if (!contract || !loaded.capturedInputContract()) return undefined;
      return {
         contract: JSON.stringify(contract),
      };
   }

   /**
    * Keep what a version's load settled about its contract: the location its
    * host named, or, standalone, the contract the load captured, for the
    * content it was captured from. A failed write is logged: the version
    * still serves, and its next load captures again. `strict` (a capture
    * load, whose answer promises a stored baseline) throws it instead.
    */
   private async keepVersionContract(
      packageName: string,
      version: { versionId: string; contentHash?: string },
      loaded: Package,
      location: string | undefined,
      strict = false,
   ): Promise<void> {
      const store = this.contractStore;
      const environmentId = this.boundEnvironmentId;
      if (!store || environmentId === null) return;
      try {
         if (location !== undefined) {
            await store.setVersionContractLocation(
               environmentId,
               packageName,
               version.versionId,
               location,
               version.contentHash ?? null,
            );
            return;
         }
         const contract = loaded.getInputContract();
         if (
            !contract ||
            !(loaded.capturedInputContract() || loaded.completedInputContract())
         ) {
            return;
         }
         await store.putCapturedVersionContract(
            environmentId,
            packageName,
            version.versionId,
            {
               contentHash: version.contentHash ?? null,
               contract: JSON.stringify(contract),
            },
         );
         this.storedCaptures.add(loaded);
      } catch (error) {
         if (strict) throw error;
         logger.warn("Could not keep a version's contract", {
            packageName,
            versionId: version.versionId,
            error: errMessage(error),
         });
      }
   }

   /**
    * Compile one published version from its own folder. Its files are never
    * removed on a failed load: they belong to the registry row (a failed
    * publish removes its own placement).
    */
   private async loadVersionPackage(
      packageName: string,
      versionPath: string,
      version: {
         versionId: string;
         manifestPath: string | null;
         sourceLocation: string | null;
         hostOwned: boolean;
         contentHash?: string;
         gitRef?: string | null;
         /** Its file manifest as published (`Version.fileManifest`). */
         fileManifest?: string | null;
      },
      refreshSchemas: boolean = false,
      contractLocation?: string,
      /** The version was accepted at publish, and no copy of it is loaded. */
      accepted = false,
      /** Loaded before a bind's lock: its manifest bind adopts nothing. */
      aheadOfBind = false,
      /** Loaded from its row: its inputs are checked once it serves. */
      registered = false,
   ): Promise<Package> {
      // A failed load names the version's files package-relative, as a
      // failed reload does, never this server's version folder.
      return withPackageRelativeErrors(versionPath, async () => {
         const inputs = await this.versionContractFor(
            packageName,
            version,
            contractLocation,
         );
         const lastCheck = await this.lastInputCheck(packageName, version);
         // Read the manifest while the version compiles, and compile it
         // once: its models hydrate over the database entries, so the bind
         // below binds them without the reload a bind after a plain load
         // would run. A read that fails is reported by that bind.
         // Never fetched under simulation, which binds no host manifest.
         const manifest =
            version.manifestPath && !simulationActive()
               ? this.credentialedOrFetched(
                    packageName,
                    version.versionId,
                    version.manifestPath,
                    () =>
                       this.fetchVersionManifest(
                          packageName,
                          version,
                          version.manifestPath!,
                       ),
                 )
               : undefined;
         manifest?.catch(() => undefined);
         // With no manifest, the generations this server's own runs bound,
         // read before the compile, so a bound generation outlasts an origin
         // that cannot be described (a standalone restart).
         let stored =
            manifest ||
            !ownerPolicy(
               this.versionOwner(packageName, version),
            ).bindingSources.has("run_store")
               ? undefined
               : declaredPackageScope(versionPath).then((scope) =>
                    this.storeExtractEntries(packageName, {
                       versionId: version.versionId,
                       ...(scope === "version"
                          ? { owned: version.versionId }
                          : {}),
                    }),
                 );
         // A compile started under a binding record a newer one superseded
         // never becomes active (docs/inputs.md, §9, item 30): compiled
         // again, under the record now applied.
         // The same holds for its owner (SD-I11): a compile started before a
         // host adopted the version may have read this server's store. The
         // slot holds the owner the row names (read, not a transition).
         const owned = rowOwner(version);
         if (isHostOwner(owned)) {
            this.stateSlot(packageName, version.versionId).owner = owned;
         }
         const ownerOf = () =>
            encodeOwner(
               this.peekSlot(packageName, version.versionId)?.owner ??
                  STANDALONE,
            );
         let loaded: Package | undefined;
         for (let attempt = 0; loaded === undefined; attempt++) {
            const startedUnder = this.peekSlot(packageName, version.versionId)
               ?.inputs.appliedGeneration;
            const ownerUnder = ownerOf();
            const compiled = await this.recordingVersionCompile(
               packageName,
               version,
               (onCompiled) =>
                  this.compileVersionCopy(
                     packageName,
                     versionPath,
                     version,
                     refreshSchemas,
                     {
                        ...inputs.load,
                        ...(registered ? { check: "later" as const } : {}),
                        ...(lastCheck ? { lastCheck } : {}),
                        // An accepted version with no copy serving here (or a new
                        // one a non-strict placement names) refuses a file that
                        // does not compile, with its importers, and serves the
                        // rest. A strict publish's load fails (docs/inputs.md, §5,
                        // decided item 27).
                        ...(accepted ? { refuseFailedModels: true } : {}),
                        ...(this.peekSlot(packageName, version.versionId)
                           ?.inputs.recheck?.byQuery
                           ? { phase: "query" as const }
                           : {}),
                        onCompiled,
                     },
                     manifest,
                     stored,
                  ),
            );
            const slot = this.stateSlot(packageName, version.versionId);
            const ownerChanged = ownerOf() !== ownerUnder;
            if (
               slot.inputs.appliedGeneration === startedUnder &&
               !ownerChanged
            ) {
               loaded = compiled;
               // What its stored tables' addresses fold for its files.
               compiled.useVersionFiles(
                  decodeVersionFiles(version.fileManifest),
               );
               // From here a record applied before the copy reaches the
               // cache is applied to it as well (applyBindingRecord).
               slot.copies.accepted = new WeakRef(compiled);
               break;
            }
            this.retireConnectionGeneration(
               `package ${packageName} version ${version.versionId} (superseded compile)`,
               () => compiled.releaseConnections(),
            );
            // Adopted by a host meanwhile: this server's store is not read.
            if (
               ownerChanged &&
               !ownerPolicy(slot.owner).bindingSources.has("run_store")
            ) {
               stored = undefined;
            }
            if (attempt >= MAX_SUPERSEDED_COMPILES - 1) {
               throw new CompileSupersededError(
                  `Version ${version.versionId} of package ${packageName} was sent newer binding records while it compiled, ${MAX_SUPERSEDED_COMPILES} times; send the request again.`,
               );
            }
            logger.info(
               "A version's compile was superseded by a newer binding record; it compiles again",
               {
                  packageName,
                  versionId: version.versionId,
                  startedUnder,
                  appliedGeneration: slot.inputs.appliedGeneration,
                  ownerChanged,
               },
            );
         }
         if (version.contentHash !== undefined) {
            this.contentOf.set(loaded, version.contentHash);
         }
         loaded.setLoadedContractLocation(inputs.location);
         loaded.setFetchedRef(version.sourceLocation, version.gitRef ?? null);
         // A record passed over for this version, still standing: reported
         // on this copy too, while it has no contract to apply one to.
         const passedOver = this.peekSlot(packageName, version.versionId)
            ?.inputs.passedOverGeneration;
         if (passedOver !== undefined && !loaded.getInputContract()) {
            loaded.notePassedOverRecord(passedOver, new Date());
         }
         // Unchecked only until the store reads again: the timed re-check
         // loads it again, with its backoff, rather than serving it
         // unchecked until its next load.
         if (inputs.storeUnread) loaded.bindingFacts.storeUnread = true;
         // A host's refusal stands over this load's own check until a newer
         // record heals it (an eviction's reload never heals it).
         this.reapplyHostRefusals(packageName, version, loaded);
         // Kept past an eviction, for the next load's check that does not
         // finish.
         this.keepVerdicts(packageName, version.versionId, loaded);
         // A manifest bind installed new models, whose inputs are checked
         // while this copy is the one served.
         loaded.setInputReadsListener(() => {
            // A host's refusal stands over what they start from too.
            this.reapplyHostRefusals(packageName, version, loaded);
            if (
               this.versionService?.cache.peek(
                  packageName,
                  version.versionId,
               ) === loaded
            ) {
               this.startInputCheck(packageName, version.versionId);
            }
         });
         // A query the warehouse rejects (a column or table gone) checks the
         // version's inputs again (docs/inputs.md, §4, "At query time").
         // Only while this copy is the one served: a late failure of a
         // retired copy says nothing of the copy that replaced it.
         loaded.setInputRecheck(() => {
            if (
               this.versionService?.cache.peek(
                  packageName,
                  version.versionId,
               ) === loaded
            ) {
               this.recheckAfterQueryRejection(packageName, version.versionId);
            }
         });
         // Only a location this request named: one read from the store is
         // already recorded, and writing it back could undo a newer one.
         await this.keepVersionContract(
            packageName,
            version,
            loaded,
            contractLocation,
         );
         this.attachDeploymentFacts(loaded);
         // The version's serving state lives on its registry row, not in its
         // immutable publisher.json: where it came from, which version it is,
         // and the manifest it is bound to.
         loaded.updateStoredMetadata({
            versionId: version.versionId,
            ...(version.sourceLocation
               ? { location: version.sourceLocation }
               : {}),
            manifestLocation: version.manifestPath,
         });
         // Marked by its row; one whose manifest binds below is marked by
         // that bind (markHostOwned).
         if (isHostOwner(this.versionOwner(packageName, version))) {
            loaded.materialization().markHostOwned();
         }
         if (aheadOfBind) this.copiesAheadOfBind.add(loaded);
         try {
            await this.bindManifestIfConfigured(loaded, manifest);
            await this.rebindServeBindingsFromLocalStore(loaded);
         } catch (error) {
            // The deadline refused the load in its binds, after the contract
            // it captured was stored: the timeout says that write stays, as
            // the version cache does for a load the deadline refuses after
            // it returns (retainedOnRefusal).
            if (
               error instanceof PackageLoadTimeoutError &&
               error.retained === undefined &&
               error.rolledBack === undefined &&
               this.storedCaptures.has(loaded)
            ) {
               throw new PackageLoadTimeoutError(
                  error.packageName,
                  error.phase,
                  error.setting,
                  error.limitMs,
                  storedCaptureRetained(version.versionId),
               );
            }
            throw error;
         }
         return loaded;
      });
   }

   /**
    * A version's failed compiles, by the error each threw, for a first publish
    * to keep (VersionHost.compileFailureOf): an error thrown outside the
    * compile, such as one that refuses the request, is not here.
    */
   private readonly failedVersionCompiles = new WeakMap<
      Error,
      FailedCompile | UnreadCompile
   >();

   /**
    * `compile`, its result written to the version's row, when it compiled
    * against the version's contract alone. Of any other, only whether it could
    * read everything is written; one that compiled every file also takes away
    * a failure recorded before, once its copy serves
    * ({@link dropEarlierFailure}). A version being published has no row yet:
    * its commit writes the result with it.
    */
   private async recordingVersionCompile(
      packageName: string,
      version: { versionId: string; contentHash?: string },
      compile: (
         onCompiled: (fromContract: boolean) => void,
      ) => Promise<Package>,
   ): Promise<Package> {
      // Unset while nothing was compiled, which leaves the row as it is.
      let fromContract: boolean | undefined;
      try {
         const compiled = await compile((alone) => {
            fromContract = alone;
         });
         const ended = compiled.getLastCompile();
         const live =
            ended !== undefined &&
            ended.result !== "unread" &&
            !compiled.compiledAgainstContract();
         await this.recordVersionCompile(
            packageName,
            version,
            live
               ? {
                    result: "read",
                    finishedAt: ended.finishedAt,
                    compiled: false,
                 }
               : ended,
         );
         if (live && ended.result === "succeeded") {
            this.compiledLive.set(compiled, {
               version,
               finishedAt: ended.finishedAt,
            });
         }
         return compiled;
      } catch (error) {
         const failed = loadCancelledByClient()
            ? undefined
            : compileFailureOf(error);
         if (failed && error instanceof Error) {
            this.failedVersionCompiles.set(error, failed);
            await this.recordVersionCompile(
               packageName,
               version,
               fromContract || failed.result === "unread"
                  ? failed
                  : fromContract === false
                    ? {
                         result: "read",
                         finishedAt: failed.finishedAt,
                         compiled: false,
                      }
                    : undefined,
            );
         }
         throw error;
      }
   }

   /** Copies that compiled every file, though not from their version's contract. */
   private readonly compiledLive = new WeakMap<
      Package,
      {
         version: { versionId: string; contentHash?: string };
         finishedAt: Date;
      }
   >();
   /** Writes of {@link dropEarlierFailure} under way: a list waits for them. */
   private readonly failureDrops = new Set<Promise<void>>();

   /**
    * `served` serves its version: when it compiled every file live, a failure
    * recorded before is no longer so. Not written as it compiles, since a copy
    * a refused bind loaded never serves and says nothing of the one that does.
    */
   private dropEarlierFailure(packageName: string, served: Package): void {
      const live = this.compiledLive.get(served);
      if (!live) return;
      this.compiledLive.delete(served);
      const drop = this.recordVersionCompile(packageName, live.version, {
         result: "read",
         finishedAt: live.finishedAt,
         compiled: true,
      });
      this.failureDrops.add(drop);
      void drop.then(() => this.failureDrops.delete(drop));
   }

   /** Never throws: a result that cannot be written is logged, and the next compile writes its own. */
   private async recordVersionCompile(
      packageName: string,
      version: { versionId: string; contentHash?: string },
      compile: LastCompile | ReadOutcome | undefined,
   ): Promise<void> {
      const environmentId = this.boundEnvironmentId;
      const { versionId, contentHash } = version;
      if (!compile || environmentId === null || contentHash === undefined) {
         return;
      }
      try {
         await this.packageLists!.recordVersionCompile(
            environmentId,
            packageName,
            { versionId, contentHash },
            compile,
         );
      } catch (error) {
         logger.warn("Could not record how a version's compile ended", {
            environmentName: this.environmentName,
            packageName,
            versionId,
            code: errorCodeOf(error),
            error: errMessage(error),
         });
      }
   }

   /**
    * Record how a compile of a package with no version ended, with what its
    * list entry names. The caller holds the package's lock, so a delete never
    * finds the row written back. Never throws, as {@link recordVersionCompile}.
    */
   private async recordPackageCompile(
      packageName: string,
      compile: LastCompile | UnreadCompile | undefined,
      loaded?: Package,
      /** Where a failed install came from. */
      installedFrom?: string | null,
   ): Promise<void> {
      const environmentId = this.boundEnvironmentId;
      if (!compile || environmentId === null) return;
      const metadata = loaded?.getPackageMetadata();
      const location =
         installedFrom ??
         metadata?.location ??
         this.liveRoots.get(packageName) ??
         this.configuredLocations.get(packageName);
      try {
         await this.packageLists!.recordPackageCompile(
            environmentId,
            packageName,
            compile,
            {
               ...(location
                  ? { location: redactLocation(location, { recorded: true }) }
                  : {}),
               ...(metadata?.description
                  ? { description: metadata.description }
                  : {}),
            },
         );
      } catch (error) {
         logger.warn("Could not record how a package's compile ended", {
            environmentName: this.environmentName,
            packageName,
            code: errorCodeOf(error),
            error: errMessage(error),
         });
      }
   }

   /** One compile of a published version's copy, for {@link loadVersionPackage}. */
   private compileVersionCopy(
      packageName: string,
      versionPath: string,
      version: {
         versionId: string;
         contentHash?: string;
         fileManifest?: string | null;
      },
      refreshSchemas: boolean,
      inputs: PackageLoadInputs,
      manifest: Promise<FetchedManifest> | undefined,
      stored: Promise<readonly ManifestEntry[]> | undefined,
   ): Promise<Package> {
      return this.createCopy(packageName, versionPath, false, {
         versionId: version.versionId,
         extracts: {
            ...this.extractEnvironment(),
            ...(manifest
               ? {
                    entriesAtLoad: manifest.then(
                       (fetched) => extractEntriesOf(fetched.extractEntries),
                       () => [],
                    ),
                 }
               : stored
                 ? { entriesAtLoad: stored }
                 : {}),
         },
         database: manifest?.then(
            (fetched) => fetched.tableNameManifest,
            () => undefined,
         ),
         ...(refreshSchemas ? { refreshSchemas } : {}),
         inputs: {
            ...inputs,
            // What its stored tables' addresses fold for its files.
            ...((files) => (files ? { versionFiles: files } : {}))(
               decodeVersionFiles(version.fileManifest),
            ),
            // A check that does not finish keeps the verdicts of the
            // copy this load replaces.
            previousVerdicts:
               this.versionService?.cache
                  .peek(packageName, version.versionId)
                  ?.getInputVerdicts() ??
               this.peekSlot(packageName, version.versionId)?.inputs.recheck
                  ?.previous?.verdicts ??
               this.lastVerdictsFor(packageName, version),
         },
      });
   }

   /**
    * Read a version's shared bindings from the store again, once, when it
    * first becomes findable. An auto-run of a `scope: package` version marks
    * the shared tables it is about to rebuild, then rebinds the versions it
    * finds loaded. A version that read the store before that mark and became
    * findable after that rebind was missed by both, and would serve a table
    * the run is rebuilding. Read here, after it is findable, the store has the
    * mark, or the run's later rebinds find the version. A version that owns
    * its tables shares none.
    */
   private async settleSharedBindings(
      packageName: string,
      loaded: Package,
   ): Promise<void> {
      const versionId = loaded.getVersionId();
      if (versionId === undefined || ownedVersionOf(loaded) !== undefined) {
         return;
      }
      // Simulation binds no run-store table.
      if (simulationActive()) return;
      if (loaded.bindingFacts.settled) return;
      loaded.bindingFacts.settled = true;
      const resolver = this.runStoreBindingResolver;
      if (!resolver) return;
      await this.rebindVersionFromStore(
         packageName,
         versionId,
         (reader) => resolver(packageName, reader),
         { onlyIfMoved: true },
      );
   }

   /**
    * Read a loaded version's tables from the store and bind them, holding the
    * version's lock, so two of these never apply out of the order they read
    * in. `read` answers for the version as a reader (see ServingReader);
    * `onlyIfMoved` skips a bind when the store says what this version last
    * bound from it. A version a host owns ({@link isHostOwned}) is the
    * host's, bound to its manifest or live.
    *
    * A version whose rebind fails is taken out of service at once: it would
    * otherwise keep a binding the store no longer vouches for, possibly a
    * table being rebuilt from another definition. It loads again, from the
    * store, when next read. A failure that says to retry (503: the compile
    * workers are busy) is retried first, waiting outside the lock. A version
    * with a build of its own running is taken out of the cache too, but its
    * connections, which that build is using, are released only once the
    * build settles.
    *
    * `keepServingOnTransient`, for a caller that knows nothing will rewrite
    * the version's tables under it (a run's rebind of its own version after
    * its commit): on a transient failure (the compile workers busy past
    * those retries, or a transient database error:
    * `transient_database_errors.ts`) the version keeps serving its previous
    * binding and models, compiled from its own immutable files, and the
    * rebind is retried in the background with backoff
    * ({@link TransientRetries}); after the retry window it is reported in
    * `/status` `loadErrors` (`transient: true`), still serving. Without it,
    * a transient failure takes the version out of service like any other:
    * a rebind before a rebuild of shared tables must never leave a version
    * reading a table that run rewrites from another definition. Returns
    * whether the rebind failed.
    */
   public async rebindVersionFromStore(
      packageName: string,
      versionId: string,
      read: (reader: ServingReader) => Promise<Record<string, ManifestEntry>>,
      options: { onlyIfMoved?: boolean; keepServingOnTransient?: boolean } = {},
   ): Promise<boolean> {
      const versions = this.versionService;
      if (!versions) return false;
      let unloaded: "now" | "after its build" | undefined;
      let keptServing = false;
      const retryKey = transientKey("rebind", packageName, versionId);
      try {
         for (let attempt = 1; ; attempt++) {
            const attemptRebind = () =>
               this.withLoadedVersion(
                  packageName,
                  versionId,
                  "rebind it from the store",
                  async (pkg): Promise<"done" | "retry"> => {
                     if (
                        this.bindingCoordinator.skip(
                           pkg,
                           "rebindVersionFromStore",
                        )
                     ) {
                        return "done";
                     }
                     try {
                        const entries = await read(servingReaderOf(pkg));
                        if (
                           options.onlyIfMoved &&
                           pkg.bindingFacts.storeBindingRead ===
                              this.splitStoreEntries(pkg, entries, true)
                                 .signature
                        ) {
                           return "done";
                        }
                        await this.bindStoreEntries(
                           pkg,
                           this.splitStoreEntries(pkg, entries),
                           "rebindVersionFromStore",
                        );
                        return "done";
                     } catch (error) {
                        // A busy database or a DuckDB refusal reaches here only
                        // when the reload had no models to keep
                        // (keepModelsThroughRefusedReload): no model compiled,
                        // or a file changed since.
                        // Any 503 but a busy database is retried here; past the retries a transient one keeps serving only under keepServingOnTransient.
                        // A recompile that ran out of time is retried as
                        // the worker pool's 503 it replaced was: a slow
                        // schema read now may answer on the next attempt.
                        const workersBusy =
                           (error instanceof ServiceUnavailableError &&
                              !(error instanceof DatabaseBusyError)) ||
                           error instanceof PackageLoadTimeoutError;
                        if (workersBusy && attempt < REBIND_ATTEMPTS) {
                           return "retry";
                        }
                        // A version's files never change, so the models it
                        // serves are its files' own compile: it keeps them,
                        // and the binding they serve, through a transient
                        // failure, and the rebind is tried again later.
                        if (
                           options.keepServingOnTransient === true &&
                           pkg.getVersionId() !== undefined &&
                           (workersBusy || isTransientDatabaseError(error))
                        ) {
                           keptServing = true;
                           throw error;
                        }
                        // A failure that may pass reports the version as
                        // one the next request loads, not as failed.
                        unloaded = this.takeOutOfService(
                           packageName,
                           versionId,
                           isVersionFault(error)
                              ? { kind: "bind_failed", error }
                              : undefined,
                        );
                        throw error;
                     }
                  },
               );
            const outcome = await this.trackPackageLoad(
               packageName,
               attemptRebind,
               { versionId },
            );
            // Not loaded: nothing was rebound, so a failure kept for the
            // version stands until it loads or binds again.
            if (outcome === undefined) return false;
            if (outcome !== "retry") {
               this.transientRetries.succeeded(retryKey);
               return false;
            }
            // Waited out of the lock, so the version's other changes go on.
            await new Promise((resolve) =>
               setTimeout(
                  resolve,
                  REBIND_RETRY_MS * attempt + Math.random() * REBIND_RETRY_MS,
               ),
            );
         }
      } catch (error) {
         if (keptServing) {
            const failure = this.transientRetries.failed(retryKey, error, () =>
               locks.detach(() =>
                  this.rebindVersionFromStore(packageName, versionId, read, {
                     keepServingOnTransient: true,
                  }),
               ),
            );
            logger.warn(
               failure.exhausted
                  ? "Gave up rebinding a version from the store after a transient error; it keeps serving its previous binding"
                  : "A transient error stopped a version's rebind from the store; it keeps serving its previous binding, and the rebind is retried",
               {
                  packageName,
                  versionId,
                  attempts: failure.attempts,
                  error: failure.lastError,
               },
            );
            return true;
         }
         this.transientRetries.forget(retryKey);
         logger.warn(
            unloaded === "now"
               ? "Unloaded a version whose serve bindings could not be re-read; it loads again from the store when next read"
               : unloaded === "after its build"
                 ? "Took a version whose serve bindings could not be re-read out of service; it loads again from the store when next read, and the copy its running build holds is released once that build settles"
                 : "Could not rebind a version's serve bindings",
            {
               packageName,
               versionId,
               error: errMessage(error),
            },
         );
         return true;
      }
   }

   /** Whether a materialization of the version is registered and not yet settled (registerVersionBuild). */
   private isVersionBuilding(packageName: string, versionId: string): boolean {
      return (this.peekSlot(packageName, versionId)?.builds.inFlight ?? 0) > 0;
   }

   /**
    * Release a version's copy that serves no more (evicted, replaced, or let
    * go by a rebind): its connections drain, then close. While a build of
    * the version is running it may still hold the copy, so the copy is held
    * until the build settles instead (see registerVersionBuild), or until
    * the environment closes (closeAllConnections).
    */
   private releaseVersionCopy(
      packageName: string,
      versionId: string,
      loaded: Package,
   ): void {
      this.stopRefusedRecheck(packageName, versionId, loaded);
      if (this.isVersionBuilding(packageName, versionId)) {
         const held = this.stateSlot(packageName, versionId).copies.retired;
         if (!held.includes(loaded)) held.push(loaded);
         return;
      }
      this.retireConnectionGeneration(
         `package ${packageName} version ${versionId}`,
         () => loaded.releaseConnections(),
      );
   }

   /**
    * Take a loaded version out of service now. Unloaded outright, unless a
    * build of it is running: then it leaves the cache now (the next read
    * loads it afresh) and the copy the build holds is released once the
    * build settles (see registerVersionBuild).
    */
   private takeOutOfService(
      packageName: string,
      versionId: string,
      /** Why, when `/status` reports it (see NotLoadedCause). */
      cause?: UnloadCause,
   ): "now" | "after its build" {
      const versions = this.versionService!;
      if (!this.isVersionBuilding(packageName, versionId)) {
         versions.cache.evict(packageName, versionId, cause);
         return "now";
      }
      const detached = versions.cache.detach(packageName, versionId, cause);
      if (detached) {
         this.stateSlot(packageName, versionId).copies.retired.push(detached);
      }
      return "after its build";
   }

   /**
    * Store entries split by tier, as a bind reads them, with the signature
    * of what they bind ({@link storeBindingSignature}). `quiet` for a split
    * that only compares: its skipped entries are logged by the bind, if one
    * follows.
    */
   private splitStoreEntries(
      pkg: Package,
      entries: Record<string, ManifestEntry>,
      quiet = false,
   ): FetchedManifest & { signature: string } {
      const packageName = pkg.getPackageName();
      const versionId = pkg.getVersionId();
      const { tableNameManifest, extractEntries } = splitManifestEntries(
         entries,
         versionId !== undefined
            ? `local store (package ${packageName} version ${versionId})`
            : `local store (package ${packageName})`,
         { quiet },
      );
      return {
         tableNameManifest,
         extractEntries,
         signature: storeBindingSignature(tableNameManifest, extractEntries),
      };
   }

   /**
    * Bind store entries ({@link splitStoreEntries}) under the caller's row
    * of BIND_POLICY: the database ones recompile the models when there is
    * something to substitute or clear, the `storage=` ones replace the
    * storage bindings (unless the storage tier is off). A version remembers
    * what it bound (see CopyBindingFacts.storeBindingRead).
    */
   private async bindStoreEntries(
      pkg: Package,
      {
         tableNameManifest,
         extractEntries,
         signature,
      }: ReturnType<Environment["splitStoreEntries"]>,
      /** The site whose row guards this bind: the caller's. */
      site: "rebindVersionFromStore" | "bindLocalStoreOrLive",
   ): Promise<boolean> {
      await this.bindingCoordinator.prepare(pkg, site);
      const { databaseApplied } = await this.bindingCoordinator.apply(
         pkg,
         site,
         BindingSources.split("run_store", {
            tableNameManifest,
            extractEntries,
         }),
      );
      if (pkg.getVersionId() !== undefined) {
         this.setStoreBindingRead(pkg, signature);
      }
      return databaseApplied;
   }

   /**
    * After its host manifest is cleared, bind what this server's own store
    * holds for the package (or version), so tables already built here serve
    * at once; with none, or when the store cannot be read, revert it to
    * live. A version a host owns ({@link isHostOwned}) always goes live: the
    * host cleared it to stop serving stored tables, which it may be about to
    * drop, so what this server's store holds for it is not to be served. An
    * unversioned package reads the store only where it restores from it on
    * load ({@link restoreUnversionedFromLocalStore}); elsewhere it goes live,
    * as it would load. `wasBound`: it served bound tables before the clear.
    * Says whether the models were recompiled. The caller holds the package's
    * (or version's) lock.
    */
   private async bindLocalStoreOrLive(
      pkg: Package,
      wasBound: boolean,
   ): Promise<boolean> {
      let entries: Record<string, ManifestEntry> = {};
      // Simulation binds no run-store table, so a clear goes live, as does
      // a version a host owns.
      const restores =
         this.bindingCoordinator.skip(pkg, "bindLocalStoreOrLive") ===
            undefined &&
         (pkg.getVersionId() !== undefined ||
            this.restoreUnversionedFromLocalStore);
      if (this.runStoreBindingResolver && restores) {
         try {
            entries = await this.runStoreBindingResolver(
               pkg.getPackageName(),
               servingReaderOf(pkg),
            );
         } catch (error) {
            logger.warn(
               "Could not read the local store after clearing a manifest; serving live",
               {
                  packageName: pkg.getPackageName(),
                  versionId: pkg.getVersionId(),
                  error: errMessage(error),
               },
            );
         }
      }
      if (Object.keys(entries).length > 0) {
         return this.bindStoreEntries(
            pkg,
            this.splitStoreEntries(pkg, entries),
            "bindLocalStoreOrLive",
         );
      }
      // Nothing bound now: the binding status still names the manifest that
      // was (an empty one, or one whose fetch failed), so drop both tiers,
      // so nothing still routes to a materialized table, and say live.
      return this.bindingCoordinator.goLive(pkg, wasBound);
   }

   /** Forget that a host owns `versionId`: a version published again starts unmarked. */
   private forgetHostMark(packageName: string, versionId: string): void {
      // Only a host-owned version falls back: with its mark goes the
      // manifest it would fall back to.
      this.lastBoundManifests.delete(versionKey(packageName, versionId));
      this.applyToSlot(packageName, versionId, { type: "hostMarkCleared" });
   }

   /**
    * Write that a host owns `versionId` to its registry row. `strict` (a
    * host's bind or instructed run) throws a failed write, so the request
    * fails, its bind undone, or the run fails rather than commit tables a
    * restart would bind from this server's store; otherwise (a load's mark
    * of what the row should say) a failed write is logged and kept, for the
    * next bind to write again.
    */
   private async recordHostOwned(
      packageName: string,
      versionId: string,
      strict: boolean,
   ): Promise<void> {
      const versions = this.versionService;
      if (!versions) return;
      try {
         await versions.markHostOwned(packageName, versionId);
         const slot = this.peekSlot(packageName, versionId);
         if (slot) slot.ownerUnrecorded = false;
      } catch (error) {
         // Strict, nothing in memory changed: the caller fails instead.
         if (strict) throw error;
         this.stateSlot(packageName, versionId).ownerUnrecorded = true;
         logger.warn("Could not record that a host owns a version", {
            packageName,
            versionId,
            error: errMessage(error),
         });
      }
   }

   /**
    * Forget that a host owns any version of `packageName`: the package went,
    * so a version published again under one of its ids starts unmarked, and,
    * as {@link forgetHostMark} does for one version, with no manifest to
    * fall back to.
    */
   private forgetPackageHostMarks(packageName: string): void {
      const prefix = `${packageName}@`;
      this.applyToVersionSlots(packageName, { type: "hostMarkCleared" });
      for (const key of this.lastBoundManifests.keys()) {
         if (key.startsWith(prefix)) this.lastBoundManifests.delete(key);
      }
   }

   /**
    * Mark a loaded version host-owned, in memory and on its registry row
    * (which a version being published does not have yet: its publish's
    * commit records the mark, see VersionHost.hostMarked). A row that cannot
    * be written is logged and written again by the next bind
    * ({@link recordHostOwned}); `strict` throws it instead.
    */
   private async markHostOwned(pkg: Package, strict = false): Promise<void> {
      const versionId = pkg.getVersionId();
      if (versionId === undefined) return;
      // A copy loaded ahead of a bind's lock is adopted only by that bind,
      // strictly, under the lock: a bind refused there (the version archived
      // or deleted meanwhile, a deadline) leaves no owner behind.
      if (!strict && this.copiesAheadOfBind.has(pkg)) return;
      await this.transitionOwner(pkg.getPackageName(), versionId, LEGACY_HOST, {
         strict,
         copy: pkg,
      });
      this.copiesAheadOfBind.delete(pkg);
   }

   /** Copies loaded ahead of a bind's lock, not yet adopted by it (markHostOwned). */
   private readonly copiesAheadOfBind = new WeakSet<Package>();

   /** The failures of a strict owner write: see {@link hostMarkFailure}. */
   private readonly hostMarkFailures = new WeakSet<object>();

   /**
    * A strict owner write the store refused, as the request answers it: a
    * transient store error is 503 (retry), any other the server's 500; the
    * message names what failed, the host mark, never the manifest.
    */
   private hostMarkFailure(
      packageName: string,
      versionId: string,
      cause: unknown,
   ): Error {
      const message = `The store could not record that a host owns version ${versionId} of package ${packageName}, so nothing of the request was applied: ${errMessage(cause)}`;
      const error = isTransientDatabaseError(cause)
         ? new ServiceUnavailableError(message, { cause })
         : new Error(message, { cause });
      this.hostMarkFailures.add(error);
      return error;
   }

   /** Whether `error` is a strict owner write the store refused. */
   public isHostMarkFailure(error: unknown): boolean {
      return typeof error === "object" && error !== null
         ? this.hostMarkFailures.has(error)
         : false;
   }

   /**
    * The one writer of a version's owner (§1.4.3, SD-I10): the slot's
    * `owner`, the loaded copy's mark, and the row's `owner` (with
    * `host_owned` beside it). The caller holds the version's lock, which is
    * its slot's. On /api/v0 the only transition is the implicit adopt, to
    * `host:legacy`, by a bind that bound or a host's instructed run; v1's
    * release and transfer are not reachable here. A copy already marked,
    * whose mark reached the row, writes nothing again.
    *
    * `strict` throws a row write that fails; otherwise it is logged and kept
    * for the next bind to write again (recordHostOwned).
    */
   private async transitionOwner(
      packageName: string,
      versionId: string,
      to: VersionOwner,
      options: { strict: boolean; copy?: Package },
   ): Promise<void> {
      if (!sameOwner(to, LEGACY_HOST)) {
         throw new Error(
            `Version ${versionId} of package ${packageName}: only a host's adopt (host:legacy) changes its owner on /api/v0`,
         );
      }
      const slot = this.stateSlot(packageName, versionId);
      const copy = options.copy?.materialization();
      if (copy?.isHostOwned() && !slot.ownerUnrecorded) {
         slot.owner = to;
         return;
      }
      // Strict: the row first, so a write that fails changes nothing here
      // (SD-I10). Otherwise a load's mark of what the row should say: kept
      // in memory, and the row written again at the next bind.
      if (options.strict) {
         try {
            await this.recordHostOwned(packageName, versionId, true);
         } catch (error) {
            // A lenient mark a load left unrecorded goes too: memory says
            // what the row says (SD-I10).
            if (slot.ownerUnrecorded) {
               slot.owner = STANDALONE;
               slot.ownerUnrecorded = false;
            }
            throw this.hostMarkFailure(packageName, versionId, error);
         }
         copy?.markHostOwned();
         slot.owner = to;
         return;
      }
      copy?.markHostOwned();
      slot.owner = to;
      await this.recordHostOwned(packageName, versionId, false);
   }

   /**
    * A host's instructed run of a version is about to commit: the host owns
    * the version from now on, as a bind would make it (see isHostOwned).
    * Under the version's lock, so no load, settle or rebind interleaves: a
    * loaded copy bound to no manifest that serves what this server's store
    * holds goes live now, as a clear would leave it.
    */
   public async markVersionHostOwned(
      packageName: string,
      versionId: string,
   ): Promise<void> {
      const versions = this.versionService;
      if (!versions) return;
      const markOwned = () =>
         versions.withVersionLockForWrite(packageName, versionId, async () => {
            const loaded = versions.cache.peek(packageName, versionId);
            // Strict: a run whose host mark is not on the row fails before
            // it commits, rather than leave tables a restart would bind
            // from this server's own store.
            await this.transitionOwner(packageName, versionId, LEGACY_HOST, {
               strict: true,
               copy: loaded,
            });
            if (!loaded) return;
            if (this.bindingCoordinator.skip(loaded, "markVersionHostOwned")) {
               return;
            }
            const mz = loaded.materialization();
            // Both tiers go live in one commit. A revert that fails is
            // logged, not thrown, and the extract tier then goes live on its
            // own, so a version the host now owns serves none of this
            // server's extract generations; its stored tables serve until
            // its next load, which serves live, and it is not reported live
            // until then. An extract tier that cannot go live still fails
            // the run before it commits.
            const wasBound =
               mz.binding.hasBoundTableNameManifest() ||
               mz.hasBoundExtractEntries();
            await this.bindingCoordinator.goLive(loaded, wasBound, (error) =>
               logger.warn(
                  "Could not take a version a host built live; it serves its stored tables until its next load, which serves live",
                  { packageName, versionId, error: errMessage(error) },
               ),
            );
         });
      await this.trackPackageLoad(packageName, markOwned, { versionId });
   }

   /**
    * Every build manifest a registered copy of a package here binds when it
    * loads, loaded now or not: each registered version's `manifestPath`
    * (archived ones flagged), and each unversioned package's
    * `manifestLocation`, read from its publisher.json (what its next load
    * binds) and from its loaded copy (what it binds now). A publisher.json
    * that cannot be read is reported `unreadable`; one that does not parse
    * binds nothing on a load, so only its loaded copy's counts. A caller's
    * drop refuses a table any of these names (Reclaimer.dropRecordedTable).
    */
   public async registeredManifests(): Promise<RegisteredManifest[]> {
      const out: RegisteredManifest[] = [];
      const versions = (await this.versionService?.registeredVersions()) ?? [];
      const versioned = new Set(versions.map((v) => v.packageName));
      for (const v of versions) {
         if (!v.manifestPath) continue;
         out.push({
            packageName: v.packageName,
            versionId: v.versionId,
            manifestLocation: v.manifestPath,
            archived: v.archived,
            loaded: this.peekVersion(v.packageName, v.versionId) !== undefined,
         });
      }
      // A key of `packages` is folded (packageKeyOf); the copy keeps the
      // name as spelled.
      const names = new Set([
         ...this.lifecycle.registeredNames(),
         ...[...this.packages.values()].map((p) => p.getPackageName()),
      ]);
      for (const packageName of names) {
         if (versioned.has(packageName)) continue;
         const resident = this.resident(packageName);
         const locations = new Set<string>();
         const bound = resident?.getReadableManifestLocation();
         if (bound) locations.add(bound);
         let unreadable: string | undefined;
         try {
            const read = await readPackageManifest(
               this.packageRoot(packageName),
            );
            const named =
               "manifest" in read ? read.manifest.manifestLocation : undefined;
            const location = readableManifestLocation(
               undefined,
               typeof named === "string" ? named : null,
            );
            if (location) locations.add(location);
         } catch (error) {
            // A package with no folder (an unload under way) binds nothing.
            if ((error as { code?: unknown } | null)?.code !== "ENOENT") {
               unreadable = `its publisher.json could not be read (${errMessage(
                  error,
               )})`;
            }
         }
         const slot = {
            packageName,
            archived: false,
            loaded: resident !== undefined,
         };
         for (const manifestLocation of locations) {
            out.push({ ...slot, manifestLocation });
         }
         if (unreadable) {
            out.push({ ...slot, manifestLocation: "", unreadable });
         }
      }
      return out;
   }

   /** A registered manifest's entries, as its bytes read now (see registeredManifests). */
   public readRegisteredManifest(
      manifestLocation: string,
   ): Promise<FetchedManifest> {
      return this.fetchManifestOnce(manifestLocation);
   }

   /**
    * Whether a host owns the binding of this package: it is bound to a host
    * manifest now, or it is a version a host has bound (a manifest it named
    * bound) or built (its instructed run committed) at least once: its
    * registry row's `hostOwned`, which survives a restart. A host-owned
    * package never binds this server's own run store: with no manifest it
    * serves live until the host binds it again. A version a host never bound
    * or built (standalone, or orchestrated by this server) is not.
    */
   public isVersionHostOwned(version: {
      packageName: string;
      versionId: string;
      hostOwned: boolean;
      owner?: string | null;
   }): boolean {
      return isHostOwner(this.versionOwner(version.packageName, version));
   }

   /**
    * Who controls a version, for a site that reads its row (SD-H1): the row's
    * owner, unless this server holds a host's in memory, which wins: a host
    * mark whose row write failed still stops this server binding its run
    * store and building the version, until the next bind writes it.
    */
   private versionOwner(
      packageName: string,
      row: { versionId: string; hostOwned: boolean; owner?: string | null },
   ): VersionOwner {
      const held = this.peekSlot(packageName, row.versionId)?.owner;
      return held !== undefined && isHostOwner(held) ? held : rowOwner(row);
   }

   public isHostOwned(pkg: Package): boolean {
      // Bound to a host's manifest now: a question of the binding, asked
      // beside the owner's, as every site that used it as a proxy does.
      if (pkg.getManifestLocation()) return true;
      return !ownerPolicy(this.copyOwner(pkg)).bindingSources.has("run_store");
   }

   /**
    * Who controls the version `pkg` is a copy of (§1.4.1, SD-H1): its slot's
    * owner, or a host's when the copy's load read the row's mark, which the
    * copy keeps (PackageMaterialization.isHostOwned) while the slot may not
    * have seen it yet. An unversioned copy has no owner: standalone.
    */
   private copyOwner(pkg: Package): VersionOwner {
      const versionId = pkg.getVersionId();
      if (versionId === undefined) return STANDALONE;
      if (pkg.materialization().isHostOwned()) return LEGACY_HOST;
      return (
         this.peekSlot(pkg.getPackageName(), versionId)?.owner ?? STANDALONE
      );
   }

   /** Rebind a loaded version to a build manifest, or revert it to live. */
   private async bindVersionManifest(
      loaded: Package,
      manifestPath: string | null,
      options: {
         refuseOnFailure?: boolean;
         withoutFetch?: boolean;
         strictOwner?: boolean;
      } = {},
   ): Promise<void> {
      const packageName = loaded.getPackageName();
      if (options.withoutFetch && manifestPath) {
         // The manifest the version last bound from a signed link binds again from memory, as a load of the row binds it.
         const kept = this.credentialedRecord(
            packageName,
            loaded.getVersionId(),
            manifestPath,
         );
         if (kept) {
            loaded.updateStoredMetadata({ manifestLocation: manifestPath });
            await this.trackPackageLoad(
               packageName,
               () =>
                  this.bindManifest(
                     loaded,
                     manifestPath,
                     "if-changed",
                     Promise.resolve(kept),
                     "serve-live",
                  ),
               versionScope(loaded),
            );
            return;
         }
         // Recorded, not fetched (see VersionHost.bindVersionManifest).
         logger.warn(
            "Not fetching a version's manifest to undo a refused bind; serving the local store or live, reported bind_failed",
            {
               environmentName: this.environmentName,
               packageName,
               versionId: loaded.getVersionId(),
               manifestLocation: manifestPath,
            },
         );
         loaded.updateStoredMetadata({ manifestLocation: manifestPath });
         await this.trackPackageLoad(
            packageName,
            () => this.bindLocalStoreOrLive(loaded, true),
            versionScope(loaded),
         );
         this.bindingCoordinator.markBindFailed(loaded);
         return;
      }
      const wasBound =
         loaded.materialization().binding.hasBoundTableNameManifest() ||
         loaded.materialization().hasBoundExtractEntries();
      const previous = loaded.getManifestLocation() ?? null;
      const before = loaded.materialization().binding.bindingState();
      loaded.updateStoredMetadata({ manifestLocation: manifestPath });
      try {
         if (manifestPath && options.refuseOnFailure) {
            // A bind that may be refused, and its undo, as one load that
            // reports the binding from before it until either settles.
            await this.refusableBind(loaded, async () => {
               try {
                  await this.bindManifest(
                     loaded,
                     manifestPath,
                     "if-changed",
                     undefined,
                     "refuse",
                  );
               } catch (error) {
                  loaded.updateStoredMetadata({ manifestLocation: previous });
                  if (
                     (error instanceof ManifestBindFailedError &&
                        error.applied) ||
                     this.isHostMarkFailure(error)
                  ) {
                     await this.restoreBinding(loaded, before);
                  }
                  throw error;
               }
            });
         } else if (manifestPath) {
            await this.trackPackageLoad(
               packageName,
               async () => {
                  try {
                     await this.bindManifest(
                        loaded,
                        manifestPath,
                        "if-changed",
                        undefined,
                        "serve-live",
                        { strictOwner: options.strictOwner },
                     );
                  } catch (error) {
                     // Bound, but not recorded as the host's: undone. The
                     // previous location goes back first, as a refused
                     // bind's does: a restore reading the refused one would
                     // take it for a host's manifest and skip this server's
                     // own store.
                     if (this.isHostMarkFailure(error)) {
                        loaded.updateStoredMetadata({
                           manifestLocation: previous,
                        });
                        await this.restoreBinding(loaded, before);
                     }
                     throw error;
                  }
               },
               versionScope(loaded),
            );
         } else {
            // Cleared: a host-owned version serves live; another serves what
            // this server's own store holds for it, at once, else live.
            // Inline rather than through rebindVersionFromStore, whose
            // version lock the caller holds.
            await this.trackPackageLoad(
               packageName,
               () => this.bindLocalStoreOrLive(loaded, wasBound),
               versionScope(loaded),
            );
            // After the clear: one that throws puts the previous location back,
            // and the manifest recorded for it must still be there. A later
            // load has no manifest to fall back to.
            this.lastBoundManifests.delete(
               versionKey(packageName, loaded.getVersionId() ?? ""),
            );
         }
      } catch (error) {
         // The models still use the previous binding, so the metadata says so.
         // (A refused bind put it back, and the binding, in refusableBind.)
         loaded.updateStoredMetadata({ manifestLocation: previous });
         throw error;
      }
   }

   /**
    * Run a bind that may be refused, with its undo (`run` restores what the
    * package served before when it is refused), as one load: the package
    * reads `loading` throughout, and reports the binding from before it
    * until `run` settles, so a refused bind never reads, mid-way, as the
    * bind landing (a host confirms a bind by `bound` and its digest).
    */
   private async refusableBind<T>(
      pkg: Package,
      run: () => Promise<T>,
   ): Promise<T> {
      const mz = pkg.materialization();
      mz.binding.holdBindingState(mz.binding.bindingState());
      try {
         return await this.trackPackageLoad(
            pkg.getPackageName(),
            run,
            versionScope(pkg),
         );
      } finally {
         mz.binding.releaseBindingState();
      }
   }

   /**
    * Put a version, or an unversioned package, back on what it served
    * before a refused manifest's bind moved it: the manifest it had bound, or, with none, what this server's
    * own store holds for it or live, as a clear binds. Its status then says
    * what it was. A restore that fails is logged: the version is left as
    * that failure leaves it, which its status reports.
    */
   private async restoreBinding(
      pkg: Package,
      before: ReturnType<
         ReturnType<Package["materialization"]>["binding"]["bindingState"]
      >,
   ): Promise<void> {
      try {
         if (before.boundManifestUri) {
            // From what it bound, kept in memory, never by fetching the URI
            // again: a host may have rewritten it in place with the very
            // build that was refused.
            const bound = pkg.bindingFacts.boundManifest;
            if (
               bound?.uri === before.boundManifestUri &&
               bound.manifest.digest ===
                  (before.boundManifestDigest ?? undefined)
            ) {
               await this.bindManifest(
                  pkg,
                  before.boundManifestUri,
                  "always",
                  Promise.resolve(bound.manifest),
                  "serve-live",
                  // What serves now is the refused bind's, not a binding to
                  // keep: a transient read binds that table live instead.
                  { restoring: true },
               );
               return;
            }
            // Nothing in memory to restore it from: what this server's own
            // store holds for it, or live, reported bind_failed (so naming
            // the manifest again binds it), never a fetch that may return
            // the refused build.
            logger.warn(
               "No record of the manifest a refused bind replaced; serving the local store or live, reported bind_failed",
               {
                  environmentName: this.environmentName,
                  packageName: pkg.getPackageName(),
                  versionId: pkg.getVersionId(),
                  manifestLocation: before.boundManifestUri,
               },
            );
            await this.bindLocalStoreOrLive(pkg, true);
            this.bindingCoordinator.markBindFailed(pkg);
            return;
         }
         await this.bindLocalStoreOrLive(pkg, true);
         if (before.manifestBindingStatus === "bind_failed") {
            this.bindingCoordinator.markBindFailed(pkg);
         }
      } catch (error) {
         logger.error(
            "Could not restore a package's binding after its manifest was refused",
            {
               environmentName: this.environmentName,
               packageName: pkg.getPackageName(),
               versionId: pkg.getVersionId(),
               error: errMessage(error),
            },
         );
      }
   }

   public async getPackage(
      packageName: PackageName,
      reload: boolean = false,
      /**
       * `versionId`: which version to read; absent means `latest`. A
       * malformed one is refused (400) only when this environment has
       * versions to consult. `refreshSchemas`: a reload refetches the
       * schemas the package reads (an explicit reload; a watch-mode reload
       * keeps them).
       */
      options: {
         allowAdmission?: boolean;
         versionId?: VersionRef;
         refreshSchemas?: boolean;
      } = {},
   ): Promise<Package> {
      // The sink-side check (path_safety.ts); the brand says it already ran.
      assertSafePackageName(packageName);
      // A name in another case than the package's own is not found (SD-A6):
      // on a case-insensitive file system its folder would load as a
      // second copy of that package.
      await this.assertPackageSpelling(packageName);
      // A published version is immutable, so it has nothing to reload: a
      // versioned package answers with the named version (or `latest`) as it
      // is, resolved from its registry records, never the disk. An unversioned
      // package already loaded here skips the lookup unless the request names
      // a version (`latest` names none), which it does not have (404).
      if (this.versionService) {
         const requested = options.versionId?.requested();
         if (requested !== undefined || !this.hasResident(packageName)) {
            const versioned = await this.versionService.getLoaded(
               packageName,
               requested,
            );
            if (versioned) return versioned.loaded;
            // A configured package whose boot publish was refused: publish it
            // again now, which serves it or answers why it still cannot. Only
            // for the default resolution: a request naming a version that does
            // not exist answers 404 without publishing anything.
            if (
               requested === undefined &&
               !this.hasResident(packageName) &&
               this.configuredPublishRetries.has(packageName)
            ) {
               await this.retryConfiguredPublish(packageName);
               const published = await this.versionService.getLoaded(
                  packageName,
                  requested,
               );
               if (published) return published.loaded;
            }
         }
      }
      // Lock-free fast path: `Package` references are immutable, and
      // disk-reading methods take the lock themselves.
      //
      // INVARIANT: code reachable from a fast-path Package (MCP query tools,
      // Model.getModel()) must stay in-memory; any new disk I/O against the
      // canonical tree needs `withPackageLock`, or it races install/delete.
      // The one exception is a skill file read (`Package.getSkillSetFile`): it
      // takes no lock, but captures the load's identity before its await and
      // checks the file's sha after it, so a race answers `changed`, not stale bytes.
      const _package = this.resident(packageName);
      if (_package !== undefined && !reload) {
         if (!this.unversionedReadsHeld.has(packageName)) return _package;
         // The package's first versioned publish has moved this copy's files
         // aside while it compiles. Wait for it (it holds the package lock),
         // then serve what it left: its version, or this copy put back.
         await this.withPackageLock(packageName, async () => {});
         return this.getPackage(packageName, reload, options);
      }

      if (!reload) this.refuseDuringTransientBackoff(packageName);
      this.assertCanAdmitNewPackage(
         packageName,
         reload ? "reload a package" : "load a package",
         options.allowAdmission === true,
      );

      return withPackageLoadDeadline(packageName, () =>
         this.withPackageLock(packageName, async () => {
            // Re-checked under the lock: a first versioned publish
            // may have committed while this waited, and its folder now holds
            // versions, not a package.
            if (this.versionService && !this.hasResident(packageName)) {
               const versioned = await this.versionService.getLoaded(
                  packageName,
                  options.versionId?.requested(),
               );
               if (versioned) return versioned.loaded;
            }
            return this._loadOrGetPackageLocked(
               packageName,
               reload,
               options.refreshSchemas === true,
            );
         }),
      );
   }

   /** Load (or reload) a package from disk. Caller holds the package mutex. */
   private async _loadOrGetPackageLocked(
      packageName: string,
      reload: boolean = false,
      refreshSchemas: boolean = false,
   ): Promise<Package> {
      const existingPackage = this.resident(packageName);
      if (existingPackage !== undefined && !reload) {
         return existingPackage;
      }
      await this.assertNotVersionedLocked(packageName, existingPackage);

      const load = () =>
         this.loadPackageLocked(packageName, existingPackage, refreshSchemas);
      if (!reload) return load();
      return withSpan(
         "publisher.package.reload",
         {
            "malloy.environment": this.environmentName,
            "malloy.package": packageName,
         },
         () => measurePackageOperation("reload", load),
      );
   }

   /** Create the package from disk and serve it. Caller holds the package mutex. */
   private loadPackageLocked(
      packageName: string,
      existingPackage: Package | undefined,
      refreshSchemas: boolean = false,
   ): Promise<Package> {
      return this.trackPackageLoad(packageName, async () => {
         this.transition(packageName, { type: "beginLoad" });

         try {
            logger.debug(`Loading package ${packageName}...`);
            const packagePath = this.packageRoot(packageName);
            // The load failure is the caller's answer and the package's
            // status: it names the package's files package-relative, never
            // where this server keeps them, binding included.
            // An explicit reload sees a warehouse change: simulation reads
            // its tables again, as the load reads its upstreams again.
            if (refreshSchemas) this.clearSimulationCache(packageName);
            const _package = await withPackageRelativeErrors(
               packagePath,
               async () => {
                  const created = await this.createCopy(
                     packageName,
                     packagePath,
                     false,
                     {
                        extracts: {
                           ...this.extractEnvironment(),
                           entriesAtLoad: this.extractEntriesAtLoad(
                              packageName,
                              packagePath,
                              existingPackage,
                           ),
                        },
                        ...(refreshSchemas ? { refreshSchemas } : {}),
                     },
                  );
                  this.attachDeploymentFacts(created);
                  await this.commitLoadedPackage(packageName, created, {
                     bindServeState: true,
                     replaces: existingPackage,
                     reportSurfaceChange: true,
                  });
                  return created;
               },
            );
            logger.debug(`Successfully loaded package ${packageName}`);
            await this.recordPackageCompile(
               packageName,
               _package.getLastCompile(),
               _package,
            );

            return _package;
         } catch (error) {
            logLoadFailure(`Failed to load package ${packageName}`, {
               error,
            });
            if (existingPackage !== undefined) {
               // A failed reload keeps serving the last good model (replaced
               // only on success) rather than evicting the package. Recorded
               // here so every reload caller (watcher, MCP, REST) reports the
               // staleness to /status; cleared on the next successful load.
               // Its stored tables keep serving within their bound
               // (docs/inputs.md, §5).
               // A reload its client went away from is no evidence the files
               // are stale: when the served model's files are unchanged on
               // disk, the package goes back to serving as it was, any
               // earlier refusal kept, and no new one blocks its builds.
               if (
                  loadCancelledByClient() &&
                  // Read outside the cancelled load, whose walk would stop.
                  (await outsideLoadSignal(() =>
                     existingPackage.servedFilesUnchanged(),
                  ))
               ) {
                  this.transition(packageName, { type: "restored" });
                  throw error;
               }
               await this.recordPackageCompileFailure(packageName, error);
               const message = redactSecrets(errMessage(error));
               // A reload that only ran out of time found nothing wrong with
               // the files: reported, but it refuses no build, unless an
               // earlier reload's refusal still stands.
               const earlier = this.lifecycle.staleRecords().get(packageName);
               const timedOutOnly =
                  error instanceof PackageLoadTimeoutError &&
                  (earlier === undefined || earlier.timedOutOnly === true);
               this.transition(packageName, {
                  type: "reloadFailed",
                  stale: {
                     message,
                     failedAt: new Date().toISOString(),
                     ...extractFindingsOf(error),
                     ...(timedOutOnly ? { timedOutOnly: true as const } : {}),
                  },
               });
            } else {
               this.dropResident(packageName);
               this.transition(packageName, { type: "unregister" });
               this.noteFirstLoadFailure(packageName, error);
               await this.recordPackageCompileFailure(packageName, error);
            }
            throw error;
         }
      });
   }

   /** {@link recordPackageCompile} for a load that threw. */
   private async recordPackageCompileFailure(
      packageName: string,
      error: unknown,
      installedFrom?: string | null,
   ): Promise<void> {
      if (loadCancelledByClient()) return;
      await this.recordPackageCompile(
         packageName,
         compileFailureOf(error),
         undefined,
         installedFrom,
      );
   }

   /**
    * A first load (no copy of the package serves) failed. A transient
    * database error is a load not yet done, not a failure: the package stays
    * configured, so it is listed, and the load is tried again in the
    * background with backoff; a read in the backoff answers the last error
    * at once instead of loading against the same database. Only once the
    * attempts run out is it a load failure, reported with `transient`,
    * `attempts` and `lastError`; a request for it then loads it again, as
    * after any failed load. Any other error is the failure it always was.
    */
   private noteFirstLoadFailure(packageName: string, error: unknown): void {
      const key = transientKey("load", packageName);
      if (!isTransientDatabaseError(error)) {
         this.transientRetries.forget(key);
         return;
      }
      const failure = this.transientRetries.failed(key, error, () => {
         if (this.lifecycle.phaseOf(packageName) !== "configured") {
            this.transientRetries.forget(key);
            return;
         }
         this.getPackage(parsePackageName(packageName), false).catch(
            () => undefined,
         );
      });
      if (failure.exhausted) {
         logger.warn(
            "Gave up loading a package after transient database errors; it is reported as failed until a request loads it",
            {
               packageName,
               attempts: failure.attempts,
               error: failure.lastError,
            },
         );
         this.transition(packageName, {
            type: "recordLoadError",
            message: failure.lastError,
         });
         return;
      }
      logger.warn(
         "A transient database error stopped a package's first load; it is loaded again in the background",
         { packageName, attempts: failure.attempts, error: failure.lastError },
      );
      this.transition(packageName, { type: "clearProblems" });
      this.transition(packageName, { type: "configure" });
   }

   /**
    * A read of a package whose first load a transient error stopped, while
    * its background retry waits: answered with that error at once, so reads
    * during an outage do not each load against the database that refused.
    */
   private refuseDuringTransientBackoff(packageName: string): void {
      const key = transientKey("load", packageName);
      if (!this.transientRetries.pending(key)) return;
      throw this.transientRetries.get(key)!.lastErrorObject;
   }

   /**
    * Make a freshly created package the served copy: bind its serve state,
    * retire the copy it replaces, register it and mark it serving. Caller
    * holds the package lock. `reportSurfaceChange` warns when the replaced
    * copy published a surface this one lacks; it runs after the bind, which
    * may reload the models in place.
    */
   private async commitLoadedPackage(
      packageName: string,
      pkg: Package,
      options: {
         bindServeState: boolean;
         replaces?: Package;
         reportSurfaceChange?: boolean;
      },
   ): Promise<void> {
      const { replaces } = options;
      // The folded key holds another spelling's copy (SD-A6): serving this
      // one would overwrite it. Every entry point refuses the name first;
      // this keeps a caller that does not from replacing a package.
      const holder = this.packages.get(packageKeyOf(packageName));
      if (holder !== undefined && holder.getPackageName() !== packageName) {
         await pkg.releaseConnections().catch(() => {});
         throw this.wrongSpelling(packageName, holder.getPackageName());
      }
      // The new copy's bindings are prepared under the load (a bind that
      // recompiles shares its deadline), before anything serves it.
      if (options.bindServeState) {
         await this.prepareServeBindings(pkg, replaces);
      }
      // The load commits here, just before the copy serves: a cancelled
      // one (its deadline passed during the binds, say) changes nothing and
      // its copy is released. An install binds and commits at the end of its
      // rollback window instead, so this is then a no-op.
      await this.commitOrRelease(pkg, packageName);
      if (replaces) {
         this.retireReplacedUnversionedCopy(packageName, replaces);
         if (options.reportSurfaceChange) {
            pkg.noteSurfaceChangeFrom(replaces.getPackageMetadata().explores);
         }
      }
      this.packages.set(packageKeyOf(packageName), pkg);
      this.copyFindable(pkg);
      // Its bind's changes to the retry record, held until it was accepted.
      const bindRecord = this.deferredBindRecords.get(pkg) ?? [];
      this.deferredBindRecords.delete(pkg);
      for (const change of bindRecord) change();
      this.scheduleIncompleteUpstreamRefresh(pkg);
      this.transientRetries.succeeded(transientKey("load", packageName));
      // Counted here, when a loaded package is accepted and served: once per
      // load, after every gate and publish check, so a refused publish and a
      // PATCH that re-runs the gates count nothing.
      recordAnnotationFindings(pkg.annotationFindingWarnings());
      // The deprecated forms its warnings name.
      recordDeprecatedFindings(pkg.getPackageMetadata().warnings);
      this.notifyPackageLoaded(pkg);
      // Serving, and a package that failed earlier is fixed without a restart.
      this.transition(packageName, { type: "loaded" });
   }

   /**
    * Bind a new copy's serve state before it serves: its host manifest (a
    * failure serves live, best-effort) and what this server's own store holds
    * for it. Under the load that made the copy, so its deadline bounds both.
    */
   private async prepareServeBindings(
      pkg: Package,
      replaces: Package | undefined,
      /**
       * A reload's kept `manifestLocation`, which the copy holds in memory
       * only until the install records it: the bind's recompile re-reads
       * the downloaded publisher.json, which may not name it, so it is put
       * back before the rebind below judges whether a manifest binds the
       * package (rebindFromReplaced would otherwise restore the replaced
       * copy's tables over the manifest's).
       */
      keptManifestLocation?: string | null,
   ): Promise<void> {
      await this.bindManifestIfConfigured(pkg);
      if (
         keptManifestLocation !== undefined &&
         (pkg.getManifestLocation() ?? null) !== keptManifestLocation
      ) {
         pkg.updateStoredMetadata({ manifestLocation: keptManifestLocation });
      }
      await this.rebindServeBindingsFromLocalStore(pkg, replaces);
   }

   /**
    * Add the package and write its row: the store change rides the method
    * that changes memory, not its caller.
    */
   public async addPackage(
      packageName: string,
      options: Parameters<Environment["addPackageToMemory"]>[1] = {},
   ) {
      return this.withPackageWrite(async () => {
         const added = await this.addPackageToMemory(packageName, options);
         await this.packageRowHook?.(packageName);
         return added;
      });
   }

   private async addPackageToMemory(
      packageName: string,
      /**
       * `refreshSchemas`: a publish refetches the schemas the package reads.
       * `validate`: the publish checks, run before the package is served; a
       * message refuses it (400) and nothing is committed.
       */
      options: {
         allowAdmission?: boolean;
         refreshSchemas?: boolean;
         validate?: (pkg: Package) => string | undefined;
      } = {},
   ) {
      assertSafePackageName(packageName);
      const packagePath = this.packageRoot(packageName);
      if (
         !(await fs.promises
            .access(packagePath)
            .then(() => true)
            .catch(() => false)) ||
         !(await fs.promises.stat(packagePath))?.isDirectory()
      ) {
         throw new PackageNotFoundError(`Package ${packageName} not found`);
      }
      // After the existence check, so a permanent 404 is not masked as a
      // retryable 503.
      this.assertCanAdmitNewPackage(
         packageName,
         "add a new package",
         options.allowAdmission === true,
      );
      logger.info(
         `Adding package ${packageName} to environment ${this.environmentName}`,
         {
            packagePath,
         },
      );

      return withPackageLoadDeadline(packageName, () =>
         this.withPackageLock(packageName, () =>
            this._addPackageLocked(
               packageName,
               options.refreshSchemas === true,
               options.validate,
            ),
         ),
      );
   }

   private async _addPackageLocked(
      packageName: string,
      refreshSchemas: boolean,
      validate: ((pkg: Package) => string | undefined) | undefined,
   ): Promise<Package | undefined> {
      // Under the lock: a delete that began while this waited refuses it.
      this.assertAcceptingPackageWrites();
      const packagePath = this.packageRoot(packageName);
      const existingPackage = this.resident(packageName);
      if (existingPackage !== undefined) {
         // Already served: the checks answer the request, and the served
         // copy stays.
         const refusal = validate?.(existingPackage);
         if (refusal) throw new BadRequestError(refusal);
         return existingPackage;
      }
      await this.assertNotVersionedLocked(packageName, existingPackage);

      return this.trackPackageLoad(packageName, async () => {
         this.transition(packageName, { type: "beginLoad" });
         try {
            const addedPackage = await this.createCopy(
               packageName,
               packagePath,
               false,
               {
                  extracts: this.extractEnvironment(),
                  ...(refreshSchemas ? { refreshSchemas } : {}),
               },
            );
            this.attachDeploymentFacts(addedPackage);
            const refusal = validate?.(addedPackage);
            if (refusal) {
               await Environment.releasePackageConnections(
                  addedPackage,
                  `refused load of ${packageName}`,
               );
               throw new BadRequestError(refusal);
            }
            await this.commitOrRelease(addedPackage, packageName);
            await this.commitLoadedPackage(packageName, addedPackage, {
               bindServeState: false,
            });
            await this.recordPackageCompile(
               packageName,
               addedPackage.getLastCompile(),
               addedPackage,
            );
         } catch (error) {
            logLoadFailure("Error adding package", { error });
            this.transition(packageName, { type: "unregister" });
            await this.recordPackageCompileFailure(packageName, error);
            throw error;
         }
         return this.resident(packageName);
      });
   }

   /**
    * Replace a package on disk via stage-and-swap, then load it.
    *
    *  - Phase 1 (no lock): `downloader(stagingPath)` fills `.staging/…`, so
    *    lock holders never queue behind a long download.
    *  - Phase 2 (lock held): rename the canonical tree to `.retired/…`,
    *    staging into place, and `Package.create` it.
    *  - Phase 3 (after release): drain the old connections and remove the
    *    retired tree.
    *
    * On failure the staging dir is removed and the old tree renamed back.
    */
   public async installPackage(
      packageName: string,
      downloader: (stagingPath: string) => Promise<PackageFetched | void>,
      options: {
         allowAdmission?: boolean;
         /**
          * Metadata applied inside the install's lock hold. Its `location` is
          * recorded as where the package was installed from (only installs
          * record one).
          */
         update?: ApiPackage;
         /**
          * A reload's reinstall of the package being served. Read under the
          * lock: a package deleted meanwhile is refused with 404, never
          * installed again, and the served copy's `manifestLocation` is
          * kept, so a PATCH of it that landed meanwhile is not undone.
          */
         reload?: boolean;
         /**
          * A reload's {@link packageDeletionCount} when it read the package.
          * A delete since then refuses the reinstall with 404, as for a
          * package still deleted, even when the name was registered again:
          * the reload read the deleted package, and its tree and manifest
          * must not combine with the new one's.
          */
         deletionsWhenRead?: number;
      } = {},
   ): Promise<Package> {
      assertSafePackageName(packageName);
      // A watched package is its source directory: an install over it would
      // land beside that directory and never be read.
      if (this.isLive(packageName)) {
         throw new BadRequestError(
            `Package ${packageName} is watched, so it serves its source directory where it is; nothing is installed over it. Edit the source, or start the server without watching it.`,
         );
      }
      // The largest allocation a package can ask for (a reinstall holds two
      // copies until the swap), so gate it before the download.
      this.assertCanAdmitNewPackage(
         packageName,
         this.hasResident(packageName)
            ? "reinstall a package"
            : "install a package",
         options.allowAdmission === true,
      );
      return withPackageLoadDeadline(packageName, () =>
         measurePackageOperation("install", () =>
            this.trackPackageLoad(packageName, () =>
               this._installPackageTracked(packageName, downloader, options),
            ),
         ),
      );
   }

   /**
    * Load the tree `downloader` writes as `packageName` and run the publish
    * checks on it, exactly as a publish of it would, then discard it: nothing
    * is installed, swapped or recorded, and the package already served under
    * the name is untouched. Returns what `describe` reads from the loaded
    * package, before its connections are released.
    *
    * `readVersion` (versioning on) also reads the version the tree's
    * publisher.json declares, refusing a missing or invalid one with the
    * publish's own 400; `describe` receives it. Version lifecycle checks (an
    * existing version, `latest`) are not part of it.
    */
   public async dryRunInstall<T>(
      packageName: string,
      downloader: (stagingPath: string) => Promise<PackageFetched | void>,
      options: {
         validate?: (pkg: Package) => string | undefined;
         readVersion: boolean;
         /** A host's contract to load with, in place of a capture. */
         inputs?: PackageLoadInputs;
         describe: (
            pkg: Package,
            versionId: string | undefined,
         ) => T | Promise<T>;
      },
   ): Promise<T> {
      assertSafePackageName(packageName);
      this.assertCanAdmitNewPackage(packageName, "dry-run a package", false);
      if (Environment.dryRunsInFlight >= MAX_CONCURRENT_DRY_RUNS) {
         throw new DryRunCapacityError(
            `This server is already running ${MAX_CONCURRENT_DRY_RUNS} dry-run publishes, as many as it runs at once; retry shortly or ask another server.`,
         );
      }
      Environment.dryRunsInFlight++;
      try {
         // Counted for the memory governor: a dry run's load holds no query
         // slot and no package-load entry.
         return await trackBackgroundWork(() =>
            withPackageLoadDeadline(packageName, () =>
               this.dryRunInstallAdmitted(packageName, downloader, options),
            ),
         );
      } finally {
         Environment.dryRunsInFlight--;
      }
   }

   /**
    * Dry runs running on this server, across environments: each holds a whole
    * download and load, so they are capped together.
    */
   private static dryRunsInFlight = 0;

   private async dryRunInstallAdmitted<T>(
      packageName: string,
      downloader: (stagingPath: string) => Promise<PackageFetched | void>,
      options: {
         validate?: (pkg: Package) => string | undefined;
         readVersion: boolean;
         /** A host's contract to load with, in place of a capture. */
         inputs?: PackageLoadInputs;
         describe: (
            pkg: Package,
            versionId: string | undefined,
         ) => T | Promise<T>;
      },
   ): Promise<T> {
      const stagingPath = await this.stageDownload(packageName, downloader);
      try {
         // Admitted again before the load: the download can be long, and
         // memory may have filled meanwhile.
         this.assertCanAdmitNewPackage(packageName, "dry-run a package", false);
         const versionId = options.readVersion
            ? (await readManifestVersion(stagingPath)).versionId
            : undefined;
         // The tree and the file manifest the publish would place, so its
         // stored tables' text addresses fold the version's files by
         // content, as the version's load and runs fold them.
         const versionFiles =
            versionId !== undefined
               ? (await placeableTree(stagingPath)).files
               : undefined;
         // As the version it would publish, so it is judged as the
         // versioned publish judges it (a scope: version package names its
         // tables per version).
         const pkg = await this.loadStagedTree(
            packageName,
            stagingPath,
            options.validate,
            {
               dryRun: true,
               ...(versionId !== undefined ? { versionId } : {}),
               ...(options.inputs || versionFiles
                  ? {
                       inputs: {
                          ...options.inputs,
                          ...(versionFiles ? { versionFiles } : {}),
                       },
                    }
                  : {}),
            },
         );
         try {
            // Awaited here: a preview compiles against the staged files.
            return await options.describe(pkg, versionId);
         } finally {
            // Never served, so nothing is in flight on its connections.
            await Environment.releasePackageConnections(
               pkg,
               `dry run of ${packageName}`,
            );
         }
      } finally {
         await fs.promises
            .rm(stagingPath, { recursive: true, force: true })
            .catch(() => {});
      }
   }

   /**
    * A fresh staging folder holding what `downloader` wrote. A failed download
    * removes the folder and rethrows.
    */
   private async stageDownload(
      packageName: string,
      downloader: (stagingPath: string) => Promise<PackageFetched | void>,
   ): Promise<string> {
      const stagingPath = this.allocateStagingPath(packageName);
      await fs.promises.mkdir(path.dirname(stagingPath), { recursive: true });

      logger.debug("install.phase1.download.started", {
         environmentName: this.environmentName,
         packageName,
         stagingPath,
      });
      const downloadStartedAt = performance.now();
      try {
         enterLoadPhase("fetching the package");
         await downloader(stagingPath);
         throwIfLoadAborted();
      } catch (err) {
         await this.removeStagedTree(packageName, stagingPath);
         throw err;
      }
      logger.debug("install.phase1.download.completed", {
         environmentName: this.environmentName,
         packageName,
         durationMs: performance.now() - downloadStartedAt,
      });
      return stagingPath;
   }

   /**
    * Load the freshly staged tree at `treePath` as `packageName` and run the
    * publish checks on it: the one load a publish and a dry run share, so they
    * cannot drift. A load `validate` refuses has its connections released
    * before the refusal is thrown, since no caller ever holds it.
    */
   private async loadStagedTree(
      packageName: string,
      treePath: string,
      validate: ((pkg: Package) => string | undefined) | undefined,
      options: {
         dryRun: boolean;
         versionId?: string;
         inputs?: PackageLoadInputs;
      },
   ): Promise<Package> {
      const pkg = await this.createCopy(
         packageName,
         treePath,
         // Freshly staged, so a failed load's half-built tree is ours to
         // remove.
         true,
         {
            dryRun: options.dryRun,
            extracts: this.extractEnvironment(),
            ...(options.versionId !== undefined
               ? { versionId: options.versionId }
               : {}),
            // A publish, a reload from a location and a publish's dry run
            // are all explicit, so each reads its tables'
            // columns as the warehouse holds them now.
            refreshSchemas: true,
            ...(options.inputs ? { inputs: options.inputs } : {}),
         },
      ).catch(async (error: unknown) => {
         if (error instanceof PackageNotFoundError) {
            // The staging folder itself is gone: this server's own failure (500).
            const staged = await fs.promises.access(treePath).then(
               () => true,
               () => false,
            );
            if (!staged) {
               throw new Error(`The staged tree of ${packageName} is gone`, {
                  cause: error,
               });
            }
            // The location served a tree with no publisher.json: its fault (400), not a server copy gone (404, which a router places again).
            throw new BadRequestError(error.message, { cause: error });
         }
         throw error;
      });
      this.attachDeploymentFacts(pkg);
      // Publish and dry run only (an install passes no validator). A
      // validator refuses by returning why (400) or by throwing its own error.
      let validationMsg: string | undefined;
      try {
         validationMsg = validate?.(pkg);
      } catch (error) {
         await Environment.releasePackageConnections(
            pkg,
            `refused load of ${packageName}`,
         );
         throw error;
      }
      if (validationMsg) {
         await Environment.releasePackageConnections(
            pkg,
            `refused load of ${packageName}`,
         );
         throw new BadRequestError(validationMsg);
      }
      return pkg;
   }

   /**
    * Commit the current load ({@link commitLoad}), or, when it was cancelled,
    * close `pkg`'s connections, which nothing will serve, and throw why.
    */
   private async commitOrRelease(
      pkg: Package,
      packageName: string,
   ): Promise<void> {
      try {
         commitLoad();
      } catch (error) {
         await Environment.releasePackageConnections(
            pkg,
            `cancelled load of ${packageName}`,
         );
         throw error;
      }
   }

   /** Close a package's own connections now; for a package nothing serves. */
   private static async releasePackageConnections(
      pkg: Package,
      label: string,
   ): Promise<void> {
      try {
         await pkg.releaseConnections();
      } catch (error) {
         logger.error(`Error releasing the connections of ${label}`, {
            error,
         });
      }
   }

   private async _installPackageTracked(
      packageName: string,
      downloader: (stagingPath: string) => Promise<PackageFetched | void>,
      options: {
         update?: ApiPackage;
         reload?: boolean;
         deletionsWhenRead?: number;
      },
   ): Promise<Package> {
      const stagingPath = await this.stageDownload(packageName, downloader);
      // Set once the lock is held, from where the callback owns the staging
      // tree; a wait for the lock that a cancel ends removes it here.
      let locked = false;
      try {
         return await this.withPackageLock(packageName, async () => {
            locked = true;
            return this._installStagedLocked(packageName, stagingPath, options);
         });
      } catch (error) {
         if (!locked) {
            await this.removeStagedTree(packageName, stagingPath);
         }
         throw error;
      }
   }

   /**
    * Remove a staged tree that will not be installed. A failure is logged
    * and does not replace the error the caller is answering (a cancel, a
    * refusal): the tree is left for the next boot's staging sweep.
    */
   private async removeStagedTree(
      packageName: string,
      stagingPath: string,
   ): Promise<void> {
      await fs.promises
         .rm(stagingPath, { recursive: true, force: true })
         .catch((error: unknown) =>
            logger.warn("Could not remove a staged package tree", {
               environmentName: this.environmentName,
               packageName,
               code: errorCodeOf(error),
               error: errMessage(error),
            }),
         );
   }

   /** Phases 2 and 3 of an install, holding the package lock. */
   private async _installStagedLocked(
      packageName: string,
      stagingPath: string,
      options: {
         update?: ApiPackage;
         reload?: boolean;
         deletionsWhenRead?: number;
      },
   ): Promise<Package> {
      try {
         await this.assertNotVersionedLocked(
            packageName,
            this.resident(packageName),
         );
         if (
            options.reload &&
            (!this.hasResident(packageName) ||
               (options.deletionsWhenRead !== undefined &&
                  this.packageDeletionCount(packageName) !==
                     options.deletionsWhenRead))
         ) {
            // Deleted since the reload read it: a reload never recreates it,
            // nor installs what it fetched over a package registered since.
            throw new PackageNotFoundError(`Package ${packageName} not found`);
         }
      } catch (err) {
         await this.removeStagedTree(packageName, stagingPath);
         throw err;
      }
      // A reload fetched the location it read with no lock. Read again
      // here: a package installed from another location since then serves
      // the newer tree, which the reload's fetch of the old one must not
      // replace, nor its recorded location be written back over.
      const served = this.resident(packageName);
      const servedLocation = served?.getPackageMetadata().location;
      if (
         options.reload &&
         served !== undefined &&
         options.update?.location !== undefined &&
         servedLocation !== options.update.location
      ) {
         logger.info(
            "A reload's package was installed from another location meanwhile; serving that install",
            {
               environmentName: this.environmentName,
               packageName,
            },
         );
         await this.removeStagedTree(packageName, stagingPath);
         return served;
      }
      logger.debug("install.phase2.swap.started", {
         environmentName: this.environmentName,
         packageName,
      });
      const canonicalPath = safeJoinUnderRoot(
         this.environmentPath,
         packageName,
      );
      let retiredPath: string | undefined;

      const oldPackage = this.resident(packageName);
      const oldExistsOnDisk = await fs.promises
         .access(canonicalPath)
         .then(() => true)
         .catch(() => false);

      if (oldExistsOnDisk) {
         // The previous tree waits in a `.restoring/` entry until the
         // install commits, not in `.retired/`: a crash during the
         // candidate's load, gates or bind is then finished at the next boot,
         // which puts the previous tree back, rather than sweeping it and
         // serving the candidate that never committed.
         retiredPath = await this.setPreviousTreeAside(
            packageName,
            canonicalPath,
         );
         logger.debug("install.phase2.retired_old", {
            environmentName: this.environmentName,
            packageName,
            retiredPath,
         });
      }

      // A reload keeps the manifest the served copy binds now, read under
      // this lock: a PATCH that landed after the reload began is kept, a
      // PATCH that cleared it included (null: none). The downloaded
      // publisher.json's `manifestLocation` is never bound.
      const keptManifestLocation: string | null | undefined =
         options.reload && oldPackage
            ? oldPackage.getManifestLocation() || null
            : undefined;
      const update =
         keptManifestLocation !== undefined
            ? { ...options.update, manifestLocation: keptManifestLocation }
            : options.update;

      let newPackage: Package;
      try {
         await fs.promises.rename(stagingPath, canonicalPath);

         this.transition(packageName, { type: "beginLoad" });
         // A refusal is thrown inside the try so the swap rolls back.
         newPackage = await this.loadStagedTree(
            packageName,
            canonicalPath,
            undefined,
            { dryRun: false },
         );
         // Set before the bind below, so the bind the load's deadline and
         // cancel judge is the kept manifest's, not the downloaded file's.
         if (keptManifestLocation !== undefined) {
            newPackage.updateStoredMetadata({
               manifestLocation: keptManifestLocation,
            });
         }
         // The body's listing decides what the gates judge, so a refusal
         // here rolls the swap back rather than 400ing a tree already live.
         const gateMsg = update
            ? await this.gatesRefuseUnder(newPackage, update)
            : "";
         if (gateMsg) {
            throw new BadRequestError(gateMsg);
         }
         // The bindings are prepared inside the rollback window too, so the
         // load commits just before the copy serves, as every other load
         // does: a cancel or the deadline during a bind puts the old tree
         // back and the old copy serves on. An ordinary bind failure is not
         // thrown (the copy serves live), so it still installs.
         const prepared = newPackage;
         await this.prepareServeBindings(
            prepared,
            oldPackage,
            keptManifestLocation,
         ).catch(async (error: unknown) => {
            await Environment.releasePackageConnections(
               prepared,
               `cancelled install of ${packageName}`,
            );
            throw error;
         });
         await this.commitOrRelease(newPackage, packageName);
         logger.debug("install.phase2.committed", {
            environmentName: this.environmentName,
            packageName,
            canonicalPath,
         });
      } catch (err) {
         await this.rollbackInstallSwap(packageName, err, {
            canonicalPath,
            retiredPath,
            stagingPath,
            oldPackage,
         });
         // The package it would have replaced keeps serving, its stored
         // tables within their bound (docs/inputs.md, §5).
         await this.recordPackageCompileFailure(
            packageName,
            err,
            options.update?.location,
         );
         throw err;
      }

      // Committed and bound: the copy switches in.
      await this.commitLoadedPackage(packageName, newPackage, {
         bindServeState: false,
         replaces: oldPackage,
      });

      // The previous tree is retired now the install has committed; and a
      // restore an earlier boot could not finish must not replay over the
      // tree this install committed. Marked committed first, so a boot never
      // puts it back should the retirement and its cleanup both fail.
      if (retiredPath) {
         await this.markRestoreCommitted(packageName, retiredPath);
         retiredPath = await this.retirePreviousTree(packageName, retiredPath);
      }
      await this.discardPendingRestores(packageName);
      if (retiredPath) {
         this.scheduleRetiredTreeCleanup(packageName, retiredPath);
      }

      // Same lock hold: as a separate step, a delete queued behind the
      // swap could run first and the update would 404 for completed work.
      // The install has committed and is serving, so a metadata update
      // that fails now (a read-only manifest, a full disk) is logged, not
      // answered as a failure of the publish that already took effect.
      if (update !== undefined) {
         try {
            await this._updatePackageLocked(packageName, update, {
               recordLocation: true,
               regated: true,
               // A reload bound its kept manifest before it committed: the
               // update records it, and binds nothing again.
               manifestBound: keptManifestLocation !== undefined,
            });
         } catch (error) {
            logger.error(
               "The package installed and is serving, but its metadata " +
                  "update after the install failed",
               {
                  environmentName: this.environmentName,
                  packageName,
                  error,
               },
            );
         }
      }
      await this.recordPackageCompile(
         packageName,
         newPackage.getLastCompile(),
         newPackage,
      );

      return newPackage;
   }

   /**
    * Move a package's canonical tree into a new `.restoring/<uuid>/` entry
    * naming it, and return where the tree now is. Until
    * {@link retirePreviousTree} moves it on, the next boot puts it back.
    */
   private async setPreviousTreeAside(
      packageName: string,
      canonicalPath: string,
   ): Promise<string> {
      const restoreEntry = safeJoinUnderRoot(
         this.environmentPath,
         RESTORING_DIR_NAME,
         crypto.randomUUID(),
      );
      await fs.promises.mkdir(restoreEntry, { recursive: true });
      const tree = safeJoinUnderRoot(restoreEntry, RESTORING_TREE_DIR);
      try {
         await fs.promises.writeFile(
            safeJoinUnderRoot(restoreEntry, RESTORING_PACKAGE_FILE),
            packageName,
         );
         await fs.promises.rename(canonicalPath, tree);
      } catch (error) {
         await fs.promises
            .rm(restoreEntry, { recursive: true, force: true })
            .catch(() => {});
         throw error;
      }
      return tree;
   }

   /**
    * Mark the `.restoring/` entry holding `tree` as one its install
    * committed past: a boot then removes it instead of putting it back.
    * Best-effort: a mark that fails is logged, and the retirement that
    * follows removes the entry anyway.
    */
   private async markRestoreCommitted(
      packageName: string,
      tree: string,
   ): Promise<void> {
      try {
         await fs.promises.writeFile(
            safeJoinUnderRoot(path.dirname(tree), RESTORING_COMMITTED_FILE),
            "",
         );
      } catch (error) {
         logger.warn(
            "Could not mark a replaced package tree as committed past",
            {
               environmentName: this.environmentName,
               packageName,
               error: errMessage(error),
            },
         );
      }
   }

   /**
    * Once an install has committed, move the previous tree out of its
    * `.restoring/` entry into `.retired/`, for the cleanup after the lock,
    * and remove the entry. Returns the retired path, or undefined when the
    * move failed: the entry then holds the tree, and
    * {@link discardPendingRestores}, which runs next, removes it.
    */
   private async retirePreviousTree(
      packageName: string,
      tree: string,
   ): Promise<string | undefined> {
      const retiredPath = this.allocateRetiredPath(packageName);
      try {
         await fs.promises.mkdir(path.dirname(retiredPath), {
            recursive: true,
         });
         await fs.promises.rename(tree, retiredPath);
      } catch (error) {
         logger.warn(
            "Could not move a replaced package tree to .retired/; it is removed in place",
            {
               environmentName: this.environmentName,
               packageName,
               error: errMessage(error),
            },
         );
         return undefined;
      }
      await fs.promises
         .rm(path.dirname(tree), { recursive: true, force: true })
         .catch(() => {});
      return retiredPath;
   }

   /**
    * Undo a failed Phase 2 swap: wipe the canonical path, put the retired tree
    * back if one was moved aside, and leave the package maps agreeing with
    * what is now on disk. The caller rethrows `err`.
    */
   private async rollbackInstallSwap(
      packageName: string,
      err: unknown,
      {
         canonicalPath,
         retiredPath,
         stagingPath,
         oldPackage,
      }: {
         canonicalPath: string;
         retiredPath: string | undefined;
         stagingPath: string;
         oldPackage: Package | undefined;
      },
   ): Promise<void> {
      // The previous tree already waits in its `.restoring/` entry
      // (setPreviousTreeAside), so a crash from here on is finished at the
      // next boot (finishInterruptedRestores); the rolled-back tree is moved
      // aside rather than removed in place, and the previous tree renamed
      // back. No step leaves the package with no tree at all.
      let restored = false;
      let aside: string | undefined;
      if (retiredPath) {
         const restoreEntry = path.dirname(retiredPath);
         try {
            aside = safeJoinUnderRoot(
               this.environmentPath,
               STAGING_DIR_NAME,
               crypto.randomUUID(),
            );
            await fs.promises.mkdir(path.dirname(aside), { recursive: true });
            await fs.promises.rename(canonicalPath, aside).catch((error) => {
               if (errorCodeOf(error) !== "ENOENT") throw error;
               aside = undefined;
            });
            await fs.promises.rename(retiredPath, canonicalPath);
            restored = true;
            await fs.promises
               .rm(restoreEntry, { recursive: true, force: true })
               .catch(() => {});
         } catch (restoreErr) {
            logger.error(
               "Failed to restore retired package after install rollback",
               {
                  error: restoreErr,
                  retiredPath,
                  canonicalPath,
               },
            );
            // The previous tree, wherever it got to, stays for the next
            // boot to finish; the rolled-back tree goes back where it stood
            // rather than leave the package with no tree.
            if (aside !== undefined) {
               await fs.promises
                  .rename(aside, canonicalPath)
                  .then(() => {
                     aside = undefined;
                  })
                  .catch(() => {});
            }
         }
      }
      if (!retiredPath) {
         // Nothing to put back: the rolled-back tree goes.
         await fs.promises
            .rm(canonicalPath, { recursive: true, force: true })
            .catch(() => {});
      }
      // The rolled-back tree goes only once the previous one is back.
      for (const leftover of [stagingPath, restored ? aside : undefined]) {
         if (leftover === undefined) continue;
         await fs.promises
            .rm(leftover, { recursive: true, force: true })
            .catch(() => {});
      }
      if (oldPackage && restored) {
         // The old package still serves; unregistering it would hide it from
         // listings (which enumerate registered packages) until a restart.
         this.transition(packageName, { type: "restored" });
      } else {
         // Nothing to fall back to, or the restore failed: the cached package
         // no longer matches disk, so drop its registration and the copy.
         this.transition(packageName, { type: "unregister" });
         if (oldPackage) {
            // Retire before dropping, or its native handles are never
            // released; drained rather than shut down inline because queries
            // that already hold this Package are not covered by the lock.
            this.retireConnectionGeneration(`package ${packageName}`, () =>
               oldPackage.releaseConnections(),
            );
         }
         this.dropResident(packageName);
      }
      logger.debug("install.phase2.rollback", {
         environmentName: this.environmentName,
         packageName,
         restored,
         errorName: err instanceof Error ? err.name : "Unknown",
      });
   }

   /** Phase 3: remove the retired tree once the lock is released. */
   private scheduleRetiredTreeCleanup(
      packageName: string,
      retiredPath: string,
   ): void {
      setImmediate(() => {
         logger.debug("install.phase3.retired_cleanup", {
            environmentName: this.environmentName,
            packageName,
            retiredPath,
         });
         void fs.promises
            .rm(retiredPath, { recursive: true, force: true })
            .catch((err) => {
               logger.warn(
                  `Failed to clean up retired package directory ${retiredPath}`,
                  { error: err },
               );
            });
      });
   }

   /**
    * Load an auto-run's manifest into the package it built (or that version),
    * then run `commit`, all under the package's lock (a version's, for a
    * published version), and say how the load went.
    *
    * One lock across the reload, the storage bind and `commit` (the run's move
    * to MANIFEST_FILE_READY), so no other reload, publish or version load can
    * slip between them: one that waits on the lock reads the store after the
    * run is MANIFEST_FILE_READY, so it binds this run's manifest, never the
    * one before it. A version that is not loaded binds from the store when
    * it next loads, which is after `commit`, so it counts as loaded, unless
    * its registry row says a host owns it.
    *
    * A package or version bound to a host manifest (`manifestLocation`),
    * or a version a host owns ({@link isHostOwned}), serves the host's
    * tables or live: the run's entries, neither tier, are applied to it.
    * Creating such a run is refused up front (409); this holds when a
    * manifest is bound while one runs. The run still commits its rows, and
    * says it was not served, as one whose bind did not take does.
    */
   public async loadRunManifest(params: {
      packageName: string;
      versionId?: string;
      /** The database entries, compiled in as the build manifest. */
      database: FreshnessManifest;
      /** The full entries, of which the extracts are bound. */
      extracts: Record<string, ManifestEntry>;
      commit: (outcome: RunManifestLoad) => Promise<void>;
   }): Promise<RunManifestLoad> {
      const { packageName, versionId } = params;
      assertSafePackageName(packageName);
      const load = async (
         pkg: Package | undefined,
      ): Promise<RunManifestLoad> => {
         if (!pkg) {
            if (versionId !== undefined) {
               // Not loaded: it binds from the store when it next loads,
               // unless a host owns it, when this run's tables never serve.
               const row = await this.versionService
                  ?.getVersion(packageName, versionId)
                  .catch(() => undefined);
               if (
                  row?.manifestPath ||
                  (row &&
                     !ownerPolicy(
                        this.versionOwner(packageName, row),
                     ).bindingSources.has("run_store"))
               ) {
                  return {
                     loaded: false,
                     step: "bind",
                     hostOwned: true,
                     error:
                        "a host owns this version (it is bound to a host " +
                        "manifest, or was bound or built by a host): it " +
                        "serves the host's manifest or live, so this run's " +
                        "tables are not served",
                  };
               }
               return { loaded: true };
            }
            return {
               loaded: false,
               step: "reload",
               error: `Package ${packageName} is not loaded`,
            };
         }
         const site = "loadRunManifest";
         const skip = this.bindingCoordinator.skip(pkg, site);
         // Not reached: no run starts under simulation. Said as it is if it
         // ever is: this server binds none of a run's tables then.
         if (skip === "simulation") {
            return {
               loaded: false,
               step: "bind",
               error:
                  "simulated materialization is on: this server binds no " +
                  "run's tables, so this run's tables are not served",
            };
         }
         // With a manifestLocation the host is authoritative, for both tiers.
         const manifestLocation = pkg.getManifestLocation();
         if (skip === "host_manifest" && manifestLocation) {
            return {
               loaded: false,
               step: "bind",
               hostOwned: true,
               error:
                  `bound to a host manifest (${redactLocation(manifestLocation)}) while the ` +
                  `run built: its tables are served from that manifest, so ` +
                  `this run's tables are not served`,
            };
         }
         // A version a host owns with no manifest serves live until the
         // host binds it again.
         if (skip !== undefined) {
            return {
               loaded: false,
               step: "bind",
               hostOwned: true,
               error:
                  `bound by a host while the run built: a version a host ` +
                  `has bound serves the host's manifest or live, so this ` +
                  `run's tables are not served`,
            };
         }
         const at: { tier?: "database" | "commit" } = {};
         try {
            await this.bindingCoordinator.apply(
               pkg,
               site,
               BindingSources.run(params.database, params.extracts),
               // As a host's manifest bind: entries a compile reads the
               // same (only freshness moved) bind without recompiling.
               { at, ifChanged: true },
            );
         } catch (err) {
            return {
               loaded: false,
               // The recompile, or the commit of both tiers.
               step: at.tier === "commit" ? "bind" : "reload",
               error: errMessage(err),
            };
         }
         if (versionId !== undefined) {
            // What the version now binds is the run's, which the store reads
            // back once `commit` makes it MANIFEST_FILE_READY: so the run's
            // rebind of its own version (rebindOwnVersionIfMoved) finds it
            // unmoved and binds nothing again, while a store another process
            // moved since still differs.
            this.setStoreBindingRead(
               pkg,
               storeBindingSignature(
                  params.database,
                  splitManifestEntries(
                     params.extracts,
                     `run (package ${packageName} version ${versionId})`,
                     // Compared, not bound: the load bound these above.
                     { quiet: true },
                  ).extractEntries,
               ),
            );
         }
         return { loaded: true };
      };
      const loadAndCommit = async (pkg: Package | undefined) => {
         const outcome = await load(pkg);
         await params.commit(outcome);
         return outcome;
      };
      if (versionId !== undefined) {
         const versions = this.versionService;
         if (!versions) return loadAndCommit(undefined);
         return this.trackPackageLoad(
            packageName,
            () =>
               versions.withVersionLockForWrite(packageName, versionId, () =>
                  loadAndCommit(versions.cache.peek(packageName, versionId)),
               ),
            { versionId },
         );
      }
      return this.trackPackageLoad(packageName, () =>
         this.withPackageLock(packageName, () =>
            loadAndCommit(this.resident(packageName)),
         ),
      );
   }

   /**
    * {@link Package.replanIfContainersAppeared} for `pkg`, judged stale as a
    * connection edit's re-derivation is: an unversioned package whose last
    * reload refused its files keeps the plan it has. Before a bind of
    * entries a run elsewhere built (a host's manifest, the store), and before
    * a host reads or is checked against the plan. `bind` reuses only a
    * check in flight, never a finished one, so a bind does not admit against
    * a stale finished read (a check in flight may still have started just
    * before the container was created). `bounded` (a request's)
    * waits at most BUILD_PLAN_REFRESH_WAIT_MS, then rejects with
    * BuildPlanRefreshingError (a 503 with Retry-After); nothing else throws.
    */
   public replanIfContainersAppeared(
      pkg: Package,
      options: { bind?: boolean; bounded?: boolean } = {},
   ): Promise<boolean> {
      return pkg
         .replanIfContainersAppeared({
            isStale: () => this.servesOlderModel(pkg),
            ...(options.bind ? { reuse: "pending" as const } : {}),
            ...(options.bounded ? { waitMs: BUILD_PLAN_REFRESH_WAIT_MS } : {}),
         })
         .catch((err: unknown) => {
            if (err instanceof BuildPlanRefreshingError) throw err;
            return false;
         });
   }

   /**
    * Whether `pkg` serves an older model than its files: an unversioned
    * package whose last reload refused them. A plan derived from its files
    * then is not the package's.
    */
   public servesOlderModel(pkg: Package): boolean {
      return (
         pkg.getVersionId() === undefined &&
         this.getRefusedReloads().has(pkg.getPackageName())
      );
   }

   /**
    * Rebind an unversioned package from the store: `read` answers what the
    * store says it serves, and is called under the package's lock, which
    * the bind holds too, so nothing created under the same lock (a load, a
    * reload, an unversioned run's start) lands between the read and the
    * bind. The database entries recompile the models when there is
    * something to substitute or clear (a build's auto-load baked the
    * substitution in); the extract entries, when `read` returns them,
    * replace the extract bindings, empty reverting to live. Used after a
    * run and after a delete, so a reclaimed table is not left routed.
    * Skipped under a `manifestLocation` (the host is authoritative), and a
    * logged no-op when the package is not loaded.
    */
   public async rebindPackageFromStore(
      packageName: string,
      read: () => Promise<{
         database: FreshnessManifest;
         extracts?: Record<string, ManifestEntry>;
      }>,
   ): Promise<void> {
      assertSafePackageName(packageName);
      // A recompile, so reported as loading while it runs (see trackPackageLoad).
      return this.trackPackageLoad(packageName, () =>
         this.withPackageLock(packageName, async () => {
            const pkg = this.resident(packageName);
            if (!pkg) {
               logger.warn(
                  "Cannot rebind serve bindings from the store: package not loaded",
                  { packageName },
               );
               return;
            }
            const site = "rebindPackageFromStore";
            const skip = this.bindingCoordinator.skip(pkg, site);
            if (skip !== undefined) {
               logger.debug(
                  pkg.getManifestLocation()
                     ? "Skipping local-store serve binding: manifestLocation is " +
                          "bound (host authoritative)"
                     : "Skipping local-store serve binding: simulated materialization is on",
                  { packageName },
               );
               return;
            }
            const { database, extracts } = await read();
            await this.bindingCoordinator.prepare(pkg, site);
            await this.bindingCoordinator.apply(
               pkg,
               site,
               BindingSources.store(database, extracts),
            );
         }),
      );
   }

   /**
    * What a version binds for `location`: the manifest it last bound from a
    * read with a credential, whose stored location has lost it, else `fetch`
    * of the location. Never the record for a read the request makes (a
    * credential's own, or a bare location it names), or one it fetches, since
    * that read is what the request binds: records serve loads only.
    */
   private credentialedOrFetched(
      packageName: string,
      versionId: string | undefined,
      location: string,
      fetch: () => Promise<FetchedManifest> = () =>
         this.fetchManifestEntriesWithTimeout(location),
   ): Promise<FetchedManifest> {
      const scope = this.sharedManifestFetches.getStore();
      const reading =
         scope?.open &&
         (scope.prereads.has(location) || scope.fetches.has(location));
      const recorded = reading
         ? undefined
         : this.credentialedRecord(packageName, versionId, location);
      return recorded ? Promise.resolve(recorded) : fetch();
   }

   /**
    * If the package declares a `manifestLocation`, fetch the host's build
    * manifest and bind it. Best-effort: a failure leaves it serving live.
    * Caller holds the package lock. `fetched`: that manifest, already being
    * read by the caller.
    */
   private async bindManifestIfConfigured(
      pkg: Package,
      fetched?: Promise<FetchedManifest>,
   ): Promise<void> {
      const manifestLocation = pkg.getManifestLocation();
      if (!manifestLocation) {
         return;
      }
      await this.bindManifest(pkg, manifestLocation, "if-changed", fetched);
   }

   /**
    * Fetch + bind a specific manifest URI onto an already-loaded package.
    * Re-binding the manifest the models were last compiled with recompiles
    * nothing, unless `recompile` is `always`: a PATCH, whose reload also
    * re-reads the publisher.json it just wrote.
    */
   private bindManifest(
      ...args: Parameters<Environment["bindManifestUncounted"]>
   ): Promise<void> {
      // Counted for the memory governor: a bind can recompile the models, and
      // its retry runs outside any package load.
      return trackBackgroundWork(() => this.bindManifestUncounted(...args));
   }

   /** {@link bindManifest}'s body. */
   private async bindManifestUncounted(
      pkg: Package,
      manifestLocation: string,
      recompile: "always" | "if-changed" = "if-changed",
      /** `manifestLocation`'s manifest, already being read by the caller. */
      fetched?: Promise<FetchedManifest>,
      /**
       * What a failure does: `serve-live` reports it as `bind_failed` and
       * serves on; `refuse` throws ManifestBindFailedError and marks nothing,
       * for a caller that puts the previous binding back.
       */
      onFailure: "serve-live" | "refuse" = "serve-live",
      /**
       * `restoring`: a refused bind's restore of the manifest bound before
       * it, which never holds back on a transient read (what serves while
       * it runs is the refused bind's state, not a binding to keep).
       */
      options: {
         restoring?: boolean;
         fromRetry?: boolean;
         /** Adopt the version strictly once bound (see markHostOwned). */
         strictOwner?: boolean;
      } = {},
   ): Promise<void> {
      const packageName = pkg.getPackageName();
      // Every bind passes here, whichever route or load drives it.
      if (
         readableManifestLocation(pkg.getVersionId(), manifestLocation) === null
      ) {
         this.bindingCoordinator.markBindFailed(pkg);
         logger.warn(
            "An unversioned package never binds an https manifestLocation its own publisher.json names; serving live",
            {
               environmentName: this.environmentName,
               packageName,
               manifestLocation: redactLocation(manifestLocation),
            },
         );
         return;
      }
      // What this attempt binds, for its transient retry: the location until
      // the manifest is read, then its bind key.
      let attemptKey = manifestLocation;
      // Rebinding the very manifest bound now (its key, and still bound),
      // and what was fetched, which such a rebind records as bound.
      let rebindingBound = false;
      let fetchedManifest: FetchedManifest | undefined;
      const site = "bindManifestUncounted";
      // What a retry binds again: only a read with a credential, which the location no longer holds; any other is read afresh, so a manifest fixed in place binds.
      const readWithCredential = () =>
         fetchedManifest?.credentialed ? fetchedManifest : undefined;
      // Simulation binds no host manifest and never fetches one: the package
      // serves live, and its warning says why.
      if (this.bindingCoordinator.skip(pkg, site) === "simulation") {
         this.bindingCoordinator.markSkippedUnderSimulation(pkg);
         logger.info(
            "Build manifest not bound: simulated materialization is on; serving live",
            { environmentName: this.environmentName, packageName },
         );
         return;
      }
      // Whether the bind got past the fetch, the point after which what the
      // package serves may have moved.
      let applying = false;
      try {
         // Timed out to live, since binding runs before the package serves.
         // Inside a load, no longer waited on once the load is cancelled.
         fetchedManifest = await waitUnlessAborted(
            undefined,
            fetched ??
               this.credentialedOrFetched(
                  packageName,
                  pkg.getVersionId(),
                  manifestLocation,
               ),
            () => undefined,
         );
         const { tableNameManifest, extractEntries, digest } = fetchedManifest;
         applying = true;
         // A table the host built once a container this plan refused for
         // was created: the plan must plan it before the bind can admit it.
         await this.bindingCoordinator.prepare(pkg, site);

         // The manifest bound now, bound again with nothing moved since:
         // its reads and its commit would land where it stands, so neither
         // runs. A PATCH (`always`) re-reads its publisher.json, so it binds.
         const bindKey = manifestBindKey(
            manifestLocation,
            pkg.getVersionId(),
            tableNameManifest,
            extractEntries,
            this.storageDestinationsOf(extractEntries),
         );
         attemptKey = bindKey;
         rebindingBound =
            recompile === "if-changed" &&
            pkg.materialization().binding.boundManifestKey() === bindKey;
         if (
            recompile === "if-changed" &&
            pkg.manifestRebindUnchanged(bindKey)
         ) {
            // A bind a host asked for adopts the version strictly even when
            // its copy bound this manifest as it loaded, which marked it
            // leniently: first, so a store that refuses the mark leaves
            // nothing of this bind recorded (see markHostOwned below).
            if (onFailure === "refuse" || options.strictOwner === true) {
               await this.markHostOwned(pkg, true);
            }
            // The entries are unchanged, but the bytes may not be (a new
            // builtAt, rewritten in place): the digest is the bytes'.
            this.bindingCoordinator.markBound(
               pkg,
               manifestLocation,
               digest,
               undefined,
               heldUnbound(fetchedManifest),
            );
            this.rememberBoundManifest(pkg, {
               uri: manifestLocation,
               manifest: fetchedManifest,
            });
            recordManifestBind("unchanged");
            logger.info("Build manifest unchanged; rebind skipped", {
               environmentName: this.environmentName,
               packageName,
               manifestLocation,
               tableNameEntryCount: Object.keys(tableNameManifest).length,
               storageEntryCount: Object.keys(extractEntries).length,
            });
            return;
         }

         // Database substitution is resolved at compile time, so it needs a
         // recompile, skipped when there is nothing to substitute or clear;
         // extract entries bind without one, when there are any or were any,
         // so vanished entries drop their old bindings.
         //
         // A table at an address served from a stored table now, whose
         // columns a transient database error left unread, stops the bind
         // before it applies anything (TransientTableReadError): the tables
         // bound before keep serving, as a refresh keeps the stored tables
         // of an upstream it could not read, rather than answering live on
         // the database that just refused a read; the bind is tried again
         // (the catch). An address served live now (nothing bound yet, a new
         // source, a table unread before) binds: it answers live either
         // way, and is read again. A restore never holds back.
         //
         // Both tiers commit together or not at all, so the catch's "no
         // manifest applied" holds whichever step threw.
         const { recompiled } = await this.bindingCoordinator.apply(
            pkg,
            site,
            BindingSources.split("host", { tableNameManifest, extractEntries }),
            {
               ifChanged: recompile === "if-changed",
               hold: !options.restoring,
            },
         );

         // Unconditionally bound, even for a manifest that binds nothing:
         // reporting `unbound` would be permanent drift to a caller that
         // rebinds on anything but `bound`. Entry counts distinguish empty.
         this.bindingCoordinator.markBound(
            pkg,
            manifestLocation,
            digest,
            bindKey,
            heldUnbound(fetchedManifest),
         );
         const retryKey = transientKey("bind", packageName, pkg.getVersionId());
         this.changeBindRecord(pkg, () => {
            this.transientRetries.succeeded(retryKey);
            this.dropBindAttempt(retryKey);
         });
         // A host manifest bound: the host owns the version from now on.
         // Only here, so a manifest that never binds (a mistyped URL) marks
         // nothing. A bind a host asked for (one that refuses, or a
         // re-publish naming it: `strictOwner`) adopts the version row first
         // and strictly: a store that cannot record it fails the bind, which
         // its caller undoes, so the row and memory never disagree about who
         // owns it. A load's bind of a manifest the row names records what
         // the row should already say. A refused bind's restore marks
         // nothing: it puts back what served, and the owner is not part of
         // that (a strict mark that failed has just set it back to the row's).
         if (!options.restoring) {
            await this.markHostOwned(
               pkg,
               onFailure === "refuse" || options.strictOwner === true,
            );
         }
         // Counted once the bind stands: a failed mark counts as failed only.
         recordManifestBind("bound");
         // What it bound, for a refused bind's restore (restoreBinding).
         // Last, after every step that can still refuse the bind, so a
         // refused manifest never stands in for the one before it.
         this.rememberBoundManifest(pkg, {
            uri: manifestLocation,
            manifest: fetchedManifest,
         });
         // Bound from the last-bound fallback: the real fetch failed, so it
         // is fetched again in the background, whatever the failure was,
         // until the manifest at the location binds.
         if (
            this.lastBoundFallbacks.has(fetchedManifest) &&
            // Nothing at the unsigned location can bind in its place.
            !fetchedManifest.credentialed
         ) {
            this.retryManifestBindIfTransient(
               pkg,
               manifestLocation,
               this.lastBoundFallbacks.get(fetchedManifest),
               manifestLocation,
               recompile,
               options.fromRetry === true,
               true,
               true,
            );
         }
         logger.info("Bound build manifest to package", {
            environmentName: this.environmentName,
            packageName,
            manifestLocation,
            tableNameEntryCount: Object.keys(tableNameManifest).length,
            storageEntryCount: Object.keys(extractEntries).length,
            recompiled,
         });
      } catch (err) {
         // The load this bind runs in was cancelled: answered as the load's,
         // never as a bind failure that serves live.
         const loadSignal = packageLoadSignal();
         if (loadSignal?.aborted && err === loadSignal.reason) throw err;
         // The manifest bound; the store could not record that a host owns
         // the version. Neither served live nor refused as a manifest: the
         // caller undoes the bind and answers the store's failure.
         if (this.isHostMarkFailure(err)) {
            recordManifestBind("failed");
            logger.warn(
               "A build manifest bound, but the store could not record that a host owns the version; the bind is undone",
               {
                  environmentName: this.environmentName,
                  packageName,
                  versionId: pkg.getVersionId(),
                  manifestLocation,
                  error: errMessage(err),
               },
            );
            throw err;
         }
         const timedOut =
            err instanceof Error && err.message.includes("Timed out after");
         // Stopped before it applied anything: the tables bound before
         // serve on, and a refused bind has nothing to restore.
         const unapplied = err instanceof TransientTableReadError;
         const transient = isTransientDatabaseError(err);
         if (unapplied && rebindingBound && fetchedManifest) {
            // The manifest it names is the one bound now, and its tables
            // serve as they were read: nothing failed to land, so it stays
            // `bound`, and the tables are read again at the next bind that
            // reads them. Its bytes may be new (a builtAt rewritten in
            // place), so the digest is recorded as an unchanged rebind's is:
            // a host confirming by digest sees it landed.
            this.bindingCoordinator.markBound(
               pkg,
               manifestLocation,
               fetchedManifest.digest,
               undefined,
               heldUnbound(fetchedManifest),
            );
            this.rememberBoundManifest(pkg, {
               uri: manifestLocation,
               manifest: fetchedManifest,
            });
            const retryKey = transientKey(
               "bind",
               packageName,
               pkg.getVersionId(),
            );
            this.changeBindRecord(pkg, () => {
               this.transientRetries.succeeded(retryKey);
               this.dropBindAttempt(retryKey);
            });
            recordManifestBind("failed");
            logger.warn(
               "Could not read the tables of the build manifest bound now again; it stays bound, serving them as last read",
               {
                  environmentName: this.environmentName,
                  packageName,
                  manifestLocation,
                  transient,
                  error: err.message,
               },
            );
            return;
         }
         recordManifestBind(timedOut ? "timeout" : "failed");
         logger.warn(
            onFailure === "refuse"
               ? "Failed to bind build manifest; refused"
               : unapplied
                 ? "Failed to bind build manifest; serving the tables bound before it"
                 : "Failed to bind build manifest; serving live",
            {
               environmentName: this.environmentName,
               packageName,
               manifestLocation,
               timedOut,
               transient,
               error: errMessage(err),
            },
         );
         if (onFailure === "refuse") {
            // Nothing at the location, or not a manifest, is the caller's to
            // fix; only a fetch can find either. A transient failure answers
            // 503: the same manifest may bind in a moment.
            throw new ManifestBindFailedError(
               manifestLocation,
               err,
               applying && !unapplied,
               !applying && err instanceof ManifestUnusableError
                  ? err.problem
                  : undefined,
               transient,
               // A read that failed (nothing was applied): the location refused
               // it or could not be reached, as a package location's does.
               !applying && !(err instanceof ManifestUnusableError)
                  ? classifyFetchFailure(err)
                  : undefined,
            );
         }
         this.bindingCoordinator.markBindFailed(pkg);
         this.retryManifestBindIfTransient(
            pkg,
            manifestLocation,
            err,
            attemptKey,
            recompile,
            options.fromRetry === true,
            !applying,
            false,
            readWithCredential(),
         );
      }
   }

   /**
    * After a manifest bind failed and the package serves on as it did
    * (`bind_failed`): on a transient database error, or a manifest fetch
    * that timed out or met an object store's 429 or 5xx or a network
    * failure (isTransientManifestFetchError), bind the same manifest
    * again in the background, with backoff, up to the cap, instead of
    * waiting for someone to name it again. Stops once the bind succeeds,
    * the copy stops serving, or its manifest changes; after the last attempt
    * the failure is reported in `/status` (`transient: true`).
    */
   private retryManifestBindIfTransient(
      pkg: Package,
      manifestLocation: string,
      error: unknown,
      /** What the failed attempt bound: its location, or its bind key. */
      attemptKey: string,
      /** The failed attempt's recompile mode, which its retries keep. */
      recompile: "always" | "if-changed",
      /** The failed attempt was this retry's own. */
      fromRetry: boolean,
      /**
       * It failed fetching the manifest, so a network code is the object
       * store's, not a database's (whose fatal errors can carry one too).
       */
      fetchFailed: boolean,
      /**
       * Retry whatever the failure: the copy serves the last-bound fallback
       * of a fetch that failed, and must reach the manifest at its location.
       */
      afterFallback = false,
      /** What the failed attempt read, when it got that far: a retry binds it again, never reading the location again. */
      fetched?: FetchedManifest,
   ): void {
      this.changeBindRecord(pkg, () =>
         this.retryManifestBindNow(
            pkg,
            manifestLocation,
            error,
            attemptKey,
            recompile,
            fromRetry,
            fetchFailed,
            afterFallback,
            fetched,
         ),
      );
   }

   /**
    * Run `change`, a change to `pkg`'s manifest bind retry record, now; or,
    * for an unversioned copy not serving yet (a reload's replacement, whose
    * bind runs before the reload is accepted), once it is accepted. The
    * record is the package's, shared with the copy serving now: a
    * replacement that is then cancelled must neither clear that copy's
    * pending retry nor leave one armed for itself that clears it when it
    * finds its copy gone.
    */
   private changeBindRecord(pkg: Package, change: () => void): void {
      if (pkg.getVersionId() === undefined && !this.isLoadedCopy(pkg)) {
         const changes = this.deferredBindRecords.get(pkg) ?? [];
         changes.push(change);
         this.deferredBindRecords.set(pkg, changes);
         return;
      }
      change();
   }

   /** {@link retryManifestBindIfTransient}, for a copy whose record it may change now. */
   private retryManifestBindNow(
      pkg: Package,
      manifestLocation: string,
      error: unknown,
      attemptKey: string,
      recompile: "always" | "if-changed",
      fromRetry: boolean,
      fetchFailed: boolean,
      afterFallback: boolean,
      fetched: FetchedManifest | undefined,
   ): void {
      const packageName = pkg.getPackageName();
      const versionId = pkg.getVersionId();
      const key = transientKey("bind", packageName, versionId);
      // The read had a credential the stored location lacks: a retry would read it bare (unsigned, or as the server's own identity), so the bind waits for the host to bind again.
      if (
         !fetched &&
         typeof error === "object" &&
         error !== null &&
         this.credentialedReadFailures.has(error) &&
         !this.credentialedRecord(
            packageName,
            pkg.getVersionId(),
            manifestLocation,
         )
      ) {
         this.transientRetries.forget(key);
         this.retrySlot(key)?.bindAttempts.delete(key);
         return;
      }
      if (
         !afterFallback &&
         !isTransientDatabaseError(error) &&
         !(fetchFailed && isTransientManifestFetchError(error))
      ) {
         this.transientRetries.forget(key);
         this.dropBindAttempt(key);
         return;
      }
      // A bind someone started for another manifest than the one the
      // record's failures were for starts a window of its own: an exhausted
      // record must not leave a later manifest unretried. A retry's own
      // failure never does (its key may move between a failed fetch and a
      // failed read, or a host rewriting the manifest), so the window
      // always runs out.
      if (
         !fromRetry &&
         this.retrySlot(key)?.bindAttempts.get(key) !== attemptKey
      ) {
         this.transientRetries.forget(key);
         this.stateSlot(packageName, versionId).bindAttempts.set(
            key,
            attemptKey,
         );
      }
      const failure = this.transientRetries.failed(key, error, () => {
         const current = (p: Package) =>
            p === pkg &&
            this.isLoadedCopy(pkg) &&
            pkg.getManifestLocation() === manifestLocation &&
            (pkg.getOperationalFields().manifestBindingStatus ===
               "bind_failed" ||
               this.boundFromLastBound.has(pkg));
         const bind = async (p: Package) => {
            if (!current(p)) {
               this.transientRetries.forget(key);
               this.dropBindAttempt(key);
               return;
            }
            await this.bindManifest(
               pkg,
               manifestLocation,
               recompile,
               fetched
                  ? Promise.resolve(fetched)
                  : this.credentialedStandIn(pkg, manifestLocation, error),
               "serve-live",
               { fromRetry: true },
            );
         };
         const run =
            versionId !== undefined
               ? this.withLoadedVersion(
                    packageName,
                    versionId,
                    "retry its manifest bind",
                    bind,
                 )
               : this.withPackageLock(packageName, () => bind(pkg));
         run.catch((retryError: unknown) =>
            logger.warn("Retrying a manifest bind failed", {
               packageName,
               versionId,
               error: errMessage(retryError),
            }),
         );
      });
      logger.warn(
         failure.exhausted
            ? "Gave up binding a build manifest after transient errors; the package serves as it did before the bind"
            : "A transient error stopped a manifest bind; it is bound again in the background",
         {
            packageName,
            versionId,
            manifestLocation,
            attempts: failure.attempts,
            error: failure.lastError,
         },
      );
   }

   /**
    * The manifest fetches of the request running now, by location, while it
    * runs ({@link shareManifestFetches}).
    */
   private readonly sharedManifestFetches = new AsyncLocalStorage<{
      fetches: Map<string, Promise<FetchedManifest>>;
      /** The locations a request reads itself, by location, with its credential's read when it holds one; each starts when first needed. */
      prereads: Map<string, ManifestPreread["read"]>;
      open: boolean;
   }>();

   /**
    * Run `fn` fetching each build manifest at most once: a version's load and
    * a bind after it that name the same location share one fetch, its result
    * or its error, so an unreachable manifest costs one timeout, not two.
    * Scoped to `fn`: work it leaves running reads afresh once it returns,
    * and so does the next request, which may name a manifest fixed since.
    */
   private async shareManifestFetches<T>(
      fn: () => Promise<T>,
      preread?: ManifestPreread,
   ): Promise<T> {
      const open = this.sharedManifestFetches.getStore();
      if (open?.open) {
         if (!preread) return fn();
         open.prereads.set(preread.location, preread.read);
         // A fetch made before a credential's own read read something else (its bare URL, say): that read must win. A bare location has no read of its own, so a fetch made before it is the one this request makes.
         if (preread.read) open.fetches.delete(preread.location);
         try {
            return await fn();
         } finally {
            // Work this request leaves running inherits the scope: it must not keep the credential reachable.
            open.prereads.delete(preread.location);
            open.fetches.delete(preread.location);
         }
      }
      const scope = {
         fetches: new Map<string, Promise<FetchedManifest>>(),
         prereads: new Map<string, ManifestPreread["read"]>(),
         open: true,
      };
      if (preread) scope.prereads.set(preread.location, preread.read);
      try {
         return await this.sharedManifestFetches.run(scope, fn);
      } finally {
         scope.open = false;
         scope.fetches.clear();
         scope.prereads.clear();
      }
   }

   /**
    * Start fetching `location` in the shared fetches open now, so a bind
    * later in the same scope reuses it (VersionHost.prefetchManifest).
    * Outside a scope there is nothing to share it with, so nothing is
    * fetched; its error is the bind's to report.
    */
   private prefetchManifest(location: string): void {
      if (!this.sharedManifestFetches.getStore()?.open) return;
      if (simulationActive()) return;
      this.fetchManifestEntriesWithTimeout(location).catch(() => undefined);
   }

   /**
    * The configuration of each storage destination `entries` names, by name
    * (null for one not configured): what a bind of them reads through. Part
    * of a bind's key, so an entry whose destination moved to another
    * catalog, data path or schema under the same name is read again.
    */
   private storageDestinationsOf(
      entries: Readonly<Record<string, ManifestEntry>>,
   ): Record<string, ApiConnection | null> {
      const out: Record<string, ApiConnection | null> = {};
      for (const entry of Object.values(entries)) {
         const name = entryDestination(entry);
         if (!name || name in out) continue;
         try {
            out[name] = this.getStorageDestination(name);
         } catch {
            out[name] = null;
         }
      }
      return out;
   }

   /**
    * Record what `pkg` bound: for a refused bind's restore (restoreBinding),
    * and as the last-bound record the next load's fallback
    * (fetchVersionManifest) and a credentialed rebind
    * (credentialedOrFetched) bind from.
    */
   private rememberBoundManifest(
      pkg: Package,
      bound: { uri: string; manifest: FetchedManifest },
   ): void {
      pkg.bindingFacts.boundManifest = bound;
      if (this.lastBoundFallbacks.has(bound.manifest)) {
         // The fallback itself: what it binds is already the record.
         this.boundFromLastBound.add(pkg);
         return;
      }
      this.boundFromLastBound.delete(pkg);
      const versionId = pkg.getVersionId();
      // An unversioned package binds no manifest it cannot read again.
      if (versionId === undefined) return;
      const key = versionKey(pkg.getPackageName(), versionId);
      // Re-inserted, so the map's order is least recently bound first.
      this.lastBoundManifests.delete(key);
      // One past the byte bound on its own is not kept, nor does it cost the older records theirs.
      if ((bound.manifest.bytes ?? 0) > MAX_KEPT_MANIFEST_BYTES) return;
      this.lastBoundManifests.set(key, bound);
      let bytes = 0;
      for (const kept of this.lastBoundManifests.values()) {
         bytes += kept.manifest.bytes ?? 0;
      }
      for (const [oldest, kept] of this.lastBoundManifests) {
         if (
            this.lastBoundManifests.size <= MAX_LAST_BOUND_MANIFESTS &&
            bytes <= MAX_KEPT_MANIFEST_BYTES
         ) {
            break;
         }
         this.lastBoundManifests.delete(oldest);
         bytes -= kept.manifest.bytes ?? 0;
      }
   }

   /** The record of a read the version made with a credential at `location`, if one is kept. */
   private credentialedRecord(
      packageName: string,
      versionId: string | undefined,
      location: string,
   ): FetchedManifest | undefined {
      const last =
         versionId !== undefined
            ? this.lastBoundManifests.get(versionKey(packageName, versionId))
            : undefined;
      return last?.manifest.credentialed && last.uri === location
         ? last.manifest
         : undefined;
   }

   /** A copy of a last-bound manifest, registered with the failure it stands in for, so a bind reports it as the fallback. */
   private asLastBoundFallback(
      manifest: FetchedManifest,
      error: unknown,
   ): FetchedManifest {
      const fallback = { ...manifest };
      this.lastBoundFallbacks.set(fallback, error);
      return fallback;
   }

   /**
    * The credentialed record of `pkg`'s location as the stand-in for a read of
    * it that failed with `error`, registered as a last-bound fallback so it is
    * reported as one; undefined when there is none.
    */
   private credentialedStandIn(
      pkg: Package,
      location: string,
      error: unknown,
   ): Promise<FetchedManifest> | undefined {
      const recorded = this.credentialedRecord(
         pkg.getPackageName(),
         pkg.getVersionId(),
         location,
      );
      if (!recorded) return undefined;
      return Promise.resolve(this.asLastBoundFallback(recorded, error));
   }

   /**
    * The manifest a version's load compiles over and binds: fetched from
    * the row's location. For a host-owned version whose fetch fails (a
    * timeout, an object store's error or refusal, a network failure), the
    * manifest it last bound on this worker at that same location, if any,
    * so the version keeps serving the host's tables rather than going live
    * (or refusing its extracts and `refuse` sources) until the host binds
    * again. Its bind then reports that manifest's digest, so a host
    * confirming by digest sees which build serves. Never in place of a
    * location that holds nothing or no manifest (ManifestUnusableError):
    * that is the host's to fix.
    */
   private fetchVersionManifest(
      packageName: string,
      version: { versionId: string; hostOwned: boolean },
      manifestLocation: string,
   ): Promise<FetchedManifest> {
      const fetching = this.fetchManifestEntriesWithTimeout(manifestLocation);
      // Only a lazy or cold load falls back. A load a host's bind or
      // placement starts (inside its shared fetches) must fail as before: a
      // manifest rewritten in place would otherwise bind its old bytes and
      // answer the host as bound.
      if (
         !isHostOwner(rowOwner(version)) ||
         this.sharedManifestFetches.getStore()?.open
      ) {
         return fetching;
      }
      return fetching.catch((error: unknown) => {
         const last = this.lastBoundManifests.get(
            versionKey(packageName, version.versionId),
         );
         if (
            !last ||
            last.uri !== manifestLocation ||
            error instanceof ManifestUnusableError
         ) {
            throw error;
         }
         logger.warn(
            "Could not fetch a version's build manifest; binding the manifest it last bound on this server",
            {
               environmentName: this.environmentName,
               packageName,
               versionId: version.versionId,
               manifestLocation,
               digest: last.manifest.digest,
               error: errMessage(error),
            },
         );
         return this.asLastBoundFallback(last.manifest, error);
      });
   }

   /**
    * Fetch manifest entries, rejecting after {@link MANIFEST_FETCH_TIMEOUT_MS};
    * once per location inside {@link shareManifestFetches}.
    */
   private fetchManifestEntriesWithTimeout(
      manifestLocation: string,
   ): Promise<FetchedManifest> {
      const scope = this.sharedManifestFetches.getStore();
      if (!scope?.open) return this.fetchManifestOnce(manifestLocation);
      let fetching = scope.fetches.get(manifestLocation);
      if (!fetching) {
         fetching = this.fetchManifestOnce(
            manifestLocation,
            scope.prereads.get(manifestLocation),
         );
         scope.fetches.set(manifestLocation, fetching);
      }
      return fetching;
   }

   /**
    * The manifest a copy last bound, as fetched, when it is the one its
    * location names now: what a build seeds its upstreams from, so it never
    * reads the location again.
    */
   public boundManifestSnapshot(pkg: Package): FetchedManifest | undefined {
      const bound = pkg.bindingFacts.boundManifest;
      return bound && bound.uri === pkg.getManifestLocation()
         ? bound.manifest
         : undefined;
   }

   /**
    * Binding happens before a package is SERVING, so a slow manifest store
    * must not block it: past {@link MANIFEST_FETCH_TIMEOUT_MS} the fetch is
    * given up, and its download aborted.
    */
   private async fetchManifestOnce(
      manifestLocation: string,
      credentialed?: ManifestPreread["read"],
   ): Promise<FetchedManifest> {
      const read: NonNullable<ManifestPreread["read"]> =
         credentialed ??
         ((options) => fetchManifestEntries(manifestLocation, options));
      const fetched = await read({
         timeoutMs: MANIFEST_FETCH_TIMEOUT_MS,
      }).catch((error: unknown) => {
         if (credentialed && typeof error === "object" && error !== null) {
            this.credentialedReadFailures.add(error);
         }
         throw error;
      });
      return credentialed ? { ...fetched, credentialed: true } : fetched;
   }

   /** Read a model's source text under the package mutex. */
   public async getModelFileText(
      packageName: string,
      modelPath: string,
   ): Promise<string> {
      assertSafePackageName(packageName);
      assertSafeRelativeModelPath(modelPath);
      return this.withPackageLock(packageName, async () => {
         const pkg = this.resident(packageName);
         if (!pkg) {
            throw new PackageNotFoundError(
               `Package ${packageName} is not loaded`,
            );
         }
         return pkg.getModelFileText(modelPath);
      });
   }

   /**
    * The extract entries an unversioned package's load will bind: those its
    * running copy has bound (a reload), else those of the manifest its
    * publisher.json names (a restart); none when it names none or the read
    * fails, which its bind reports.
    */
   private async extractEntriesAtLoad(
      packageName: string,
      packagePath: string,
      existing: Package | undefined,
   ): Promise<readonly ManifestEntry[]> {
      if (existing) {
         return existing.materialization().boundTables().boundExtractEntries();
      }
      if (simulationActive()) return [];
      let location: unknown;
      try {
         const read = await readPackageManifest(packagePath);
         if (!("manifest" in read)) return [];
         location = read.manifest.manifestLocation;
      } catch {
         return [];
      }
      if (typeof location !== "string" || location === "") {
         // The generations this server's own runs bound, where an
         // unversioned package restores its bindings from them.
         return this.restoreUnversionedFromLocalStore
            ? this.storeExtractEntries(packageName, {})
            : [];
      }
      const readable = readableManifestLocation(undefined, location);
      if (readable === null) return [];
      try {
         return extractEntriesOf(
            (await this.fetchManifestEntriesWithTimeout(readable))
               .extractEntries,
         );
      } catch {
         return [];
      }
   }

   /**
    * The extract entries this server's run store has bound for `reader`,
    * read before a compile; none when there is no store, under simulation,
    * or when the read fails, which the bind after the compile reports.
    */
   private async storeExtractEntries(
      packageName: string,
      reader: ServingReader,
   ): Promise<readonly ManifestEntry[]> {
      if (!this.runStoreBindingResolver || simulationActive()) return [];
      try {
         return extractEntriesOf(
            await this.runStoreBindingResolver(packageName, reader),
         );
      } catch {
         return [];
      }
   }

   private async writePackageManifest(
      packageName: string,
      metadata: PackageManifestUpdate,
   ): Promise<void> {
      const packagePath = this.packageRoot(packageName);
      const manifestPath = safeJoinUnderRoot(packagePath, "publisher.json");
      // Where the write lands, settled before anything is written: inside
      // the package. A manifest that is a link out of it is not written; one
      // that is a link inside it is replaced by the file itself (the rename
      // below replaces the link, never writes through it).
      try {
         await confinedPackagePath(packagePath, pathToFileURL(manifestPath));
      } catch (error) {
         if (!(error instanceof ImportOutsidePackageError)) throw error;
         throw new BadRequestError(
            `The package's publisher.json leads outside the package, so ` +
               `Publisher does not write it. Replace it with the file itself.`,
         );
      }

      try {
         let existingManifest: Record<string, unknown> = {};
         let existingRead = false;
         try {
            const read = await readPackageManifest(packagePath);
            if ("manifest" in read) {
               existingManifest = read.manifest;
               existingRead = true;
            } else {
               logger.warn(`Could not read manifest for ${packageName}`);
            }
         } catch (_err) {
            logger.warn(`Could not read manifest for ${packageName}`);
         }

         const updatedManifest = mergePackageManifest(
            existingManifest,
            metadata,
         );

         // Recorded outside the package directory so nothing the package's
         // content carries is ever read as its install location. Never
         // cleared from here. Written before the manifest, so a manifest that
         // cannot be written does not lose it.
         if (metadata.location !== undefined && metadata.location !== "") {
            const recordPath = this.installRecordPath(packageName);
            await fs.promises.mkdir(path.dirname(recordPath), {
               recursive: true,
            });
            await fs.promises.writeFile(
               recordPath,
               JSON.stringify({ location: metadata.location }, null, 2),
               "utf-8",
            );
         }

         // An update that changes nothing in the manifest (an install that
         // only records its location) leaves the file alone, so it cannot
         // fail after the install has committed.
         if (
            !existingRead ||
            !isDeepStrictEqual(existingManifest, updatedManifest)
         ) {
            // The rename below would replace a file its mode says not to
            // write; a read-only manifest is refused with its errno.
            await fs.promises
               .access(manifestPath, fs.constants.W_OK)
               .catch((error: NodeJS.ErrnoException) => {
                  if (error.code !== "ENOENT") throw error;
               });
            // A temporary file beside it, renamed over it: the rename
            // replaces whatever is at the path, a link included, rather than
            // writing through it.
            const temporary = path.join(
               packagePath,
               `.publisher.json.${crypto.randomUUID()}.tmp`,
            );
            try {
               await fs.promises.writeFile(
                  temporary,
                  JSON.stringify(updatedManifest, null, 2),
                  { encoding: "utf-8", flag: "wx" },
               );
               await fs.promises.rename(temporary, manifestPath);
            } catch (error) {
               await fs.promises.rm(temporary, { force: true }).catch(() => {});
               throw error;
            }
         }
         logger.info(`Updated publisher.json for ${packageName}`);
      } catch (error) {
         logger.error(`Failed to update publisher.json`, { error });
         throw new Error(`Failed to update package manifest`, { cause: error });
      }
   }

   /** The package's publisher.json as it is on disk, or null when there is none. */
   private async readPackageManifestFile(
      packageName: string,
   ): Promise<string | null> {
      const packagePath = this.packageRoot(packageName);
      try {
         return await fs.promises.readFile(
            safeJoinUnderRoot(packagePath, "publisher.json"),
            "utf-8",
         );
      } catch (error) {
         if ((error as NodeJS.ErrnoException).code === "ENOENT") return null;
         throw error;
      }
   }

   /**
    * Put back the publisher.json {@link readPackageManifestFile} read (null:
    * there was none), the way {@link writePackageManifest} writes it: a
    * temporary file renamed over it. A restore that fails is logged.
    */
   private async restorePackageManifestFile(
      packageName: string,
      text: string | null,
   ): Promise<boolean> {
      const packagePath = this.packageRoot(packageName);
      const manifestPath = safeJoinUnderRoot(packagePath, "publisher.json");
      const temporary = path.join(
         packagePath,
         `.publisher.json.${crypto.randomUUID()}.tmp`,
      );
      try {
         if (text === null) {
            await fs.promises.rm(manifestPath, { force: true });
            return true;
         }
         await fs.promises.writeFile(temporary, text, {
            encoding: "utf-8",
            flag: "wx",
         });
         await fs.promises.rename(temporary, manifestPath);
         return true;
      } catch (error) {
         await fs.promises.rm(temporary, { force: true }).catch(() => {});
         logger.error(
            "Could not restore publisher.json after a refused PATCH",
            {
               environmentName: this.environmentName,
               packageName,
               error: errMessage(error),
            },
         );
         return false;
      }
   }

   /** Update the package and write its row, as {@link addPackage} does. */
   public async updatePackage(
      packageName: string,
      body: ApiPackage,
      options: Parameters<Environment["updatePackageInMemory"]>[2] = {},
   ) {
      return this.withPackageWrite(async () => {
         await this.assertPackageSpelling(packageName);
         const updated = await this.updatePackageInMemory(
            packageName,
            body,
            options,
         );
         await this.packageRowHook?.(packageName);
         return updated;
      });
   }

   private async updatePackageInMemory(
      packageName: string,
      body: ApiPackage,
      options: {
         /**
          * Judges `body` under the lock, against the metadata the update
          * applies to (`previous` is absent): returns the body to apply, or
          * throws to refuse it with nothing changed.
          */
         admit?: AdmitUpdate;
      } = {},
   ) {
      assertSafePackageName(packageName);
      if (body.manifestLocation) {
         refuseUnderSimulation("binding a package's manifest");
      }
      // An install downloads before taking the lock, so a PATCH arriving then
      // would land on the copy about to be swapped away. Wait for loads in
      // flight and apply to whatever is resident afterwards (or 404).
      await this.awaitPackageLoads(packageName);
      return this.withPackageLock(packageName, () =>
         this._updatePackageLocked(packageName, body, {
            recordLocation: false,
            admit: options.admit,
         }),
      );
   }

   /**
    * The load gates' refusal for a package under the listing (`explores`,
    * `queryableSources`) a body would give it, empty when the body leaves the
    * listing as it is or the gates pass. The package keeps its own listing.
    */
   private async gatesRefuseUnder(
      pkg: Package,
      body: ApiPackage,
   ): Promise<string> {
      const existing = pkg.getPackageMetadata();
      const { explores, queryableSources } = resolvePatchedSettings(
         body,
         existing,
      );
      const listing = (e?: string[], q?: string) =>
         JSON.stringify([e ?? null, q ?? "declared"]);
      if (
         listing(explores, queryableSources) ===
         listing(existing.explores, existing.queryableSources)
      ) {
         return "";
      }
      try {
         await applyLoadGates(pkg, { explores, queryableSources });
         return "";
      } catch (error) {
         if (error instanceof BadRequestError) return error.message;
         throw error;
      }
   }

   /** Apply a metadata PATCH to a loaded package. Caller holds the package mutex. */
   private async _updatePackageLocked(
      packageName: string,
      requested: ApiPackage,
      options: {
         /** See updatePackage: judged here, against what this apply reads. */
         admit?: AdmitUpdate;
         /**
          * Record the body's `location` as the install location. True only
          * for an install; a PATCH never names a new location here (the
          * controller refuses one, PACKAGE_NOT_VERSIONED).
          */
         recordLocation: boolean;
         /** The install already ran the gates under this body's listing, inside its swap. */
         regated?: boolean;
         /**
          * The install already bound the body's `manifestLocation` (or, null,
          * none) before it committed: it is recorded, not bound again.
          */
         manifestBound?: boolean;
      },
   ) {
      const _package = this.resident(packageName);
      if (!_package) {
         throw new PackageNotFoundError(`Package ${packageName} not found`);
      }
      // `setPackageMetadata` replaces the whole object, so omitted fields
      // carry over; a wiped `explores` would silently serve every model.
      const existing = _package.getPackageMetadata();
      // Under the lock and against this metadata, so a PATCH racing another
      // is judged against what the first one left, not what it read before.
      const body = options.admit
         ? options.admit(requested, existing)
         : requested;
      // Normalized as the worker normalizes on-disk explores, so publish and
      // reload agree.
      const normalizedExplores = body.explores?.map(normalizeModelPath);
      // An explicit null clears it, reverting to live.
      const manifestLocation =
         body.manifestLocation !== undefined
            ? body.manifestLocation
            : existing.manifestLocation;
      // The settings a reload would lose resolve in one place, which the
      // refusal of a change a reload discards reads too. `scope` and
      // `materialization` apply when provided and are otherwise preserved; a
      // schedule change re-arms the scheduler on its next tick. Null counts
      // as omitted, so a client serializing unset fields as null neither
      // trips the policy gate below (failing an orchestrated run) nor resets
      // the policy. `manifestLocation` differs: null there clears.
      const scopeProvided = body.scope != null;
      const materializationProvided = body.materialization != null;
      const editingPolicy = scopeProvided || materializationProvided;
      const {
         description,
         explores,
         queryableSources,
         scope,
         queryMetadata,
         materialization,
      } = resolvePatchedSettings(body, existing);
      // Judged before the listing goes live, so a query meanwhile is served
      // under the old one. Only a change to what is queryable re-runs them.
      const gateMsg = options.regated
         ? ""
         : await this.gatesRefuseUnder(_package, body);
      // The freshness lines in force before the edit, which a policy PATCH
      // is not refused for: only the lines it introduces are.
      const freshnessBefore = editingPolicy
         ? new Set(_package.formatFreshnessGateText().split("\n"))
         : undefined;
      // Omitted (or null) fields carry over, so a rebind PATCH keeps the
      // `location` a reload reinstalls from and the `resource` an
      // orchestrator identifies the package by. An empty string is a value.
      _package.setPackageMetadata({
         name: body.name != null ? body.name : existing.name,
         description,
         resource: body.resource != null ? body.resource : existing.resource,
         location:
            options.recordLocation && body.location != null
               ? body.location
               : existing.location,
         explores,
         queryableSources,
         manifestLocation,
         materialization,
         queryMetadata,
         scope,
      });

      // Strict-reject like publish, restoring the prior metadata first so a
      // bad update neither persists nor changes the served surface. Each check
      // runs only when the body touches its fields, so a PATCH is never newly
      // rejected for a warning the load tolerated (and a post-swap update
      // never fails, leaving the new tree serving unrecorded).
      // A policy edit is judged by the freshness checks too, which read the
      // package's schedule and window: a PATCH never introduces a finding
      // the load would refuse.
      const policyMsg = editingPolicy
         ? [
              _package.formatInvalidPersistencePolicy(),
              ..._package
                 .formatFreshnessGateText()
                 .split("\n")
                 .filter((line) => !freshnessBefore?.has(line)),
           ]
              .filter(Boolean)
              .join("\n")
         : "";
      const exploresMsg =
         normalizedExplores !== undefined
            ? _package.formatInvalidExplores()
            : "";
      const invalidMsg = [exploresMsg, policyMsg, gateMsg]
         .filter(Boolean)
         .join("\n");
      if (invalidMsg) {
         _package.setPackageMetadata(existing);
         throw new BadRequestError(invalidMsg);
      }
      // A PATCH (not an install) that names a manifest refuses one that does
      // not bind, with nothing of the PATCH applied: what to put back.
      const refusesFailedBind =
         !options.recordLocation && !!body.manifestLocation;
      // A clear that fails binds nothing new, so it is undone as a refusal is.
      const clears =
         body.manifestLocation !== undefined && !body.manifestLocation;
      const undoesOnFailure =
         refusesFailedBind || (!options.recordLocation && clears);
      const nameBefore = _package.getPackageName();
      const manifestFileBefore = undoesOnFailure
         ? await this.readPackageManifestFile(packageName)
         : undefined;
      const bindingBefore = _package.materialization().binding.bindingState();

      // After the checks, so a refused PATCH leaves the name as it was.
      if (body.name) {
         _package.setName(body.name);
      }

      // Read before the write: a manifest edited on disk since this copy
      // loaded keeps that edit through the write, unserved.
      const manifestServed = await _package.servedFileCurrent("publisher.json");
      await this.writePackageManifest(packageName, {
         name: packageName,
         description: body.description ?? undefined,
         location: options.recordLocation
            ? (body.location ?? undefined)
            : undefined,
         explores: normalizedExplores,
         queryableSources: body.queryableSources ?? undefined,
         manifestLocation: body.manifestLocation,
         scope: scopeProvided ? body.scope : undefined,
         queryMetadata: body.queryMetadata ?? undefined,
         materialization: materializationProvided
            ? body.materialization
            : undefined,
      });
      // The copy serving now is the one this write describes, when it
      // started from the manifest that copy served.
      if (manifestServed) {
         await _package.noteServedFileWritten("publisher.json");
      }

      // Back to the metadata, name and file from before the PATCH, and what
      // served if the file went as far as moving it.
      const undoPatch = async () => {
         _package.setPackageMetadata(existing);
         _package.setName(nameBefore);
         const restored = await this.restorePackageManifestFile(
            packageName,
            manifestFileBefore ?? null,
         );
         // Back to what served, or, the restore failed, a refused
         // manifest left on disk that no load served.
         if (restored && manifestServed) {
            await _package.noteServedFileWritten("publisher.json");
         } else {
            _package.forgetServedFile("publisher.json");
         }
      };
      // Apply a manifestLocation change now: a URI rebinds, null/empty binds
      // what this server's own store holds, else reverts to live.
      if (options.manifestBound) {
         // The surface may have changed with no file changing.
         await _package.relintReports();
      } else if (body.manifestLocation && refusesFailedBind) {
         // May recompile, so reported as loading; and refused, it is undone
         // within the same load, reporting the binding from before it.
         await this.refusableBind(_package, async () => {
            try {
               await this.bindManifest(
                  _package,
                  body.manifestLocation as string,
                  "always",
                  undefined,
                  "refuse",
               );
            } catch (error) {
               if (!(error instanceof ManifestBindFailedError)) throw error;
               // Refused: the PATCH is undone, file and metadata first, since
               // the local-store rule reads the manifest location, then what
               // the package served if the bind got as far as moving it.
               await undoPatch();
               if (error.applied) {
                  await this.restoreBinding(_package, bindingBefore);
               }
               throw error;
            }
         });
      } else if (body.manifestLocation) {
         // May recompile, so reported as loading.
         await this.trackPackageLoad(packageName, () =>
            this.bindManifest(
               _package,
               body.manifestLocation as string,
               "always",
               undefined,
               "serve-live",
            ),
         );
      } else if (clears) {
         const wasBound =
            _package.materialization().binding.hasBoundTableNameManifest() ||
            _package.materialization().hasBoundExtractEntries();
         // May recompile (which relints), so reported as loading.
         const recompiled = await this.trackPackageLoad(packageName, () =>
            this.bindLocalStoreOrLive(_package, wasBound),
         ).catch(async (error: unknown) => {
            if (undoesOnFailure) {
               await undoPatch();
               // The clear may have gone live before it failed.
               if (
                  _package.materialization().binding.bindingState()
                     .manifestBindingStatus !==
                  bindingBefore.manifestBindingStatus
               ) {
                  await this.restoreBinding(_package, bindingBefore);
               }
            }
            throw error;
         });
         if (!recompiled) await _package.relintReports();
      } else {
         // The surface may have changed with no file changing.
         await _package.relintReports();
      }

      // Its list entry names the description this may have changed.
      await this.recordPackageCompile(
         packageName,
         _package.getLastCompile(),
         _package,
      );
      return _package.getPackageMetadata();
   }

   /**
    * The package's registration: LOADING, SERVING (configured or loaded) or
    * UNLOADING, with when it was registered. Undefined when it is not.
    */
   public getPackageStatus(packageName: string): PackageInfo | undefined {
      return this.lifecycle.statusOf(packageName);
   }

   /**
    * Register a package configured for this environment (from the config file
    * or the database) before it is loaded: it is listed, not serving, and its
    * first request loads it (listing never loads).
    */
   public registerConfiguredPackage(
      packageName: string,
      /** Where it was placed from, when the caller knows: what its list entry names. */
      location?: string,
   ): void {
      if (location) this.configuredLocations.set(packageName, location);
      this.transition(packageName, { type: "configure" });
   }

   /** See {@link registerConfiguredPackage}. */
   private readonly configuredLocations = new Map<string, string>();

   /**
    * Package copies held in memory whose sandbox a lookup has built but whose
    * instance has not opened yet, so in no open-instance count. A copy builds
    * its sandbox only on a lookup of `duckdb` or of an unnamed connection
    * (its data files, or a model reading them), which its load makes: a copy
    * with no sandbox after its load (a warehouse-only package) never opens
    * one, and one whose sandbox is open is among the open instances.
    */
   public loadedPackageCopiesWithUnopenedSandbox(): number {
      const copies = [
         ...this.packages.values(),
         ...(this.versionService?.cache.entries() ?? []).map(([, , v]) => v),
      ];
      return copies.filter((copy) =>
         ownsUnopenedDuckDBConnection(copy.getMalloyConfig()),
      ).length;
   }

   /**
    * The loaded versions memory pressure may unload, least recently used
    * first: each with when it was last served, whether it may be its
    * package's `latest`, and whether in-flight work pins it: a DuckDB call
    * on its own connections (its sandbox), a materialization of it
    * registered and not yet settled (registerVersionBuild), from its
    * planning to its last step, extract-only builds included, or stored
    * tables it serves from its own in-memory sandbox, which an unload would
    * lose. Loads and reads nothing.
    */
   public versionUnloadCandidates(): {
      packageName: string;
      versionId: string;
      lastUsedAt: number;
      mayBeLatest: boolean;
      pinned: boolean;
   }[] {
      const versions = this.versionService;
      if (!versions) return [];
      return versions.cache
         .leastRecentlyUsed()
         .map(({ packageName, versionId, loaded, lastUsedAt }) => ({
            packageName,
            versionId,
            lastUsedAt,
            mayBeLatest: versions.mayBeLatest(packageName, versionId),
            pinned:
               ownedDuckDBCallsInFlight(loaded.getMalloyConfig()) > 0 ||
               this.isVersionBuilding(packageName, versionId) ||
               servesTablesFromItsSandbox(loaded),
         }));
   }

   /**
    * Unload one loaded version to free its memory: out of the cache, its
    * connections released after the drain every retired generation gets
    * (RETIRED_CONNECTION_DRAIN_MS), so a statement that already holds it
    * finishes. It stays published: the next request for it loads it again,
    * admitted as any load is.
    */
   public unloadVersionForMemory(packageName: string, versionId: string): void {
      if (!this.versionService) return;
      // A build registered since the pick keeps its copy until it settles.
      this.takeOutOfService(packageName, versionId, {
         kind: "memory_unloaded",
      });
   }

   /**
    * Packages actually serving: registered packages minus failed ones.
    * Disjoint from getFailedPackages() so the readiness line never
    * double-counts a configured package whose location never mounted.
    * Triggers no load.
    */
   public getServingPackageCount(): number {
      return this.lifecycle.servingCount();
   }

   /**
    * Each package copy held in memory that materializes anything, with its
    * materialization summary: the unversioned packages, then each loaded
    * version. Loads nothing.
    */
   public materializationSummaries(): {
      packageName: string;
      versionId?: string;
      summary: NonNullable<
         ReturnType<PackageMaterialization["materializationSummary"]>
      >;
   }[] {
      const copies: [string, string | undefined, Package][] = [
         // The copy's own name: a key of `packages` is folded (packageKeyOf).
         ...[...this.packages.values()].map(
            (pkg) =>
               [pkg.getPackageName(), undefined, pkg] as [
                  string,
                  undefined,
                  Package,
               ],
         ),
         ...(this.versionService
            ? [...this.versionService.cache.entries()].map(
                 ([name, versionId, pkg]) =>
                    [name, versionId, pkg] as [string, string, Package],
              )
            : []),
      ];
      return copies.flatMap(([packageName, versionId, pkg]) => {
         const summary = pkg.materialization().materializationSummary();
         return summary
            ? [
                 {
                    packageName,
                    ...(versionId !== undefined && { versionId }),
                    summary,
                 },
              ]
            : [];
      });
   }

   /**
    * Record why a configured package's location never mounted. Wins over a
    * load failure in {@link getFailedPackages}: an unmounted package is still
    * registered, so its lazy load later fails on a missing manifest, which
    * would hide a typo'd `location`.
    */
   public setPackageMountError(
      packageName: string,
      message: string,
      error?: unknown,
   ): void {
      this.transition(packageName, {
         type: "recordMountError",
         message,
         ...extractFindingsOf(error),
      });
   }

   /**
    * How to publish a configured package again after its boot-time publish
    * was refused. A refused publish places nothing, so without it the package
    * had no files at all: `/compile` could not report why it failed, a
    * failure that clears on its own (a table created after boot) could never
    * recover, and every request answered a misleading "manifest does not
    * exist". Its next access runs this instead: a publish that now succeeds
    * serves the version, and one that still fails answers its own error.
    * `fingerprint` reads the location's model files cheaply, so a change to
    * them retries at once whatever the backoff (configured_publish_retry.ts).
    *
    * `releaseMount`, for a remote location whose boot publish failed on a
    * transient database error: `publish` reads the copy boot fetched, kept
    * for it, and this removes that copy once nothing will publish from it
    * again (it published, it failed for a reason a retry of the same files
    * cannot clear, the package was deleted, or the environment closed).
    */
   public setConfiguredPublishRetry(
      packageName: string,
      publish: () => Promise<unknown>,
      fingerprint?: () => Promise<string | undefined>,
      releaseMount?: () => Promise<void>,
   ): void {
      this.dropConfiguredPublishRetry(packageName);
      this.configuredPublishRetries.set(packageName, {
         publish,
         fingerprint,
         failures: 0,
         notBefore: 0,
         ...(releaseMount ? { releaseMount } : {}),
      });
   }

   /**
    * Record a configured package whose boot publish was refused and that can
    * NOT be published again: a remote location whose publish failed for a
    * reason other than a transient database error, whose mount is removed
    * after boot. Its reads answer the boot publish's own error (as a local
    * package's do after a failed retry) instead of "Package manifest … does
    * not exist", and never publish; it waits for the next `--init`.
    */
   public setConfiguredPublishRefused(
      packageName: string,
      error: unknown,
   ): void {
      this.dropConfiguredPublishRetry(packageName);
      this.configuredPublishRetries.set(packageName, {
         publish: () => Promise.reject(error),
         failures: 1,
         notBefore: Number.POSITIVE_INFINITY,
         lastError: error,
      });
   }

   /**
    * Forget `packageName`'s configured publish retry, removing the remote
    * copy it kept once any publish running from it has settled.
    */
   private dropConfiguredPublishRetry(packageName: string): void {
      const entry = this.configuredPublishRetries.get(packageName);
      this.configuredPublishRetries.delete(packageName);
      if (entry) this.releaseConfiguredPublishMount(packageName, entry);
   }

   /**
    * Remove the remote copy `entry` kept for its publish (see
    * {@link setConfiguredPublishRetry}), once any publish of the package
    * running now has settled, so none reads a copy being removed.
    */
   private releaseConfiguredPublishMount(
      packageName: string,
      entry: ConfiguredPublishRetry,
   ): void {
      const release = entry.releaseMount;
      if (!release) return;
      entry.releaseMount = undefined;
      const running = this.configuredPublishRetriesRunning.get(packageName);
      void (running ?? Promise.resolve())
         .catch(() => undefined)
         .then(release)
         .catch((error: unknown) =>
            logger.warn("Could not remove a configured package's kept copy", {
               environmentName: this.environmentName,
               packageName,
               error: errMessage(error),
            }),
         );
   }

   /**
    * {@link retryConfiguredPublish} for callers that resolve a version before
    * they read the package (a materialization run). Resolves at once when the
    * package is loaded, has no refused publish to retry, or the caller names a
    * version (only the default resolution publishes).
    */
   public async publishRefusedConfiguredPackage(
      packageName: string,
      requestedVersion?: string,
   ): Promise<void> {
      if (requestedVersion !== undefined) return;
      if (this.hasResident(packageName)) return;
      if (!this.configuredPublishRetries.has(packageName)) return;
      if (this.versionService) {
         const loaded = await this.versionService.getLoaded(packageName);
         if (loaded) return;
      }
      await this.retryConfiguredPublish(packageName);
   }

   /**
    * Run a refused configured package's publish again (see
    * {@link setConfiguredPublishRetry}). One run at a time per package; the
    * callers waiting on it share its outcome. Between failures it backs off
    * (configured_publish_retry.ts), answering the last failure without
    * publishing unless the package's files changed. Holds no package lock: a
    * package's first version takes that lock itself, and a delete waits for a
    * running retry before it takes the lock (see deletePackage). Resolves when
    * there is nothing to retry or the retry published a version; rejects with
    * the publish's own error otherwise.
    */
   private async retryConfiguredPublish(packageName: string): Promise<void> {
      const entry = this.configuredPublishRetries.get(packageName);
      if (!entry) return;
      let running = this.configuredPublishRetriesRunning.get(packageName);
      if (!running) {
         const fingerprint = await entry.fingerprint?.();
         // Dropped meanwhile (a delete, or a retry set in its place): it
         // publishes nothing, so a delete never meets a version it did not
         // wait for, and no publish reads a kept copy being removed.
         if (this.configuredPublishRetries.get(packageName) !== entry) return;
         // Re-read after the await: another caller may have started one.
         running = this.configuredPublishRetriesRunning.get(packageName);
         if (!running) {
            const changed =
               fingerprint !== undefined &&
               fingerprint !== entry.lastFingerprint;
            if (Date.now() < entry.notBefore && !changed) {
               throw entry.lastError;
            }
            running = this.runConfiguredPublish(
               packageName,
               entry,
               fingerprint,
            );
            this.configuredPublishRetriesRunning.set(packageName, running);
         }
      }
      await running;
   }

   private async runConfiguredPublish(
      packageName: string,
      entry: ConfiguredPublishRetry,
      fingerprint: string | undefined,
   ): Promise<void> {
      try {
         await entry.publish();
         if (this.configuredPublishRetries.get(packageName) === entry) {
            this.configuredPublishRetries.delete(packageName);
            this.transition(packageName, { type: "clearProblems" });
         }
         this.releaseConfiguredPublishMount(packageName, entry);
         this.transientRetries.succeeded(transientKey("load", packageName));
      } catch (error) {
         entry.failures += 1;
         entry.notBefore = Date.now() + backoffAfter(entry.failures);
         entry.lastError = error;
         entry.lastFingerprint = fingerprint;
         if (entry.releaseMount && !isTransientDatabaseError(error)) {
            // A remote copy cannot change, so a failure a retry of the same
            // files cannot clear refuses it until the next --init, as a
            // remote boot publish that failed that way is.
            entry.notBefore = Number.POSITIVE_INFINITY;
            this.releaseConfiguredPublishMount(packageName, entry);
         }
         if (this.configuredPublishRetries.get(packageName) === entry) {
            // The location mounted; its package did not load. A load error,
            // so /status names the real cause, replacing the boot record,
            // unless a transient error is still being retried.
            this.transition(packageName, { type: "clearProblems" });
            if (!this.noteConfiguredPublishFailure(packageName, error)) {
               this.transition(packageName, {
                  type: "recordLoadError",
                  message: redactSecrets(errMessage(error)),
                  ...extractFindingsOf(error),
               });
            }
         }
         throw error;
      } finally {
         this.configuredPublishRetriesRunning.delete(packageName);
      }
   }

   /**
    * A configured package's publish (its first load, at boot or on a retry)
    * failed. On a transient database error the publish is run again in the
    * background, with backoff, up to the cap. Returns whether the failure
    * is still being retried, so not yet reported: the caller records a load
    * error otherwise. After the last attempt the load error it records
    * carries `transient`, `attempts` and `lastError` (packageLoadProblems).
    */
   public noteConfiguredPublishFailure(
      packageName: string,
      error: unknown,
   ): boolean {
      const key = transientKey("load", packageName);
      // A remote location refused at boot, or since, is not run again: its
      // copy is gone, or holds files that cannot change.
      const retry = this.configuredPublishRetries.get(packageName);
      if (
         !isTransientDatabaseError(error) ||
         !retry ||
         retry.notBefore === Number.POSITIVE_INFINITY
      ) {
         this.transientRetries.forget(key);
         return false;
      }
      const failure = this.transientRetries.failed(key, error, () => {
         const entry = this.configuredPublishRetries.get(packageName);
         if (!entry) {
            this.transientRetries.forget(key);
            return;
         }
         // The background retry is the backoff: run it now.
         entry.notBefore = 0;
         this.retryConfiguredPublish(packageName).catch(() => undefined);
      });
      logger.warn(
         failure.exhausted
            ? "Gave up publishing a configured package after transient database errors"
            : "A transient database error stopped a configured package's publish; it is published again in the background",
         { packageName, attempts: failure.attempts, error: failure.lastError },
      );
      return !failure.exhausted;
   }

   /**
    * Record a runtime add that failed before the package could serve, for
    * /status. Skipped while the name is registered (a failed re-install
    * rolled back, so nothing failed). Names are the caller's, so the record
    * is capped, oldest dropped first; boot-time mount errors are not capped.
    */
   public recordPackageAddFailure(packageName: string, message: string): void {
      this.lifecycle.recordAddFailure(packageName, message);
   }

   /** Forget any recorded failure for a package, whatever its cause. */
   private clearPackageLoadFailure(packageName: string): void {
      this.dropConfiguredPublishRetry(packageName);
      // Only the package's own first load: a version's rebind or bind
      // retry is that version's, and goes when the version stops serving
      // (getExhaustedTransientFailures, and the retry's own check).
      this.transientRetries.forget(transientKey("load", packageName));
      this.transition(packageName, { type: "clearProblems" });
   }

   /**
    * Packages configured for, or added to, this environment that did not load,
    * and why.
    */
   public getFailedPackages(): ReadonlyMap<string, string> {
      return this.lifecycle.failures();
   }

   /**
    * The `#(extract)` declaration findings of each package in
    * {@link getFailedPackages} whose load failed on them.
    */
   public getFailedExtractFindings(): ReadonlyMap<
      string,
      readonly ExtractDeclarationFinding[]
   > {
      return this.lifecycle.failureExtractFindings();
   }

   /**
    * The first loads, version rebinds and manifest binds a transient
    * database error stopped on every attempt the retries allow, for
    * `/status` `loadErrors` (`transient: true`). A load still being retried
    * is not here: until its last attempt it is a load not yet done, not a
    * failure.
    *
    * An unversioned package's bind belongs to the copy that serves: once it
    * is gone (unloaded, replaced), so is its failure. A version's rebind or
    * bind stays, not serving once its copy is gone, until the version loads
    * again ({@link forgetVersionTransientFailures}), binds, or is deleted.
    */
   public getExhaustedTransientFailures(): ExhaustedTransientFailure[] {
      const out: ExhaustedTransientFailure[] = [];
      for (const [key, failure] of this.transientRetries.exhausted()) {
         const { work, packageName, versionId } = parseTransientKey(key);
         const serving =
            work !== "load" &&
            (versionId !== undefined
               ? this.versionService?.cache.peek(packageName, versionId) !==
                 undefined
               : this.hasResident(packageName));
         if (
            work !== "load" &&
            !serving &&
            (versionId === undefined ||
               !this.holdsVersion(packageName, versionId))
         ) {
            this.transientRetries.forget(key);
            this.dropBindAttempt(key);
            continue;
         }
         out.push({
            work,
            packageName,
            ...(versionId !== undefined ? { versionId } : {}),
            serving,
            failure,
         });
      }
      return out;
   }

   /**
    * Whether this environment may still hold the version: its row as last
    * read is there, or the rows are not read yet (see unreadVersionRows).
    */
   private holdsVersion(packageName: string, versionId: string): boolean {
      return (
         !this.statusVersionsPrimed ||
         this.statusSnapshot.dirtyPackages().includes(packageName) ||
         this.statusSnapshot.hasVersion(packageName, versionId)
      );
   }

   /**
    * Per copy loaded, the version's rebind and bind failures recorded before
    * its load began, forgotten once the copy is cached.
    */
   private readonly failuresBeforeLoad = new WeakMap<
      Package,
      Map<string, TransientFailure>
   >();

   /** The version's rebind and bind failures recorded now, by key. */
   private versionTransientFailures(
      packageName: string,
      versionId: string,
   ): Map<string, TransientFailure> {
      const recorded = new Map<string, TransientFailure>();
      for (const work of ["rebind", "bind"] as const) {
         const key = transientKey(work, packageName, versionId);
         const failure = this.transientRetries.get(key);
         if (failure !== undefined) recorded.set(key, failure);
      }
      return recorded;
   }

   /**
    * A copy of the version was cached: the failures
    * {@link versionTransientFailures} found before its load are over. One recorded since (a new attempt, or
    * the load's own bind) is a different record, and stays.
    */
   private forgetVersionTransientFailures(
      earlier: Map<string, TransientFailure>,
   ): void {
      for (const [key, failure] of earlier) {
         if (this.transientRetries.get(key) !== failure) continue;
         this.transientRetries.forget(key);
         this.dropBindAttempt(key);
      }
   }

   /**
    * SERVING packages that answer from a model older than their latest
    * compile: their most recent reload failed to compile, so the served model
    * is stale relative to the files on disk; or a recompile kept a file's
    * last good model because a table under that file changed
    * (`Package.getKeptModelStaleness`). Disjoint from
    * {@link getFailedPackages} in practice (a successful load clears the
    * record; a failed first load records a load failure instead).
    */
   public getStaleCompileErrors(): ReadonlyMap<string, StaleCompileError> {
      const stale = new Map(this.lifecycle.staleRecords());
      for (const pkg of this.packages.values()) {
         // The copy's name: a key of `packages` is folded (packageKeyOf).
         const packageName = pkg.getPackageName();
         const kept = pkg.getKeptModelStaleness();
         if (kept && !stale.has(packageName)) stale.set(packageName, kept);
      }
      return stale;
   }

   /**
    * The packages whose most recent reload refused their files, so they
    * serve a model older than those files: a run would build what the reload
    * refused. Unlike {@link getStaleCompileErrors}, a package that kept a
    * file's model over a changed table is not here: its files are the ones
    * that model compiled from.
    */
   public getRefusedReloads(): ReadonlyMap<string, StaleCompileError> {
      return this.lifecycle.staleRecords();
   }

   /**
    * The packages a build refuses (409) because their last reload refused
    * their files: {@link getRefusedReloads} less those whose reloads only ran
    * out of time, which found nothing wrong with the files. Only the build's
    * up-front refusals read this; a plan derived from the files still counts
    * every stale record (servesOlderModel), since a timed-out reload of
    * edited files serves an older model than its files too.
    */
   public getBuildRefusingReloads(): ReadonlySet<string> {
      return new Set(
         [...this.lifecycle.staleRecords()]
            .filter(([, stale]) => stale.timedOutOnly !== true)
            .map(([packageName]) => packageName),
      );
   }

   /** Whether `packageName` has published versions, loaded or recorded. */
   private async hasVersions(
      packageName: string,
      options: { versioned?: boolean },
   ): Promise<boolean> {
      const versions = this.versionService;
      return (
         options.versioned === true ||
         (versions !== null &&
            (versions.cache.loadedVersionsOf(packageName).length > 0 ||
               (await versions.hasVersionRecords(packageName))))
      );
   }

   /**
    * Every change to a package's phase or problems goes through here, and
    * keeps the package registry in step: a package has a node exactly while
    * it is registered.
    */
   private transition(packageName: string, event: PackageLifecycleEvent): void {
      this.lifecycle.apply(packageName, callerVisibleEvent(event));
      if (this.lifecycle.isRegistered(packageName)) {
         this.packageNodes.ensure(packageName);
      } else {
         this.packageNodes.remove(packageName);
      }
   }

   /**
    * The package's node while it is registered (§1.1), under exactly this
    * spelling (SD-A6); never loads anything.
    */
   public packageNode(packageName: string): PackageNode<Package> | undefined {
      const node = this.packageNodes.get(packageName);
      return node?.name === packageName ? node : undefined;
   }

   /**
    * The unversioned copy served under exactly `name`. `packages` is keyed
    * by the folded name (packageKeyOf, SD-A6), so a read checks the
    * spelling: a name that differs only in case is another package, and
    * never reads this one's copy.
    */
   private resident(name: string): Package | undefined {
      const pkg = this.packages.get(packageKeyOf(name));
      return pkg !== undefined && pkg.getPackageName() === name
         ? pkg
         : undefined;
   }

   private hasResident(name: string): boolean {
      return this.resident(name) !== undefined;
   }

   /** Stop serving the unversioned copy under exactly `name`, if any. */
   private dropResident(name: string): void {
      if (this.hasResident(name)) this.packages.delete(packageKeyOf(name));
   }

   /**
    * The spelling of a package this environment holds whose name differs
    * from `name` only in letter case (SD-A6): its registered node, its
    * served copy, or its folder, which an unloaded package, versioned or
    * not, still has. Undefined when there is none. `strict`, for a
    * publish: a folder of another spelling counts even when one spelled
    * `name` exists beside it, as it can on a case-sensitive file system.
    */
   private async packageCaseVariant(
      name: string,
      strict: boolean,
   ): Promise<string | undefined> {
      const node = this.packageNodes.get(name);
      if (node !== undefined && node.name !== name) return node.name;
      const served = this.packages.get(packageKeyOf(name));
      if (served !== undefined && served.getPackageName() !== name) {
         return served.getPackageName();
      }
      if (!strict && node !== undefined) return undefined;
      let entries: string[];
      try {
         entries = await fs.promises.readdir(this.environmentPath);
      } catch (error) {
         // No folder yet holds no variant; any other failure (EACCES) is
         // not "no conflict".
         if ((error as NodeJS.ErrnoException).code === "ENOENT") {
            return undefined;
         }
         throw error;
      }
      if (!strict && entries.includes(name)) return undefined;
      return caseVariantOf(name, entries);
   }

   /**
    * Refuse a request that names a package in another letter case than the
    * one it was registered under (SD-A6): 404, naming the registered
    * spelling. A package is identified by its folded name, but requests
    * match it only as spelled.
    */
   public async assertPackageSpelling(name: string): Promise<void> {
      if (
         this.hasResident(name) ||
         this.packageNodes.get(name)?.name === name
      ) {
         return;
      }
      const registered = await this.packageCaseVariant(name, false);
      if (registered !== undefined) throw this.wrongSpelling(name, registered);
   }

   /** The 404 for `name`, which differs only in case from `registered`. */
   private wrongSpelling(name: string, registered: string): Error {
      return new PackageNotFoundError(
         `Package ${name} not found in environment ${this.environmentName}; ` +
            `it has a package named ${registered}. Package names match only as spelled, letter case included.`,
      );
   }

   /**
    * Refuse a publish of `name` beside a package whose name differs only
    * in letter case (SD-A6): 409 `PACKAGE_NAME_CASE_CONFLICT`. On a
    * case-insensitive file system the two would share one folder, so a
    * folder of another spelling refuses it on every OS.
    */
   public async assertNoPackageCaseConflict(name: string): Promise<void> {
      const registered = await this.packageCaseVariant(name, true);
      if (registered !== undefined) {
         throw new PackageVersionError(
            "PACKAGE_NAME_CASE_CONFLICT",
            `Package name ${name} differs only in letter case from the package ${registered} in environment ${this.environmentName}, ` +
               `and the two would share a folder on a case-insensitive file system. Publish it as ${registered}, or choose a name that differs in more than case.`,
         );
      }
   }

   /**
    * Whether the environment's delete is under way (composite 1, SD-F7):
    * from its start every lookup of the environment answers 404, so no new
    * request, run or write reaches it while its packages are reclaimed. A
    * delete that fails closed returns it to live.
    */
   private deletingNow = false;

   public get deleting(): boolean {
      return this.deletingNow;
   }

   /** Mark the environment deleting, or (`false`) live again after a failed delete. */
   public markDeleting(deleting: boolean): void {
      this.deletingNow = deleting;
   }

   /** Package writes admitted and not yet finished (withPackageWrite). */
   private packageWritesInFlight = 0;
   private packageWritesDrained: (() => void)[] = [];

   /**
    * 404 when the environment is being deleted or is closed. Every package
    * write checks it as it starts and again under the package's (or the
    * version's) lock, so a request that resolved the environment just
    * before its delete began never lands after it.
    */
   public assertAcceptingPackageWrites(): void {
      if (this.deletingNow || this.closed) {
         throw new EnvironmentNotFoundError(
            `Environment ${this.environmentName} not found: it is being deleted`,
         );
      }
   }

   /**
    * Run a package write (an add, an update, a publish): refused with 404
    * once the delete has started, and counted while it runs, so the delete
    * waits for every write admitted before it (drainPackageWrites) before
    * it lists the packages to remove.
    */
   public async withPackageWrite<T>(fn: () => Promise<T>): Promise<T> {
      this.assertAcceptingPackageWrites();
      this.packageWritesInFlight++;
      try {
         return await fn();
      } finally {
         if (--this.packageWritesInFlight === 0) {
            const drained = this.packageWritesDrained;
            this.packageWritesDrained = [];
            for (const resolve of drained) resolve();
         }
      }
   }

   /**
    * Settles once no admitted package write is running. Called by the
    * environment's delete after markDeleting, which admits no new one.
    * Takes no lock: a write waits on no lock the delete holds then.
    */
   public drainPackageWrites(): Promise<void> {
      if (this.packageWritesInFlight === 0) return Promise.resolve();
      return new Promise((resolve) => this.packageWritesDrained.push(resolve));
   }

   /** Every package name registered here, loaded or not. */
   public registeredPackageNames(): string[] {
      return [...this.lifecycle.registeredNames()];
   }

   /**
    * Names whose delete is under way, with how many deletes of each are
    * running. See {@link isDeletingPackage}.
    */
   private readonly packagesBeingDeleted = new Map<string, number>();

   /**
    * A delete of this package name is under way. Retrieval reads it when an
    * index build that a reload or a new version replaced finishes: a delete
    * purges the name's rows before it unloads the package, so a build that
    * writes in between must delete its own rows rather than keep them for a
    * package that is about to go.
    */
   public isDeletingPackage(packageName: string): boolean {
      return (this.packagesBeingDeleted.get(packageName) ?? 0) > 0;
   }

   /** Per name, how many deletes have removed a served copy. */
   private readonly packageDeletions = new Map<string, number>();

   /**
    * How many deletes have removed a served copy of this package name. A
    * reload reads it before it reads the package, so its install can tell
    * the package it read from one deleted and registered again meanwhile.
    */
   public packageDeletionCount(packageName: string): number {
      return this.packageDeletions.get(packageName) ?? 0;
   }

   public async deletePackage(
      packageName: string,
      options: DeletePackageOptions = {},
   ): Promise<void> {
      // Marked first, so the name reads as being deleted for the whole
      // delete, the spelling check included.
      this.packagesBeingDeleted.set(
         packageName,
         (this.packagesBeingDeleted.get(packageName) ?? 0) + 1,
      );
      try {
         // On a case-insensitive file system the folder of the package
         // registered in another case is this name's too (SD-A6).
         await this.assertPackageSpelling(packageName);
         await this.deletePackageMarked(packageName, options);
      } finally {
         const left = (this.packagesBeingDeleted.get(packageName) ?? 1) - 1;
         if (left > 0) this.packagesBeingDeleted.set(packageName, left);
         else this.packagesBeingDeleted.delete(packageName);
      }
   }

   private async deletePackageMarked(
      packageName: string,
      options: DeletePackageOptions = {},
   ): Promise<void> {
      assertSafePackageName(packageName);
      // Under simulation, refused while it holds what only a reclaim or a
      // build would settle: each version's tables go to the reclaimer, which
      // is skipped, and its run records go with its rows, versioned or not. No run starts under simulation, so
      // nothing adds such state between this read and the delete.
      if (simulationActive()) {
         if (await this.hasVersions(packageName, options)) {
            refuseUnderSimulation("deleting a package that has versions");
         }
         if (await this.runStateResolver?.(packageName)) {
            refuseUnderSimulation("deleting a package that has run records");
         }
      }
      // A refused configured package's retry: forgotten first, so none starts
      // from here on, then awaited, so one already publishing lands before
      // this delete removes it rather than after (which would bring the
      // package back). Outside the lock, which that publish takes itself.
      this.dropConfiguredPublishRetry(packageName);
      await this.configuredPublishRetriesRunning
         .get(packageName)
         ?.catch(() => {});
      // The versions a delete of a versioned package removed. Each is then
      // cleaned up as deleting that version alone is: its own running
      // auto-runs stopped and its own tables reclaimed, in the background.
      let deletedVersions: string[] = [];
      // Its builds stop before anything of it goes, so none writes into a
      // package being removed.
      await this.abortPackageRuns(packageName, true);
      // Every version's lock too, taken under the package's and sorted by
      // version, so two holders never take them in opposite orders: what
      // holds only a version's lock (a re-check's load beside the served
      // copy, a contract capture, a manifest bind) finishes first, and none
      // starts on a version this delete is removing.
      await this.withPackageLock(packageName, () =>
         this.withEveryVersionLock(packageName, async () => {
            locks.detach(() => this.abortPackageRuns(packageName, false));
            // Its warehouse tables first, before anything of it is removed:
            // a drop that fails, or a build still running, fails the delete
            // with the package intact, its load failure still reported, and
            // a retry finishes it (SD-N7, SD-A7). Host-owned tables are left.
            await this.packageReclaimHook?.(packageName);
            // Before the early return: a failed package is never in `packages`,
            // and a stale entry would report a loadError for an unconfigured one.
            this.clearPackageLoadFailure(packageName);
            // Nor may a restore an earlier boot could not finish bring it back.
            await this.discardPendingRestores(packageName);

            let _package = this.resident(packageName);
            // A watched package that also has published versions (an
            // unwatched boot published them) is served from its source, and
            // goes as a versioned package does: its served copy is unloaded
            // here, then every version is removed and cleaned up below.
            if (
               _package !== undefined &&
               this.isLive(packageName) &&
               (await this.versionService?.hasVersionRecords(packageName))
            ) {
               this.assertNotLoadingForDelete(packageName);
               this.transition(packageName, { type: "beginUnload" });
               const served = _package;
               this.retireConnectionGeneration(`package ${packageName}`, () =>
                  served.releaseConnections(),
               );
               this.dropResident(packageName);
               this.applyToSlot(packageName, undefined, { type: "delete" });
               this.packageDeletions.set(
                  packageName,
                  this.packageDeletionCount(packageName) + 1,
               );
               await fs.promises
                  .rm(this.installRecordPath(packageName), { force: true })
                  .catch(() => {});
               _package = undefined;
            }
            if (!_package) {
               // A versioned package: every version goes, loaded or loading, with
               // the folder that holds them all. Only one: the folder of a
               // package that merely failed to load is kept, as before.
               // Decided by the records, not by what is served: a watched
               // package's versions are not served, and still go.
               const versions = this.versionService;
               const versioned =
                  versions !== null &&
                  (options.versioned === true ||
                     versions.cache.loadedVersionsOf(packageName).length > 0 ||
                     (await versions.hasVersionRecords(packageName)));
               // The folder goes aside before the rows (#2345): a crash or a
               // failed remove after the rows must not leave version folders
               // no row names, which the next boot reads as rows the store
               // lost. Put back when the rows' delete fails.
               // Its intent is written first, so a boot finds the folder
               // aside and settles it by the rows. The placement lock is held
               // from the move to the rows' delete: a further version, which
               // publishes without this package's lock, is not placed in a
               // fresh `<pkg>/` in between.
               let retiredPath: string | null = null;
               if (versioned && !options.versioned) {
                  deletedVersions = (
                     await versions!.listVersions(packageName)
                  ).versions.map((version) => version.versionId);
                  // What the delete's transaction removed, when it says: a
                  // further version publishes without this lock, so one can
                  // commit after the read above, and its reclaim must run too.
                  const removed = await this.withPackagePlacement(
                     packageName,
                     async () => {
                        retiredPath =
                           await this.retirePackageForDelete(packageName);
                        let removed: unknown;
                        try {
                           removed = await options.removeRecords?.();
                        } catch (error) {
                           if (
                              retiredPath &&
                              (await this.unretirePackageDirectory(
                                 packageName,
                                 retiredPath,
                              ))
                           ) {
                              await this.settledPackageDelete(packageName);
                           }
                           throw error;
                        }
                        if (retiredPath) {
                           await this.settledPackageDelete(packageName);
                        }
                        return removed;
                     },
                  );
                  if (Array.isArray(removed)) deletedVersions = removed;
               }
               if (versioned && this.versionService) {
                  this.versionService.forgetPackage(packageName);
                  // A version published again under one of these ids starts with
                  // no binding record applied, as after a version's own delete.
                  this.forgetPackageBindingRecords(packageName);
                  // As a version delete does, everything of each version goes,
                  // timers included: retained verdicts, query re-check
                  // cooldowns, carried re-check backoff, host marks, bind
                  // attempts and transient retries, final or pending, so a
                  // version published again under one of these ids binds this
                  // server's run store and starts its backoff afresh.
                  this.applyToVersionSlots(packageName, { type: "delete" });
                  this.forgetPackageHostMarks(packageName);
                  // Its rows went with removeRecords (or before this was called).
                  // Until this read lands, /status still lists the versions, as
                  // not loaded: the window between a row's write and its read
                  // that every version write has.
                  await this.refreshStatusVersions(packageName);
                  if (retiredPath) {
                     this.removeRetiredInBackground(retiredPath);
                  } else {
                     await new VersionStore(this.environmentPath).removePackage(
                        packageName,
                     );
                  }
                  this.transition(packageName, { type: "unregister" });
               } else {
                  // Registered but never loaded (configured at boot, not yet
                  // used): it goes as a loaded one does, registration and
                  // folder, or the next request or loadRegisteredPackages loads
                  // and serves it again. One
                  // whose load failed is already unregistered, and keeps its
                  // folder as before.
                  let retiredPath: string | null = null;
                  if (this.lifecycle.phaseOf(packageName) === "configured") {
                     retiredPath =
                        await this.retirePackageForDelete(packageName);
                     this.transition(packageName, { type: "unregister" });
                     await fs.promises
                        .rm(this.installRecordPath(packageName), {
                           force: true,
                        })
                        .catch(() => {});
                  }
                  if (!retiredPath) {
                     // The empty folder of a configured package whose first
                     // publish failed: left, the next boot would publish the
                     // package again (#3092). Before the rows, so a delete
                     // stopped between the two does not leave it. One with
                     // files is kept.
                     await new VersionStore(
                        this.environmentPath,
                     ).removeEmptyPackageFolder(packageName);
                  }
                  // Not loaded, and no versions: its rows go under the lock too,
                  // so a first versioned publish cannot land between.
                  await options.removeRecords?.();
                  if (retiredPath) {
                     await this.settledPackageDelete(packageName);
                     this.removeRetiredInBackground(retiredPath);
                  }
               }
               return;
            }
            this.assertNotLoadingForDelete(packageName);
            this.transition(packageName, { type: "beginUnload" });

            // Drained so in-flight queries finish before the handle is released.
            this.retireConnectionGeneration(`package ${packageName}`, () =>
               _package.releaseConnections(),
            );

            const retiredPath = await this.retirePackageForDelete(packageName);

            this.dropResident(packageName);
            // Its own retries and timers go with it, as a version's do.
            this.applyToSlot(packageName, undefined, { type: "delete" });
            this.packageDeletions.set(
               packageName,
               this.packageDeletionCount(packageName) + 1,
            );
            this.transition(packageName, { type: "unregister" });
            await fs.promises
               .rm(this.installRecordPath(packageName), { force: true })
               .catch(() => {});
            // Its rows, still under the lock: a first versioned publish that
            // waited for it must find the package gone, rows and all.
            await options.removeRecords?.();

            if (retiredPath) {
               await this.settledPackageDelete(packageName);
               this.removeRetiredInBackground(retiredPath);
            }
         }),
      );
      // A watched package's source directory is the author's, and stays: the
      // package is no longer served from it.
      this.liveRoots.delete(packageName);
      // The delete is committed; cleaning up must not turn it into a failure.
      for (const versionId of deletedVersions) {
         try {
            this.versionDeletedHook?.(packageName, versionId);
         } catch (error) {
            logger.warn("Could not start reclaiming a deleted version", {
               environmentName: this.environmentName,
               packageName,
               versionId,
               error,
            });
         }
      }
   }

   /** A guard for anything that bypasses the package lock. */
   private assertNotLoadingForDelete(packageName: string): void {
      if (this.lifecycle.phaseOf(packageName) === "loading") {
         logger.error("Package loading. Can't unload.", {
            environmentName: this.environmentName,
            packageName,
         });
         throw new Error(
            "Package loading. Can't unload. " +
               this.environmentName +
               " " +
               packageName,
         );
      }
   }

   /**
    * Run `fn` holding the lock of every version of the package that is
    * recorded or loaded, taken in version order. Call it holding the
    * package's lock, which a version's lock nests under.
    */
   private async withEveryVersionLock<T>(
      packageName: string,
      fn: () => Promise<T>,
   ): Promise<T> {
      const versions = this.versionService;
      if (!versions) return fn();
      const ids = new Map<string, string>();
      for (const version of (await versions.versionRecords(packageName))
         .versions) {
         ids.set(versionSpellingKey(version.versionId), version.versionId);
      }
      for (const versionId of versions.cache.loadedVersionsOf(packageName)) {
         ids.set(versionSpellingKey(versionId), versionId);
      }
      const ordered = [...ids.entries()]
         .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
         .map(([, versionId]) => versionId);
      const take = (i: number): Promise<T> =>
         i === ordered.length
            ? fn()
            : versions.withVersionLock(packageName, ordered[i]!, () =>
                 take(i + 1),
              );
      return take(0);
   }

   /**
    * Rename a deleted package's directory aside, under the caller's lock, so
    * the slow recursive remove can be deferred. Null when there was nothing
    * to rename (a configured package whose location never mounted) or the
    * rename failed.
    */
   private async retirePackageDirectory(
      packageName: string,
      retiredPath: string = this.allocateRetiredPath(packageName),
   ): Promise<string | null> {
      const canonicalPath = safeJoinUnderRoot(
         this.environmentPath,
         packageName,
      );
      try {
         await fs.promises.mkdir(path.dirname(retiredPath), {
            recursive: true,
         });
         await fs.promises.rename(canonicalPath, retiredPath);
         return retiredPath;
      } catch (err) {
         if ((err as NodeJS.ErrnoException).code !== "ENOENT") {
            logger.error(
               "Error renaming package directory to retired during unload",
               {
                  error: err,
                  environmentName: this.environmentName,
                  packageName,
               },
            );
         }
         return null;
      }
   }

   /**
    * Put a retired package directory back where it was, after the delete it
    * was moved aside for failed. A failure is logged: the folder then stays
    * under `.retired/`, and the next load sweeps it.
    */
   private async unretirePackageDirectory(
      packageName: string,
      retiredPath: string,
   ): Promise<boolean> {
      try {
         await fs.promises.rename(
            retiredPath,
            safeJoinUnderRoot(this.environmentPath, packageName),
         );
         return true;
      } catch (err) {
         logger.error(
            "Could not put back a package directory after its delete failed",
            {
               error: err,
               environmentName: this.environmentName,
               packageName,
            },
         );
         return false;
      }
   }

   private removeRetiredInBackground(retiredPath: string): void {
      setImmediate(() => {
         void fs.promises
            .rm(retiredPath, { recursive: true, force: true })
            .catch((err) => {
               logger.warn(
                  `Failed to clean up retired package directory ${retiredPath}`,
                  { error: err },
               );
            });
      });
   }

   /**
    * Evict a package from memory without touching its directory: rolls back
    * a no-location `addPackage` of a user-owned directory, which must not be
    * deleted. Its connections are still drained and closed.
    */
   public async unloadPackage(packageName: string): Promise<void> {
      assertSafePackageName(packageName);
      await this.assertPackageSpelling(packageName);
      await this.abortPackageRuns(packageName, true);
      return this.withPackageLock(packageName, async () => {
         const _package = this.resident(packageName);
         if (!_package) {
            return;
         }
         locks.detach(() => this.abortPackageRuns(packageName, false));
         this.transition(packageName, { type: "beginUnload" });
         this.retireConnectionGeneration(`package ${packageName}`, () =>
            _package.releaseConnections(),
         );
         // Eviction and clearing a recorded failure belong together.
         this.clearPackageLoadFailure(packageName);
         this.dropResident(packageName);
         this.transition(packageName, { type: "unregister" });
      });
   }

   public updateConnections(
      malloyConfig: EnvironmentMalloyConfig,
      _apiConnections?: ApiConnection[],
      afterPreviousRelease?: () => Promise<void>,
   ): void {
      const previousMalloyConfig = this.malloyConfig;
      this.malloyConfig = malloyConfig;
      const previousConnections = this.apiConnections;
      this.apiConnections = malloyConfig.apiConnections;
      this.warnOnDestinationOverlap();
      this.forgetUnlandedPairs();
      if (previousMalloyConfig !== malloyConfig) {
         const moved = movedConnectionNames(
            previousConnections,
            this.apiConnections,
         );
         // A host that kept its fingerprint over an edit that moves addresses
         // still has the plan derived again.
         this.refreshBuildPlans(
            new Set([
               ...changedConnectionNames(
                  previousConnections,
                  this.apiConnections,
               ),
               ...moved,
            ]),
            moved,
         );
      }
      // Deliberately leaves connectionsAuthoritative alone: ConnectionService
      // calls this for a single-connection edit, which does not make a
      // fallback list the desired state. See {@link connectionsAuthoritative}.

      if (previousMalloyConfig !== malloyConfig) {
         previousMalloyConfig.retire();
         this.retireConnectionGeneration(
            `environment ${this.environmentName}`,
            async () => {
               await previousMalloyConfig.releaseConnections();
               await afterPreviousRelease?.();
            },
         );
      } else if (afterPreviousRelease) {
         locks.detach(afterPreviousRelease);
      }
   }

   public async deleteConnection(connectionName: string): Promise<void> {
      const index = this.apiConnections.findIndex(
         (conn) => conn.name === connectionName,
      );

      if (index !== -1) {
         this.apiConnections.splice(index, 1);
      }

      if (index !== -1) {
         logger.info(
            `Removed connection ${connectionName} from environment ${this.environmentName}`,
         );
      } else {
         logger.warn(
            `Connection ${connectionName} not found in environment ${this.environmentName}`,
         );
      }
   }

   /**
    * Stop every pending and future build-plan re-derivation and retry for this
    * environment. Called when it is closed; a re-derivation already running
    * finishes, but nothing is queued or retried after it.
    */
   public cancelPlanRefreshes(): void {
      this.planRefreshes.close();
      this.transientRetries.close();
      // Nothing publishes a refused configured package after this: remove
      // the remote copies kept for it.
      for (const [packageName, entry] of this.configuredPublishRetries) {
         if (entry.releaseMount) this.dropConfiguredPublishRetry(packageName);
      }
      // Every slot's timers and retry records go (§1.5, `closed`).
      for (const slot of this.everySlot()) slot.apply({ type: "closed" });
      Environment.openEnvironments.delete(this.openEnvironmentRef);
   }

   /**
    * {@link cancelPlanRefreshes} for every open environment: the server's
    * graceful shutdown, so no retry timer fires while it exits.
    */
   public static cancelAllPlanRefreshes(): void {
      for (const ref of [...Environment.openEnvironments]) {
         const environment = ref.deref();
         if (environment) environment.cancelPlanRefreshes();
         else Environment.openEnvironments.delete(ref);
      }
   }

   public async closeAllConnections(): Promise<void> {
      // A closed (deleted) environment stops re-reading version rows, so no
      // timer keeps it alive.
      this.closed = true;
      this.cancelPlanRefreshes();
      clearTimeout(this.statusVersionsRetry);
      this.statusVersionsRetry = undefined;
      // Package configs (each with its own sandbox `duckdb`) first, or hard
      // unload leaks their handles.
      // A replaced unversioned copy held for a build still running goes now
      // too: nothing serves from a closed environment, and the build's
      // settling then finds nothing to release.
      const heldForBuilds = [
         ...this.pendingUnversionedReleases.values(),
      ].flat();
      this.pendingUnversionedReleases.clear();
      const packageReleases = await Promise.allSettled(
         [...this.packages.values(), ...heldForBuilds].map((pkg) =>
            pkg.releaseConnections(),
         ),
      );
      for (const result of packageReleases) {
         if (result.status === "rejected") {
            logger.error(
               `Error closing package connections for environment ${this.environmentName}`,
               { error: result.reason },
            );
         }
      }
      this.packages.clear();
      this.lifecycle.unregisterAll();
      this.packageNodes.removeAll();
      // Every loaded version too: each holds its own MalloyConfig. Evicting retires their connections,
      // which the release of retired generations below then closes at once.
      this.versionService?.cache.evictAll();
      // And the versions' copies held for a build still running (evicted
      // just now, or taken out of service before): nothing serves from a
      // closed environment, so they are retired now, not when the build
      // settles, and closed with the rest below.
      for (const node of this.packageNodes.allNodes()) {
         for (const slot of node.versionSlots()) {
            // Kept for a next load, which there is none of.
            slot.inputs.lastVerdicts = undefined;
            slot.inputs.unsavedCheck = undefined;
            for (const copy of slot.copies.retired.splice(0)) {
               this.retireConnectionGeneration(
                  `package ${node.name} version ${slot.versionId}`,
                  () => copy.releaseConnections(),
               );
            }
         }
      }
      // The evictions emptied the slots that kept a node in use: it dies now.
      this.packageNodes.removeAll();

      try {
         await this.malloyConfig.releaseConnections();
      } catch (error) {
         logger.error(
            `Error closing connections for environment ${this.environmentName}`,
            { error },
         );
      }

      try {
         await this.destinationMalloyConfig.releaseConnections();
      } catch (error) {
         // `{ error }` alone serializes an Error to `{}`.
         logger.error(
            `Error closing storage destinations for environment ${this.environmentName}`,
            { error: errMessage(error) },
         );
      }

      this.destinations = [];
      // Torn down: the empty list is not authoritative to prune against.
      this.destinationsAuthoritative = false;
      await this.releaseAllRetiredConnectionGenerations();

      this.apiConnections = [];
      // Torn down: as for destinations, not a list to prune against.
      this.connectionsAuthoritative = false;

      logger.info(
         `Closed all connections for environment ${this.environmentName}`,
      );
   }

   public async serialize(
      options: PackageListingOptions = {},
   ): Promise<ApiEnvironment> {
      return environmentView(
         this.metadata,
         this.listApiConnections(),
         this.destinations,
         options.operational
            ? await this.listPackages(options)
            : await this.packageEntries(),
      );
   }

   /**
    * Retire a deleted DuckDB connection's database file and its WAL, under
    * the connection lock: the instance still holding the file is retired, so
    * no later connection joins it, and the files move aside to `.retired/`.
    * A connection recreated under the same name opens a new, empty database,
    * never the deleted one, and the deleted one is never removed from under
    * it. Where an open file cannot be renamed (Windows), the move runs when
    * the path is next opened, after the deleted generation's instance closes
    * (see retireDuckDBFile), or at the release. Returns the removal of the
    * moved files, run once the deleted generation's connections are released;
    * a crash before then leaves them to the startup sweep of `.retired/`.
    */
   public async retireDuckDBConnectionFile(
      connectionName: string,
   ): Promise<() => Promise<void>> {
      const duckdbPath = path.join(
         this.environmentPath,
         `${connectionName}.duckdb`,
      );
      const retiredDir = safeJoinUnderRoot(
         this.environmentPath,
         RETIRED_DIR_NAME,
         `${connectionName}.duckdb-${crypto.randomUUID()}`,
      );
      // One move at a time, and none after one succeeds: a second, racing
      // the open it let through, would move the new database aside.
      let moving: Promise<void> | undefined;
      const moveAside = (): Promise<void> =>
         (moving ??= move().catch((error: unknown) => {
            moving = undefined;
            throw error;
         }));
      const move = (): Promise<void> =>
         moveDeletedDuckDBFiles(this.environmentPath, retiredDir, [
            path.basename(duckdbPath),
            `${path.basename(duckdbPath)}.wal`,
         ]);
      const removeMoved = async (): Promise<void> => {
         try {
            await fs.promises.rm(retiredDir, { recursive: true, force: true });
         } catch (error) {
            logger.error(
               `Failed to remove the DuckDB file of deleted connection ${connectionName} from environment ${this.environmentName}`,
               { error },
            );
         }
      };
      // Run by the reopen once the deleted generation's instance has closed,
      // so the moved files can go at once.
      let movedAside = false;
      const retired = await retireDuckDBFile(
         duckdbPath,
         async () => {
            await moveAside();
            movedAside = true;
            await removeMoved();
         },
         { root: this.environmentPath, connection: connectionName },
      );
      if (retired.ownedByAnother) {
         // Another connection's path reaches this file and holds it open:
         // the file is that connection's, so it stays where it is.
         logger.warn(
            `The DuckDB file of deleted connection ${connectionName} in environment ${this.environmentName} is open for another connection, so it is left in place`,
         );
         return async () => {};
      }
      const tryMove = async (when: string): Promise<boolean> => {
         if (movedAside) return true;
         // Run by a reopen, or superseded by a later delete of a connection
         // recreated under the name: the file at the path is not this one.
         if (!retired.isCurrent()) return false;
         try {
            await moveAside();
            movedAside = true;
            retired.forget();
            return true;
         } catch (error) {
            logger.warn(
               `Could not move the DuckDB file of deleted connection ${connectionName} aside ${when} in environment ${this.environmentName}; it moves before the path is next opened`,
               { error },
            );
            return false;
         }
      };
      await tryMove("at the delete");
      return async () => {
         // The moved files go; one that never moved here is left at the path.
         // Under the connection lock, so a later delete of a connection
         // recreated under the name cannot supersede this one between the
         // check and the rename, which would move the recreated database.
         const moved = await this.runConnectionUpdateExclusive(() =>
            tryMove("at its release"),
         );
         // A move still pending keeps its entry, whose record is what a
         // restart finishes it from (resumePendingDuckDBMoves).
         if (!moved && retired.isCurrent()) return;
         await removeMoved();
      };
   }
}

/**
 * `event` with the message it records (a load, mount or stale-reload error,
 * read back by /status `loadErrors`, MCP `get_status` and `list_packages`)
 * naming no server path. A load error is already package-relative; this is
 * the backstop for every other record, such as a configured location that
 * did not mount. A DuckDB INTERNAL or FATAL error's text, which can quote a
 * value or a server path, is recorded as fixed words wherever it sits in the
 * message, top or wrapped by a compile problem (#2379); any other error keeps
 * its text, which names tables, columns, files and the model's own SQL, and
 * no row value, since a load reads schemas, not rows.
 */
export function callerVisibleEvent(
   event: PackageLifecycleEvent,
): PackageLifecycleEvent {
   switch (event.type) {
      case "recordLoadError":
      case "recordMountError":
         return {
            ...event,
            message: callerVisibleMessage(event.message),
            ...callerVisibleFindings(event.extractFindings),
         };
      case "reloadFailed":
         return {
            ...event,
            stale: {
               ...event.stale,
               message: callerVisibleMessage(event.stale.message),
               ...callerVisibleFindings(event.stale.extractFindings),
            },
         };
      default:
         return event;
   }
}

/**
 * `findings` naming no server path, in their messages or their `detail`:
 * the detail keeps a table's and a host's names, for an operator, but not
 * where this server keeps its files.
 */
function callerVisibleFindings(
   findings: readonly ExtractDeclarationFinding[] | undefined,
): { extractFindings?: readonly ExtractDeclarationFinding[] } {
   if (!findings) return {};
   return {
      extractFindings: findings.map((f) => ({
         ...f,
         message: callerVisibleMessage(f.message),
         ...(f.detail !== undefined
            ? { detail: callerVisibleMessage(f.detail) }
            : {}),
      })),
   };
}

/** The finding codes of a stored table a host's bound manifest does not bind. */
const BIND_ENTRY_CODES: ReadonlySet<string> = new Set([
   "load-table-entry-missing",
   "load-table-entry-declined",
]);

/**
 * The entries `manifest` holds that its split left out of the database tier,
 * by address, with why: no table name or one this server would not put in
 * SQL (`no_table_name`, `unusable_name`), or a table in a storage destination
 * that is not an extract's generation (`storage_destination`), which only an
 * extract is served from. A planned stored table at one of them reports
 * `load-table-entry-declined`, not missing.
 */
function heldUnbound(
   manifest: FetchedManifest | undefined,
): Map<string, string> {
   const held = new Map<string, string>(
      Object.entries(manifest?.skippedReasons ?? {}),
   );
   for (const [id, entry] of Object.entries(manifest?.extractEntries ?? {})) {
      if (entry.extract === undefined) held.set(id, "storage_destination");
   }
   return held;
}

/**
 * The finding codes of a refusal the timed re-check retries: a table the
 * database said was missing, or a contract column it no longer has or has
 * retyped, which a later read can find back; the types a `.sql()` reads can
 * come back too. Not `load-table-unreadable` or
 * an extract the binder refused, which a reload does not change.
 */
const TABLE_REFUSAL_CODES = new Set([
   "load-table-missing",
   "load-type-field-missing",
   "load-type-field-mismatch",
   "load-sql-refused",
]);

/**
 * Whether `loaded` holds a refusal a missing table made that this server's
 * own check found. Never one only a host's binding record set: the host owns
 * that refusal, and every reload would keep it, so a timer would reload the
 * version for nothing until the host heals it. A handle refused by both
 * counts while the server's own finding stands.
 */
export function holdsTableRefusal(
   loaded: Pick<Package, "getInputVerdicts">,
): boolean {
   for (const verdict of loaded.getInputVerdicts()?.values() ?? []) {
      const own = ownRefusalOf(verdict);
      if (own?.findings.some((f) => TABLE_REFUSAL_CODES.has(f.code))) {
         return true;
      }
   }
   return false;
}

/**
 * `state`, found by a copy loaded with no contract, over `kept`, the check
 * kept before it: what that one found of the inputs stands, and only the
 * extracts' findings are the newer ones.
 */
function withKeptInputs(
   state: InputCheckState,
   kept: InputCheckState | undefined,
): InputCheckState {
   return kept?.contract === undefined
      ? state
      : { ...kept, extracts: state.extracts };
}

/** What asked for a version's inputs to be checked again. */
type RecheckTrigger =
   | "background"
   | "handles"
   | "query"
   | "reload"
   | "route"
   | "run"
   | "sweep"
   | "timer";

/** What waits for a re-check's answer, which must be read after it asked. */
const AWAITED_TRIGGERS: ReadonlySet<RecheckTrigger> = new Set([
   "handles",
   "reload",
   "route",
   "run",
]);

/** What checks the copy served as it is, never loading the version again. */
const LOADS_NOTHING: ReadonlySet<RecheckTrigger> = new Set([
   "background",
   "run",
]);

/** The most background checks at once, per environment and per connection of it. */
const BACKGROUND_CHECK_LIMITS = {
   total: 4,
   perConnection: 2,
   overdueMs: 30_000,
};

function intersects(a: ReadonlySet<string>, b: ReadonlySet<string>): boolean {
   for (const name of a) if (b.has(name)) return true;
   return false;
}

/**
 * How many times a version's load compiles again when a newer binding record
 * supersedes the one it started under, before it gives up with 409.
 */
const MAX_SUPERSEDED_COMPILES = 3;

/**
 * A binding record's identity: `record` serialized with its object keys
 * sorted, so a retry that orders a handle's fields another way is the same
 * record. Handles keep their order.
 */
function bindingRecordDigest(record: BindingRecord): string {
   return canonicalJson(record);
}

/**
 * Whether `stored` (a stored contract's JSON) is a contract, by the rule a
 * load reads one with (`decodeContractInputs`): its envelope decodes in a
 * format this release reads, whatever inputs it leaves out. A contract with
 * some inputs left out is still the version's contract, so it is never
 * captured over; a later format, or a declared type the check cannot
 * declare, is none. A host's location is held to the same rule
 * (`readContractLocation`).
 */
function decodesAsContract(stored: string): boolean {
   try {
      decodeContractInputs(JSON.parse(stored));
      return true;
   } catch {
      return false;
   }
}

/**
 * The owner a version's row names, read alone (§1.4.1): what a site that
 * decides from the row, before or without a copy, asks the policy of. A
 * row read from the store is read from its `owner` (#2852); a version held
 * in memory, which was never read (no `owner`), by its mark.
 */
function rowOwner(version: {
   hostOwned: boolean;
   owner?: string | null;
}): VersionOwner {
   if (version.owner === undefined) {
      return version.hostOwned ? LEGACY_HOST : STANDALONE;
   }
   return decodeOwner(version.owner);
}

/** Whether anything, a dangling link included, is at `target`. */
async function pathExists(target: string): Promise<boolean> {
   return fs.promises
      .lstat(target)
      .then(() => true)
      .catch(() => false);
}

const UUID_RE =
   /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/** Whether `entry` is exactly `<packageName>-<uuid>`, a delete's `.retired/` entry. */
function isRetiredEntryOf(packageName: string, entry: string): boolean {
   return (
      entry.length === packageName.length + 37 &&
      entry.startsWith(`${packageName}-`) &&
      UUID_RE.test(entry.slice(packageName.length + 1))
   );
}
