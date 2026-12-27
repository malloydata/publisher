// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { NamedContract } from "../inputs/named_contract";
import type { PackageFetched } from "../package_sources";
import {
   commitLoad,
   loadCancelledByClient,
   outsideLoadSignal,
   runExclusiveUnlessAborted,
   withPackageLoadDeadline,
} from "../sessions/package_load_deadline";
import type { VersionPromotionMode } from "../../config";
import {
   ServiceUnavailableError,
   BadRequestError,
   PackageAdmissionRefusedError,
   PackageLoadTimeoutError,
   PackageNotFoundError,
   PackageVersionError,
   refuseVersionDelete,
   VersionFilesMissingError,
} from "../../errors";
import { errorCodeOf } from "../../error_code";
import { logger } from "../../logger";
import type { TransactionQueries } from "../../storage/duckdb/DuckDBConnection";
import { isConnectionFailure } from "../../storage/postgres/catalog_health";
import { assertSafePackageName } from "../../path_safety";
import { redactLocation } from "../../redaction";
import type { ManifestPreread } from "../materialization/domain/types";
import { isHttpsArchiveURL } from "../package_sources/https_archive_source";
import {
   CapturedVersionContract,
   LastCompile,
   NewVersion,
   PromoteRule,
   PublishedContract,
   VersionBindWrite,
   ResourceRepository,
   Version,
} from "../../storage/DatabaseInterface";
import { compareSemver, isSemver, versionSpellingKey } from "../../semver";
import { isVersionFault } from "./load_fault";
import {
   VersionCache,
   VersionEvictedDuringLoadError,
   type VersionPhaseCell,
} from "./version_cache";
import { StagedVersion, VersionStore } from "./version_store";
import type { VersionFiles } from "./package_content_hash";
import {
   decodeVersionFiles,
   encodeVersionFiles,
   versionFilesDiffer,
} from "./version_file_hashes";
import { readPackageManifest } from "../core/package_manifest";
import {
   compileFailureOf,
   failedCompile,
   type FailedCompile,
   type UnreadCompile,
} from "../core/last_compile";
import { refuseUnderSimulation, simulationActive } from "../core/simulation";
import { requestedVersionId } from "../core/version_id";
import { isHostOwner, rowOwner } from "./version_owner";
import type { BindingRecord } from "../inputs/binding_record";

/** The registry calls the version rules use. */
export type VersionRegistry = Pick<
   ResourceRepository,
   | "getPackageByName"
   | "setPackageDescription"
   | "listVersions"
   | "hasVersions"
   | "listVersionsByEnvironment"
   | "getVersion"
   | "commitPublish"
   | "hasRunRecordsClearedByPublish"
   | "setLatestVersion"
   | "setVersionArchived"
   | "bindVersion"
   | "setVersionManifestPath"
   | "markVersionHostOwned"
   | "setVersionRestoreStatus"
   | "setVersionFiles"
   | "listPackageEntries"
   | "recordPackageCompile"
   | "recordVersionCompile"
   | "recordFailedFirstPublish"
   | "deleteVersion"
   | "deletePackageIfNoVersions"
>;

/** A version that is loaded and bound, and answers nothing yet. One of the two calls ends it. */
export interface PreparedCopy<P> {
   loaded: P;
   /** What the store has to hold of its contract first. */
   commit: PublishedContract;
   /** That it names a manifest, and that this could be read. */
   manifestRead: boolean;
   /**
    * `row`: as the store has it now. Never rejects, since the row is written. False:
    * the version does not answer until a later try has bound it.
    */
   hold(row: Version): Promise<boolean>;
   drop(): void;
}

/**
 * What the version rules need from the environment that serves the versions:
 * compiling one, letting it go, and the environment's own package lock. The
 * rules decide when; the host knows how.
 */
export interface VersionHost<P> {
   /**
    * Compile the version whose files are at `versionPath`, bound to
    * `manifestPath` when one is set. A `hostOwned` version with no manifest
    * serves live, never this server's own run store. Throws when it does not
    * load. `refreshSchemas`: a publish refetches the schemas it reads.
    * `accepted`: the load of a version already published, with no copy of
    * it loaded (a placement, a restart, a manifest bind's load), or of a new
    * one a non-strict placement names (PublishOptions.accepted), which
    * refuses a model file that does not compile rather than failing
    * (docs/inputs.md, §5); a strict publish's load fails.
    * `aheadOfBind`: a copy a bind loads before its lock, under the manifest
    * it names; binding that manifest as it loads adopts nothing, since the
    * bind may yet be refused. The bind adopts it under the lock.
    * `registered`: loaded from its row, so its last check is stored and its
    * inputs are checked once it serves (docs/inputs.md, §4).
    */
   loadVersion(
      packageName: string,
      versionPath: string,
      version: Pick<
         Version,
         "versionId" | "manifestPath" | "sourceLocation" | "hostOwned"
      > &
         Partial<Pick<Version, "contentHash" | "gitRef" | "fileManifest">>,
      options?: {
         refreshSchemas?: boolean;
         contractLocation?: string;
         accepted?: boolean;
         aheadOfBind?: boolean;
      },
   ): Promise<P>;
   /**
    * Loads `row`, which the store may not have yet, beside the copy that answers. A
    * host that has this holds its versions: {@link loadVersion} then only answers
    * what is held. Called under the version's lock, and until the copy is held or
    * dropped the lock is kept.
    */
   prepareVersion?(
      row: Version,
      options: {
         /** The store has not its contract yet: that of a publish, or the one its host names. */
         publish?: { contract?: NamedContract; accepted: boolean };
         /** Throws a {@link ManifestBindFailedError} when its manifest cannot be read. */
         needsManifest: boolean;
      },
   ): Promise<PreparedCopy<P>>;
   /** See {@link VersionCacheHooks.isCurrent}: of a host that holds its versions. */
   isCurrent?(packageName: string, versionId: string, loaded: P): boolean;
   /** Release a loaded version's connections; it is no longer served. */
   releaseVersion(packageName: string, versionId: string, loaded: P): void;
   /**
    * What the load of `loaded`, refused by its deadline after it produced
    * the copy, wrote that stays (see VersionCacheHooks.retainedOnRefusal).
    */
   retainedOnRefusal?(
      packageName: string,
      versionId: string,
      loaded: P,
   ): string | undefined;
   /**
    * Bind a loaded version to a build manifest, or to none (live). With
    * `refuseOnFailure`, a manifest that cannot be fetched or bound throws
    * ManifestBindFailedError and leaves the version serving what it served
    * before; without, the failure is reported as `bind_failed` and the
    * version serves live. With `withoutFetch`, the manifest is recorded
    * but not fetched: the version binds the manifest it last bound from a
    * signed link when it kept one, else serves what this server's own store
    * holds for it, or live, reported `bind_failed` (a refused bind's undo
    * for a copy with nothing in memory to restore, which a fetch of a
    * location rewritten in place could answer with the refused build).
    */
   bindVersionManifest(
      loaded: P,
      manifestPath: string | null,
      options?: {
         refuseOnFailure?: boolean;
         withoutFetch?: boolean;
         /**
          * Adopt the version for its host strictly once the manifest binds:
          * a store that cannot record it fails the bind, which is undone.
          */
         strictOwner?: boolean;
      },
   ): Promise<void>;
   /**
    * Record, strictly, that a host owns the version `loaded` is a copy of,
    * when it does not say so yet (a load's bind marks it leniently).
    */
   adoptBoundVersion?(loaded: P): Promise<void>;
   /** Whether `error` is the store refusing such a record. */
   isHostMarkFailure?(error: unknown): boolean;
   /** What a request answers when the store could not write, for `cause`, that a host owns the version. */
   hostMarkFailure?(
      packageName: string,
      versionId: string,
      cause: unknown,
   ): Error;
   /** The downloader for a location, writing into a staging folder. */
   downloaderFor(
      packageName: string,
      location: string,
   ): (stagingPath: string) => Promise<PackageFetched | void>;
   /** Refuse new work under memory pressure (503). */
   admit(packageName: string, reason: string): void;
   /**
    * Run one whole publish as a package write of the environment: refused
    * with 404 once the environment's delete has started, which waits for it
    * otherwise (Environment.withPackageWrite).
    */
   withPackageWrite?<T>(fn: () => Promise<T>): Promise<T>;
   /** 404 once the environment's delete has started; checked under a lock. */
   assertAcceptingPackageWrites?(): void;
   /**
    * Run `fn`, one whole publish, with the package reported as loading: from
    * the download until it settles or rolls back, as an install is. A read
    * that finds the publish between its compile and its commit then sees a
    * load in flight, rather than a package nothing says is still coming.
    */
   trackPublish?<T>(packageName: string, fn: () => Promise<T>): Promise<T>;
   /** Run `fn` holding the package's lock (the one unversioned reads take). */
   withPackageLock<T>(packageName: string, fn: () => Promise<T>): Promise<T>;
   /**
    * Start taking one of a version's two locks, which live on its slot in
    * the package's node (docs/design/server-domain.md §1.2, SD-Q14):
    * `versionSlot` for its rows and copy, `versionSlotFiles` for its folder.
    * The acquire starts before this resolves; run the work through the
    * returned lock, whose release settles the node.
    */
   versionSlotLock(
      packageName: string,
      versionId: string,
      kind: "versionSlot" | "versionSlotFiles",
   ): Promise<SlotLock>;
   /**
    * Run `fn`, the placement of a new version's folder, holding the
    * package's placement lock, which a package delete holds from moving the
    * package's folder aside until its rows' delete settles (#2345). Last in
    * the lock order but the store's connection: taken inside the version's
    * locks, and only the store's connection is taken inside it.
    */
   withPackagePlacement?<T>(
      packageName: string,
      fn: () => Promise<T>,
   ): Promise<T>;
   /**
    * The version's slot, whose phase the cache moves and whose not-loaded
    * cause it reports (docs/design/server-domain.md §1.5); made when there
    * is none. Without it the cache keeps slots of its own.
    */
   versionPhaseSlot?(packageName: string, versionId: string): VersionPhaseCell;
   /** The version's slot when there is one; never makes one. */
   peekVersionPhaseSlot?(
      packageName: string,
      versionId: string,
   ): VersionPhaseCell | undefined;
   /** The slots of every version of a package that has one. */
   versionPhaseSlotsOf?(packageName: string): Iterable<VersionPhaseCell>;
   /**
    * Run `fn`, a package's first versioned publish, with reads of its
    * unversioned copy held back. That publish moves the copy's files aside
    * while it compiles the version, and a read served from memory would still
    * reach for them (a query over a package-local file, a static page), so
    * until `fn` settles such a read waits on the package lock and then serves
    * what the publish left: its version, or the copy restored. Called holding
    * the package lock.
    */
   holdingUnversionedReads<T>(
      packageName: string,
      fn: () => Promise<T>,
   ): Promise<T>;
   /**
    * Whether the package is served from its source directory (watch mode).
    * Such a package is read as unversioned: its published versions, if it
    * has any, are kept but not served as its `latest`, and it takes no new
    * one.
    */
   isWatchMounted(packageName: string): Promise<boolean>;
   /**
    * Refuse a package new to the environment whose name differs only in
    * letter case from one it holds (SD-A6, 409
    * `PACKAGE_NAME_CASE_CONFLICT`). Called under the package's lock, which
    * is keyed by the folded name, so two first publishes of `Sales` and
    * `sales` cannot both pass.
    */
   assertNoPackageCaseConflict(packageName: string): Promise<void>;
   /**
    * The package's first version is committed: stop serving its unversioned
    * copy, if one is loaded. Called holding the package lock.
    */
   retireUnversioned(packageName: string): void;
   /**
    * The build manifest a loaded version is bound to now, or null when it
    * names none. Undefined when it names one that is not bound (its bind
    * failed), so naming it again binds it again, and a clear clears it.
    */
   boundManifestOf?(loaded: P): string | null | undefined;
   /**
    * Run `fn` fetching each build manifest at most once: a load and a bind
    * inside it that name the same location share one fetch, and its error.
    * One request's scope, so a later request reads the manifest again.
    * `preread` is the request's own read of its manifest, used for that
    * location instead of fetching it (with no `read`, fetched bare, and never
    * answered by a record kept from an earlier read).
    */
   shareManifestFetches?<T>(
      fn: () => Promise<T>,
      preread?: ManifestPreread,
   ): Promise<T>;
   /**
    * Start fetching the build manifest at `location` inside the shared
    * fetches open now ({@link shareManifestFetches}), so a bind later in
    * the same scope reuses it rather than fetching under the version's lock.
    * Its outcome is the bind's to report: this never throws.
    */
   prefetchManifest?(location: string): void;
   /**
    * Forget the fetch of `location` the shared fetches open now hold, so the
    * next read of it in the scope fetches it again: what was fetched ahead
    * of the version's lock is stale once another write of the version
    * settled.
    */
   forgetPrefetchedManifest?(location: string): void;
   /**
    * Whether the loaded version carries the host-owned mark: a host manifest
    * it names actually bound, or a host built it. Not merely naming one.
    */
   hostMarked?(loaded: P): boolean;
   /** A version became served; `isLatest` says whether it is `latest`. */
   onVersionLoaded?(packageName: string, loaded: P, isLatest: boolean): void;
   /**
    * `latest` moved to `versionId` (composite 7, any move: a `PUT …/latest`,
    * or a publish that promoted it), once the move is written: stop the
    * package's builds of the shared tables for every other version
    * (SD-F9(ii)), and re-arm the scheduler (SD-E6). Called holding the lock
    * the move holds; a signal only, it never waits for a run to settle, and
    * never throws.
    */
   latestMoved?(packageName: string, versionId: string): Promise<void>;
   /**
    * A copy of a version entered the cache, however it did (a load, a
    * publish, a bind's or reload's swap), in the same step: a query can find
    * it from here on. Must not throw.
    */
   versionFindable?(loaded: P): void;
   /**
    * A copy of a version was cached, the moment it was: what failed for the
    * version before that copy loaded is over.
    */
   onVersionCached?(packageName: string, versionId: string, loaded: P): void;
   /**
    * A write to the package's version rows or its `latest` settled (or
    * failed). Awaited before the write returns, so what the host reads then
    * is what the write left. Must not throw.
    */
   recordsChanged?(packageName: string): Promise<void>;
   /** Whether a materialization of this version is running now. */
   isVersionBuilding?(packageName: string, versionId: string): boolean;
   /**
    * A version was archived and unloaded: reclaim what it alone owns (its
    * `scope: version` tables). Runs in the background; must not throw.
    */
   onVersionArchived?(packageName: string, versionId: string): void;
   /**
    * A version is about to come back into service (an unarchive, before its
    * row says so): re-check the tables its kept runs name in a storage
    * destination, since a host may drop one while the version is archived
    * (docs/extracts.md), so it never binds a table that is gone. Called
    * holding the version's lock; must not throw.
    */
   recheckUnarchived?(packageName: string, versionId: string): Promise<void>;
   /**
    * A version was deleted (its row is gone): stop any build of it, then
    * reclaim what it alone owns (its `scope: version` tables), as an archive
    * does. Runs in the background; must not throw.
    */
   onVersionDeleted?(packageName: string, versionId: string): void;
   /**
    * The contract a publish's load captured, for its commit to write with
    * the version's row; undefined when it captured none, or this server
    * keeps no contracts.
    */
   capturedContractOf?(loaded: P): CapturedVersionContract | undefined;
   /**
    * How `loaded`'s compile ended, for a publish's commit to write with the
    * version's row; undefined when it says nothing of the version (it was not
    * compiled against the version's contract).
    */
   lastCompileOf?(loaded: P): LastCompile | undefined;
   /**
    * How the compile `error` failed, when it was thrown by `loadVersion`'s
    * compile: by the package's own fault, or by a read of its database.
    */
   compileFailureOf?(error: unknown): FailedCompile | UnreadCompile | undefined;
   /** The contract location `loaded` compiled against, if it read one. */
   loadedContractLocationOf?(loaded: P): string | undefined;
   /**
    * Whether `loaded` is held to a contract this server captured (its
    * publish's, or the one stored for it), not one read from a location.
    */
   holdsCapturedContract?(loaded: P): boolean;
   /**
    * Take `location` as the one `loaded` compiled against: a copy whose
    * contract equals the one there serves on, with no load
    * ({@link RecordedContractLocation.sameContract}).
    */
   adoptContractLocation?(loaded: P, location: string | undefined): void;
   /** Forget the contract a publish refused after its load recorded. */
   discardVersionContract?(
      packageName: string,
      versionId: string,
   ): Promise<void>;
   /**
    * Apply the binding record a placement or a manifest bind carries
    * (docs/inputs.md, §3, I16) to `loaded`, the version's copy, holding the
    * version's lock: its refused and healed flags, then its generation. A
    * record no newer than the one applied is passed over. Throws 400 for a
    * record naming a handle the version does not read.
    */
   applyBindingRecord?(
      packageName: string,
      versionId: string,
      loaded: P,
      record: BindingRecord,
      /** The version is a host's that named no contract: the record is only reported. */
      isPassedOver?: boolean,
   ): void;
   /** Whether the contract of the version's content is one that its host named. */
   isContractNamed?(
      row: Pick<Version, "packageName" | "versionId" | "contentHash">,
   ): Promise<boolean>;
   /**
    * Check the binding record a placement or a manifest bind carries against
    * `loaded`'s contract, applying nothing: throws the 400
    * {@link applyBindingRecord} would, so a record that would be refused is
    * refused before the manifest changes. A record no newer than the one
    * applied is passed over, as applying it would be.
    */
   checkBindingRecord?(
      packageName: string,
      versionId: string,
      loaded: P,
      record: BindingRecord,
   ): void;
   /**
    * Forget the binding record a publish refused before its row was written
    * applied (its generation and verdicts), so a retry applies it again.
    */
   discardBindingRecord?(packageName: string, versionId: string): void;
   /**
    * Record where a host keeps a version's contract, named on a placement of
    * a version already published or on a manifest bind; read first, so a
    * location holding no contract is refused and records nothing. Returns
    * what restores the version's previous location, and whether a copy
    * compiled against the contract just read.
    */
   recordContractLocation?(
      packageName: string,
      version: Version,
      location: string,
   ): Promise<RecordedContractLocation<P>>;
   /**
    * A publish of a version new to this server rolled back before its
    * commit (refused, failed or cancelled): forget what its load marked in
    * memory for a version that now has no row, such as being host-owned
    * after its manifest bound, so a publish of it again starts unmarked.
    */
   publishRolledBack?(packageName: string, versionId: string): void;
   /**
    * A publish is about to create a version's row: reclaim now what a
    * deleted version of the same id still owes (its own `scope: version`
    * auto-run tables, when the delete's background cleanup has not run yet),
    * so the new version neither binds those tables nor clears the records
    * naming them. Called holding the version's lock; must not throw.
    */
   reclaimOwedBy?(packageName: string, versionId: string): Promise<void>;
   /**
    * A delete is about to take the package's last version, and the package
    * with it: stop the package's builds and wait for them to settle, as a
    * package delete does first. Called holding no lock (a build takes the
    * package's lock to compile).
    */
   stopPackageRuns?(packageName: string): Promise<void>;
   /**
    * Reclaim, fail-closed, what the package's auto-runs built, as a package
    * delete does before it removes anything: throws, failing the delete with
    * the package intact, when a table is left. Called holding the package's
    * lock and the last version's.
    */
   reclaimRemovedPackage?(packageName: string): Promise<void>;
   /**
    * A delete took the package's last version, and the package with it:
    * forget what is held about the package itself (its load state, its
    * cached embeddings), however the removal came about: the delete, or the
    * publish it waited for. Called holding the package lock.
    * `purgeAttempted`: {@link purgeWithPackageRow} ran, so what it owes
    * (and its failure, if any) is already dealt with.
    */
   packageRemoved?(packageName: string, purgeAttempted?: boolean): void;
   /**
    * Delete what is derived from a package (retrieval's rows) on the
    * transaction that deletes the package's row, so both commit or neither
    * does. A throw rolls the row's delete back, and the delete is repeated
    * without it: derived data must not keep a package from being deleted.
    * The host reports its own failure.
    */
   purgeWithPackageRow?(
      packageName: string,
      tx: TransactionQueries,
   ): Promise<void>;
}

/** What {@link VersionHost.recordContractLocation} recorded. */
interface RecordedContractLocation<P> {
   /** Put the version's previous location back. */
   restore(): Promise<void>;
   /**
    * Whether `loaded` compiled against a contract equal to the one at the
    * location (its inputs; docs/inputs.md, §2), so it may adopt the location
    * in place rather than load again. False for a copy with no contract.
    */
   sameContract(loaded: P): boolean;
}

interface PublishOptions<P> {
   /**
    * The location the version is fetched from, recorded as `redactLocation` leaves it: a URL's
    * userinfo, query and fragment are dropped (a GitHub location keeps its ref).
    */
   sourceLocation: string;
   /**
    * The ref a GitHub clone of `sourceLocation` came from, when the clone
    * was made before the publish (a configured package's, shared by the
    * packages at one location); else the downloader's own answer is used.
    */
   gitRef?: string;
   /**
    * Where the version's host keeps its input contract (docs/inputs.md,
    * §2): the load reads it from there in place of capturing its own.
    */
   contract?: NamedContract;
   /**
    * The version's binding record, with its generation (docs/inputs.md, §3,
    * I16), applied to the copy the placement serves.
    */
   bindingRecord?: BindingRecord;
   /** A build manifest to bind the version to; null or absent serves live. */
   manifestLocation?: string | null;
   /** The request's read of `manifestLocation`, when its URL carried a credential. */
   manifestPreread?: ManifestPreread;
   /** The create request's description: the PACKAGE's, when sent. */
   description?: string;
   promotion: VersionPromotionMode;
   /** The publish checks; a message refuses the version with 400. */
   validate?: (loaded: P) => string | undefined;
   /**
    * A request's publish, as opposed to a configured package's at boot:
    * the version's load refetches the schemas it reads.
    */
   refreshSchemas?: boolean;
   /**
    * The request places a version its host already accepted (`strict=false`,
    * or a placement with no `strict`): a new version's load refuses a model
    * file that does not compile rather than failing (docs/inputs.md, §5). A
    * version already published loads accepted whatever this says.
    */
   accepted?: boolean;
}

interface PublishResult<P> {
   loaded: P;
   version: Version;
   /** False for a re-load of a version this server already had. */
   created: boolean;
   /** Whether this publish moved the package's `latest` to the version. */
   promoted?: boolean;
}

/** One package's registry rows, as request paths read them. */
interface PackageRecords {
   latest: string | null;
   /** The package's own description, set by a request; null when none was. */
   description: string | null;
   /** Every version, archived ones included, by version. */
   versions: Map<string, Version>;
}

/**
 * A copy that adopted a contract location a placement named, with the one
 * it had, so a placement that then fails puts it back.
 */
/**
 * A copy a manifest bind loaded before it took the version's lock, under
 * the manifest it names, with what it was loaded against: the version's
 * row and the cache's generation then.
 */
interface PreloadedCopy<P> {
   fresh: P;
   generation: number;
   row: Version;
}

/** The copy a manifest bind loaded into the cache ahead of the lock. */
interface CachedBeforeLock<P> {
   cached: P;
}

/** A manifest bind's load ahead of the lock to set a capture aside failed. */
interface CaptureAsideFailed {
   captureAsideFailed: true;
}

interface Adoption<P> {
   copy?: P;
   previous?: string;
}

/**
 * One of a version's locks with its acquire already started
 * ({@link VersionHost.versionSlotLock}).
 */
export interface SlotLock {
   acquire(): Promise<() => void>;
   holding<T>(fn: () => Promise<T>): Promise<T>;
}

/** {@link VersionService.withCopyEvictedOnFailure}: evict nothing. */
const NO_RESIDENT = Symbol("no resident");

/**
 * The version rules of one environment's packages, in one place: which
 * version a request means, publishing, moving `latest`, archiving and
 * manifest binding. The registry is the authority on which versions exist,
 * the store holds their files, and the cache their compiled models.
 */
export class VersionService<P = unknown> {
   readonly cache: VersionCache<P>;
   /**
    * Each version a manifest bind is rebinding, by `package@version`, with
    * its row as it was before the bind wrote the new `manifestPath`. Until
    * the bind settles, the previous manifest is still registered
    * ({@link registeredVersions}): a bind that fails puts it back, so no
    * reclaim or drop in that window may take a table only it names.
    */
   private readonly pendingRebinds = new Map<string, Version>();
   /**
    * How many writes of each version have settled, by version: a write
    * under its lock (a bind, a run's commit, an archive, a rebind) or an
    * install of a copy in place of the one served. A manifest bind reads it
    * before it fetches ahead of the lock, and a write since (another bind of
    * a manifest rewritten in place, say) makes what it fetched stale, so it
    * fetches again under the lock. A read under the lock is not a write:
    * it never makes a bind load again.
    */
   private readonly versionWrites = new Map<string, number>();
   /**
    * The `latest` last read or set for each package, for the callers that
    * need it synchronously (which version answers a lookup by name). Never
    * consulted to decide a request: `latestOf` reads the package's records.
    */
   private readonly latestSeen = new Map<string, string | null>();
   /**
    * The versions writes moved `latest` to since the package's last registry
    * read, any of which may be `latest` now ({@link mayBeLatest}).
    */
   private readonly latestWritten = new Map<string, Set<string>>();
   /**
    * What the registry holds for each versioned package, as requests read
    * it: its `latest`, its own description and its versions. It is read once
    * and kept, so serving a request reads nothing from the registry. Only
    * this server writes those rows, and every write forgets the package's
    * entry once it has written (`forgetRecords`), so the next request reads
    * them again. A request already reading when a write lands is answered as
    * it would have been just before the write. The writes, and the checks
    * that guard them, read the registry itself.
    */
   private readonly records = new Map<string, Promise<PackageRecords>>();
   /**
    * When restoring a version's missing folder last failed, by package,
    * version and hash, so a listing or poll that touches it does not fetch
    * the location again on every call.
    */
   private readonly restoreFailedAt = new Map<string, number>();

   constructor(
      private readonly registry: VersionRegistry,
      private environmentId: string,
      private readonly store?: VersionStore,
      private readonly host?: VersionHost<P>,
   ) {
      this.cache = new VersionCache<P>({
         load: (packageName, versionId) =>
            this.loadFromRegistry(packageName, versionId),
         release: (packageName, versionId, loaded) =>
            this.requireHost().releaseVersion(packageName, versionId, loaded),
         isVersionFault,
         isCurrent: (packageName, versionId, loaded) =>
            this.host?.isCurrent?.(packageName, versionId, loaded) ?? true,
         entered: (loaded) => this.host?.versionFindable?.(loaded),
         // After the cache has kept it: a load an evict overtook is released
         // instead, and must not report itself served.
         loaded: (packageName, versionId, loaded) =>
            this.reportLoaded(packageName, versionId, loaded),
         retainedOnRefusal: (packageName, versionId, loaded) =>
            this.host?.retainedOnRefusal?.(packageName, versionId, loaded),
         ...(host?.versionPhaseSlot && host.versionPhaseSlotsOf
            ? {
                 slot: (packageName: string, versionId: string) =>
                    host.versionPhaseSlot!(packageName, versionId),
                 peekSlot: (packageName: string, versionId: string) =>
                    host.peekVersionPhaseSlot?.(packageName, versionId),
                 slotsOf: (packageName: string) =>
                    host.versionPhaseSlotsOf!(packageName),
              }
            : {}),
      });
   }

   /**
    * Bind these rules to another row of the same environment (its row was
    * deleted under it and minted anew; docs/design/server-domain.md,
    * Appendix F, SD-Q6). The rules stay one object: the pending rebinds,
    * the publishes in flight, the failed restores and the read manifests are
    * kept, since the versions, their folders and their content are the same;
    * the version locks are kept too, as fields of the package nodes' slots
    * (SD-Q14), which a rebind does not touch. What was read from the old row (`records`,
    * `latestSeen`, `latestWritten`) is forgotten, and every cached copy is
    * released through the cache's evict path: the new row names no version
    * yet, so none is served from it. Call it under the environment's lock.
    */
   rebindRow(environmentId: string): void {
      if (environmentId === this.environmentId) return;
      this.environmentId = environmentId;
      this.records.clear();
      this.latestSeen.clear();
      this.latestWritten.clear();
      this.cache.evictAll();
   }

   /** A copy of a version was cached: report it served ({@link VersionHost.onVersionLoaded}). */
   private reportLoaded(
      packageName: string,
      versionId: string,
      loaded: P,
   ): void {
      this.noteCached(packageName, versionId, loaded);
      void this.latestOf(packageName).then(
         (latest) => {
            // Still the one served: an archive or a delete may have
            // unloaded it while `latest` was read, and a version no
            // longer served must not report itself serving.
            if (this.cache.peek(packageName, versionId) !== loaded) return;
            this.host?.onVersionLoaded?.(
               packageName,
               loaded,
               latest === versionId,
            );
         },
         (error) =>
            logger.warn("Could not read latest after a version loaded", {
               packageName,
               error,
            }),
      );
   }

   private noteCached(packageName: string, versionId: string, loaded: P): void {
      this.host?.onVersionCached?.(packageName, versionId, loaded);
   }

   /** The loaded `latest` of a package, without loading or reading anything. */
   peekLatestLoaded(packageName: string): P | undefined {
      const latest = this.latestSeen.get(packageName);
      return latest ? this.cache.peek(packageName, latest) : undefined;
   }

   /**
    * Whether `versionId` may be a package's `latest`, from what this server
    * last read or set, without reading anything: true when it is, and when
    * the package's `latest` is not known here.
    */
   mayBeLatest(packageName: string, versionId: string): boolean {
      if (!this.latestSeen.has(packageName)) return true;
      // Writes that moved `latest` can finish their after-commit steps out of
      // commit order, so `latestSeen` may name an older one for a while: every
      // version a write named since the last registry read may be `latest`.
      if (this.latestWritten.get(packageName)?.has(versionId)) return true;
      return this.latestSeen.get(packageName) === versionId;
   }

   /** Remember that a write moved `latest` to `versionId` ({@link mayBeLatest}). */
   private noteLatestWritten(packageName: string, versionId: string): void {
      let written = this.latestWritten.get(packageName);
      if (!written) {
         written = new Set();
         this.latestWritten.set(packageName, written);
      }
      written.add(versionId);
   }

   /**
    * Forget everything held for a package being deleted: its loaded versions
    * (released) and what was remembered about it.
    */
   forgetPackage(packageName: string): void {
      this.cache.evictPackage(packageName);
      this.latestSeen.delete(packageName);
      this.latestWritten.delete(packageName);
      this.forgetRecords(packageName);
      for (const key of [...this.restoreFailedAt.keys()]) {
         if (key.startsWith(`${packageName}@`))
            this.restoreFailedAt.delete(key);
      }
      // A version published again after a delete may differ.
      for (const key of [...this.publishedManifests.keys()]) {
         if (key.startsWith(`${packageName}@`))
            this.publishedManifests.delete(key);
      }
   }

   /**
    * The version a request is served from, decided once per request from the
    * package's registry records, never from the disk.
    *
    *  - An unversioned package (one with no version rows) resolves to null,
    *    and is served as before, when the request names no version. Naming
    *    one is 404 VERSION_NOT_FOUND.
    *  - A named version is that version, whatever `latest` is: it must exist
    *    (404 VERSION_NOT_FOUND) and must not be archived (410
    *    VERSION_ARCHIVED).
    *  - No version, or `latest`, means the package's `latest`. A versioned
    *    package with no `latest` yet (explicit promotion, before the first
    *    move) is 404.
    */
   async resolve(
      packageName: string,
      rawVersionId?: unknown,
   ): Promise<Version | null> {
      const requested = requestedVersionId(rawVersionId);
      // A watched package's `latest` is its source directory.
      if (
         requested === undefined &&
         (await this.host?.isWatchMounted(packageName))
      ) {
         return null;
      }
      const records = await this.recordsOf(packageName);
      if (requested !== undefined) {
         const row = records.versions.get(requested);
         if (!row) {
            throw new PackageVersionError(
               "VERSION_NOT_FOUND",
               `Package ${packageName} has no version ${requested}.`,
            );
         }
         if (row.archived) {
            throw new PackageVersionError(
               "VERSION_ARCHIVED",
               `Version ${requested} of package ${packageName} is archived. Unarchive it to serve it again.`,
            );
         }
         return row;
      }

      if (records.latest !== null) {
         const row = records.versions.get(records.latest);
         if (row) return row;
      }
      if (records.versions.size > 0) {
         throw new PackageVersionError(
            "VERSION_NOT_FOUND",
            `Package ${packageName} has no latest version yet; name a version, or make one latest.`,
         );
      }
      return null;
   }

   /**
    * The version a page's URL pins, for routes that take it leniently (static
    * files): `raw` when it names a version this package has (archived
    * included, so a pinned page of an archived version is still refused), and
    * undefined otherwise, which serves `latest`. A proxy may forward a page's
    * query string with a `versionId` of its own; that must not 404 the page.
    */
   async pinnableVersion(
      packageName: string,
      raw: unknown,
   ): Promise<string | undefined> {
      if (typeof raw !== "string" || !isSemver(raw)) return undefined;
      const records = await this.recordsOf(packageName);
      return records.versions.has(raw) ? raw : undefined;
   }

   /**
    * The package's `latest` and its versions in publish order, read from the
    * registry now. Not kept: what requests read is unchanged by this read.
    */
   async versionRecords(
      packageName: string,
   ): Promise<{ latest: string | null; versions: Version[] }> {
      const records = await this.readRecords(packageName);
      return {
         latest: records.latest,
         versions: [...records.versions.values()],
      };
   }

   /**
    * Whether the package has any published version it serves: false for a
    * watched package, which serves its source directory instead.
    */
   async isVersioned(packageName: string): Promise<boolean> {
      if (await this.host?.isWatchMounted(packageName)) return false;
      return (await this.recordsOf(packageName)).versions.size > 0;
   }

   /**
    * Whether the package has any published version on record, served or
    * not: true for a watched package that has versions, whose delete must
    * remove and clean up each of them.
    */
   async hasVersionRecords(packageName: string): Promise<boolean> {
      return (await this.recordsOf(packageName)).versions.size > 0;
   }

   /** The package's `latest` version, or null. */
   async latestOf(packageName: string): Promise<string | null> {
      return (await this.recordsOf(packageName)).latest;
   }

   /**
    * The package's registry records: kept from an earlier read, or read now
    * (two statements). Kept only for a package that has versions, so names
    * requested of packages that have none hold nothing here.
    */
   private recordsOf(packageName: string): Promise<PackageRecords> {
      const kept = this.records.get(packageName);
      if (kept) return kept;
      const reading = this.readRecords(packageName);
      this.records.set(packageName, reading);
      const drop = () => {
         if (this.records.get(packageName) === reading) {
            this.records.delete(packageName);
         }
      };
      reading.then((read) => {
         // Only a read still kept says what `latest` is: one a write overtook
         // (and forgot) read the rows from before that write, and must not
         // put back the `latest` it moved.
         if (this.records.get(packageName) === reading) {
            this.latestSeen.set(packageName, read.latest);
            // The registry's own answer: the writes before it are settled.
            this.latestWritten.delete(packageName);
         }
         if (read.versions.size === 0) drop();
      }, drop);
      return reading;
   }

   private async readRecords(packageName: string): Promise<PackageRecords> {
      const pkg = await this.registry.getPackageByName(
         this.environmentId,
         packageName,
      );
      const versions = await this.registry.listVersions(
         this.environmentId,
         packageName,
      );
      const latest = pkg?.latestVersion ?? null;
      return {
         latest,
         description: pkg?.description ?? null,
         versions: new Map(versions.map((v) => [v.versionId, v])),
      };
   }

   /**
    * Forget the package's kept records, once a write to them has landed (or
    * failed, leaving them in a state nobody read), so the next request reads
    * the registry again.
    */
   private forgetRecords(packageName: string): void {
      this.records.delete(packageName);
   }

   /** A write to the package's rows settled: forget them, and tell the host. */
   private async recordsWritten(packageName: string): Promise<void> {
      this.forgetRecords(packageName);
      await this.host?.recordsChanged?.(packageName);
   }

   /**
    * Whether `versionId` was deleted or archived while a load of it ran, so
    * the load's failure (its files went as it read them) is not the answer.
    * Read from the registry: a delete forgets the records requests share only
    * once the folder is gone. `createdAt` tells it from another published
    * under its id since. False when the registry cannot say, so the load's own
    * error stands.
    */
   private async removedDuringLoad(
      packageName: string,
      versionId: string,
      createdAt?: Date,
   ): Promise<boolean> {
      try {
         const row = await this.registry.getVersion(
            this.environmentId,
            packageName,
            versionId,
         );
         return (
            !row ||
            row.archived ||
            (createdAt !== undefined &&
               row.createdAt.getTime() !== createdAt.getTime())
         );
      } catch (error) {
         logger.warn("Could not read a version whose load failed", {
            packageName,
            versionId,
            error,
         });
         return false;
      }
   }

   /**
    * The version a request names (or `latest`) as a loaded package, or null
    * for a package with no versions. Loads it on first use. A load overtaken
    * by an archive or a delete, whether it finished or failed, resolves
    * again, so the caller gets what that change means (410, 404) rather than
    * a version no longer served or the error its missing files caused.
    */
   async getLoaded(
      packageName: string,
      rawVersionId?: unknown,
   ): Promise<{ loaded: P; version: Version } | null> {
      for (let attempt = 0; ; attempt++) {
         const version = await this.resolve(packageName, rawVersionId);
         if (!version) return null;
         try {
            return {
               loaded: await this.cache.get(packageName, version.versionId),
               version,
            };
         } catch (err) {
            if (attempt >= 2) throw err;
            if (err instanceof VersionEvictedDuringLoadError) continue;
            if (
               !(await this.removedDuringLoad(
                  packageName,
                  version.versionId,
                  version.createdAt,
               ))
            ) {
               throw err;
            }
            this.forgetRecords(packageName);
         }
      }
   }

   /**
    * Publish a version: the version is the one the downloaded tree's
    * publisher.json declares.
    *
    *  1. No lock: download into staging, read the version, hash the tree.
    *  2. The version's lock: refuse different content under an existing
    *     version (409), treat the same content as a re-load; otherwise place
    *     the tree at `<pkg>/<dir>/`, compile it and run the publish checks.
    *  3. One registry transaction: record the version and, when the promotion
    *     rule says so, move `latest`. Any failure before it removes the
    *     placed folder, so a refused version leaves nothing behind.
    *  4. The package's own lock only for its first version, which moves its
    *     unversioned tree aside and puts it back if the publish fails.
    */
   async publish(
      packageName: string,
      downloader: (stagingPath: string) => Promise<PackageFetched | void>,
      options: PublishOptions<P>,
   ): Promise<PublishResult<P>> {
      const host = this.requireHost();
      const store = this.requireStore();
      // Before any path is built from it.
      assertSafePackageName(packageName);
      // A manifest binding, on a new version or one published again, writes
      // the version's row: refused as PATCH and PUT refuse it.
      if (options.manifestLocation) {
         refuseUnderSimulation("publishing a version with a manifestLocation");
      }
      await this.refuseWatchMounted(packageName);
      host.admit(packageName, "publish a package version");
      const publish = async () =>
         this.publishStagedVersion(
            await store.stage(packageName, downloader),
            // A signed URL's query is a credential: never recorded. A GitHub location keeps its ref, which a restore fetches again.
            {
               ...options,
               sourceLocation: redactLocation(options.sourceLocation, {
                  recorded: true,
               }),
            },
         );
      const tracked = () =>
         host.trackPublish
            ? host.trackPublish(packageName, publish)
            : publish();
      // One deadline from the fetch to the commit (package_load_deadline.ts),
      // admitted as a package write (withPackageWrite).
      const timed = () => withPackageLoadDeadline(packageName, tracked);
      const result = await (host.withPackageWrite
         ? host.withPackageWrite(timed)
         : timed());
      // A placement of a version already held (every boot's) at debug.
      logger[result.created ? "info" : "debug"]("Package version published", {
         packageName,
         versionId: result.version.versionId,
         created: result.created,
         latest: result.promoted === true,
      });
      return result;
   }

   /**
    * The versions being published now: from the moment the staged tree names
    * its version until the publish settles. A version new to the package has
    * no row until its commit, so this is the only place a status read can see
    * it loading.
    */
   publishingVersions(): { packageName: string; versionId: string }[] {
      return [...this.versionsPublishing.values()].map(
         ({ packageName, versionId }) => ({ packageName, versionId }),
      );
   }

   /**
    * When a publish of this version, in flight now, named it (see
    * publishingVersions); undefined when none is.
    */
   publishingSince(packageName: string, versionId: string): number | undefined {
      return this.versionsPublishing.get(versionKeyOf(packageName, versionId))
         ?.since;
   }

   /** Publish a staged version; the stage is consumed. */
   private async publishStagedVersion(
      staged: StagedVersion,
      options: PublishOptions<P>,
   ): Promise<PublishResult<P>> {
      const host = this.requireHost();
      const store = this.requireStore();
      const { packageName } = staged;
      // Counted before it decides which path it takes, so a delete of the
      // package's last version leaves the package (its row and its folder)
      // in place for it (see removePackageIfEmpty).
      this.publishesInFlight.set(
         packageName,
         (this.publishesInFlight.get(packageName) ?? 0) + 1,
      );
      const publishingKey = versionKeyOf(packageName, staged.versionId);
      const publishing = this.versionsPublishing.get(publishingKey);
      this.versionsPublishing.set(publishingKey, {
         packageName,
         versionId: staged.versionId,
         count: (publishing?.count ?? 0) + 1,
         since: publishing?.since ?? Date.now(),
      });
      try {
         await this.refuseWatchMounted(packageName);
         const published = !(await this.isVersioned(packageName))
            ? await host.withPackageLock(packageName, async () => {
                 // A package new to the environment (SD-A6): refused under
                 // the folded-name lock beside another spelling.
                 await host.assertNoPackageCaseConflict(packageName);
                 return host.holdingUnversionedReads(packageName, () =>
                    this.publishStaged(staged, options, true),
                 );
              })
            : (await this.latestOf(packageName)) === null
              ? // No `latest` (explicit promotion, before the first): the
                // scope check reads the other versions, so two publishes of
                // different scopes would each pass it before the other's row
                // commits. The package's lock, taken before the version's as
                // a first publish takes it, makes check and commit one step.
                await host.withPackageLock(packageName, () =>
                   this.publishStaged(staged, options, false),
                )
              : await this.publishStaged(staged, options, false);
         return published;
      } finally {
         // Committed or rolled back: a committed version is listed from its
         // row from here on.
         const entry = this.versionsPublishing.get(publishingKey);
         if (entry !== undefined && entry.count > 1) {
            entry.count -= 1;
         } else {
            this.versionsPublishing.delete(publishingKey);
         }
         // Placed trees were renamed away; this only removes one that was not.
         // Never allowed to replace the publish's own error.
         await store.discard(staged).catch((error) =>
            logger.warn("Could not remove a staged package version", {
               packageName,
               error,
            }),
         );
         const left = (this.publishesInFlight.get(packageName) ?? 1) - 1;
         if (left > 0) {
            this.publishesInFlight.set(packageName, left);
         } else {
            this.publishesInFlight.delete(packageName);
            // A delete of its last version waited for this publish: delete
            // the package now if this publish left it with no versions.
            // Not this publish's own work, so outside its load: a cancelled
            // publish must not cancel the removal its delete left to it.
            if (this.packagesToRemove.has(packageName)) {
               await outsideLoadSignal(() =>
                  this.removePackageIfEmpty(packageName),
               ).catch((error) =>
                  logger.warn(
                     "Could not delete a package left with no versions",
                     { packageName, error },
                  ),
               );
            }
         }
      }
   }

   /** A watched package serves its own source directory: no versions. */
   private async refuseWatchMounted(packageName: string): Promise<void> {
      if (await this.requireHost().isWatchMounted(packageName)) {
         throw new BadRequestError(
            `Package ${packageName} is mounted for watch mode, which serves its source directory as it changes, so it cannot hold published versions. Publish it from another location, or start the server without watching it.`,
         );
      }
   }

   private async publishStaged(
      staged: StagedVersion,
      options: PublishOptions<P>,
      holdingPackageLock: boolean,
   ): Promise<PublishResult<P>> {
      const { packageName, versionId, dirName } = staged;
      return this.withVersionWrite(packageName, versionId, async () => {
         const host = this.requireHost();
         // Under the version's lock: an environment delete that began while
         // this waited refuses it.
         host.assertAcceptingPackageWrites?.();
         const store = this.requireStore();
         const existing = await this.registry.getVersion(
            this.environmentId,
            packageName,
            versionId,
         );
         if (existing) return this.reload(existing, staged, options);

         const versions = await this.registry.listVersions(
            this.environmentId,
            packageName,
         );
         const spelling = versionSpellingKey(versionId);
         const twin = versions.find(
            (v) => versionSpellingKey(v.versionId) === spelling,
         );
         if (twin) {
            throw new PackageVersionError(
               "VERSION_CONFLICT",
               twin.versionId.toLowerCase() === versionId.toLowerCase()
                  ? `Version ${versionId} differs from the published version ${twin.versionId} only by letter case, and the two would share a folder on a case-insensitive filesystem. Publish under another version.`
                  : `Version ${versionId} is the published version ${twin.versionId} written with leading zeros, and the two would compare equal. Publish under another version.`,
            );
         }
         // An id a delete freed: what that version still owes is reclaimed
         // before this one loads and its row clears the old records.
         // Simulation skips that reclaim, so the commit would delete records
         // naming tables nothing else drops: refused instead, while it leaves
         // a publish that clears nothing alone.
         if (
            simulationActive() &&
            (await this.registry.hasRunRecordsClearedByPublish(
               this.environmentId,
               packageName,
               versionId,
            ))
         ) {
            refuseUnderSimulation(
               `publishing version ${versionId} of package ${packageName}, whose deleted predecessor of the same id left run records to reclaim,`,
            );
         }
         // Not the publish's own work: a cancel of the publish must not stop
         // it halfway, as it would stop its statements.
         await outsideLoadSignal(
            async () => await host.reclaimOwedBy?.(packageName, versionId),
         );

         // Only the package's first version moves an unversioned tree aside,
         // and only while holding the package lock, with reads of the
         // unversioned copy waiting on it (holdingUnversionedReads). Rows read
         // under that lock are final: a concurrent first publish of another
         // version committed before this one got it.
         const first = holdingPackageLock && versions.length === 0;
         const gitRef = options.gitRef ?? staged.gitRef;
         let held: Awaited<ReturnType<VersionStore["holdLegacy"]>> = null;
         const madeFolder =
            first && !(await store.hasPackageFolder(packageName));
         let loaded: P | undefined;
         let prepared: PreparedCopy<P> | undefined;
         let committed: { version: Version; promoted: boolean };
         // Set when the commit itself lost its connection, and only then.
         let commitOutcomeUnknown = false;
         // Why a package's first publish is refused, when the package is at
         // fault or its database could not be read: listed, though it has no
         // version.
         let failed: FailedCompile | UnreadCompile | undefined;
         try {
            held = first ? await store.holdLegacy(packageName) : null;
            const placing = async (): Promise<void> => {
               // A folder with no row is a placement whose publish never
               // committed.
               if (await store.isPlaced(packageName, dirName)) {
                  await store.remove(packageName, dirName);
               }
               if (!(await store.place(staged, { pending: true }))) {
                  throw new Error(
                     `The folder for version ${versionId} of package ${packageName} appeared while it was being placed.`,
                  );
               }
            };
            await this.withFilesLock(packageName, versionId, () =>
               host.withPackagePlacement
                  ? host.withPackagePlacement(packageName, placing)
                  : placing(),
            );
            // The request's signed read is armed for this load alone, the one that binds it.
            loaded = await this.sharingManifestFetches(async () => {
               prepared = await host.prepareVersion?.(
                  newRow({
                     environmentId: this.environmentId,
                     packageName,
                     versionId,
                     dirName,
                     contentHash: staged.contentHash,
                     sourceLocation: options.sourceLocation,
                     manifestPath: options.manifestLocation || null,
                     description: staged.description,
                     gitRef: gitRef ?? null,
                     ...(staged.files && {
                        fileManifest: encodeVersionFiles(staged.files),
                     }),
                  }),
                  {
                     publish: {
                        contract: options.contract,
                        accepted: options.accepted === true,
                     },
                     needsManifest: false,
                  },
               );
               if (prepared) return prepared.loaded;
               return host.loadVersion(
                  packageName,
                  store.versionPath(packageName, dirName),
                  {
                     versionId,
                     manifestPath: options.manifestLocation || null,
                     sourceLocation: options.sourceLocation,
                     hostOwned: false,
                     contentHash: staged.contentHash,
                     gitRef: gitRef ?? null,
                     ...(staged.files
                        ? { fileManifest: encodeVersionFiles(staged.files) }
                        : {}),
                  },
                  options.refreshSchemas ||
                     options.contract?.location ||
                     options.accepted
                     ? {
                          ...(options.refreshSchemas
                             ? { refreshSchemas: true }
                             : {}),
                          ...(options.contract?.location
                             ? {
                                  contractLocation: options.contract?.location,
                               }
                             : {}),
                          ...(options.accepted ? { accepted: true } : {}),
                       }
                     : undefined,
               );
            }, options.manifestPreread);
            if (options.bindingRecord) {
               host.applyBindingRecord?.(
                  packageName,
                  versionId,
                  loaded,
                  options.bindingRecord,
                  Boolean(options.manifestLocation) && !options.contract,
               );
            }
            let refusal: string | undefined;
            try {
               refusal = options.validate?.(loaded);
            } catch (error) {
               failed = compileFailureOf(error);
               throw error;
            }
            if (refusal) {
               failed = failedCompile(refusal);
               throw new BadRequestError(refusal);
            }
            // Inside the rollback below: a load cancelled by now removes its
            // placement, and one that passes commits.
            commitLoad();
            const captured =
               !prepared && options.contract?.location === undefined
                  ? host.capturedContractOf?.(loaded)
                  : undefined;
            // A package new to this server gets its row in the same
            // transaction as its first version, so a crash before the commit
            // leaves no package without a version. Only under the package
            // lock, which a delete of the package takes: a further version
            // whose package was deleted meanwhile is refused, not recreated.
            // Keyed on the lock rather than on `first`: under it, a row a
            // concurrent first publish committed stays as it is (the insert
            // is a no-op), and a package deleted before the lock was taken is
            // a first version of an empty name again.
            // The request's description is written by the same commit.
            // From here the placement may commit: its marker says so, for a
            // boot that finds it and no row (#2345).
            await store.markCommitting(packageName, dirName);
            try {
               committed = await this.registry.commitPublish(
                  {
                     versionId,
                     environmentId: this.environmentId,
                     packageName,
                     dirName,
                     contentHash: staged.contentHash,
                     sourceLocation: options.sourceLocation,
                     manifestPath: options.manifestLocation || null,
                     description: staged.description,
                     // Its file manifest, read with the content hash: what
                     // its files are verified against when written again.
                     ...(staged.files
                        ? { fileManifest: encodeVersionFiles(staged.files) }
                        : {}),
                     // Its load bound the host manifest it names (not one whose
                     // fetch failed): the row is marked in the same insert.
                     hostOwned:
                        prepared?.manifestRead ??
                        host.hostMarked?.(loaded) ??
                        false,
                     ...((lastCompile) => (lastCompile ? { lastCompile } : {}))(
                        host.lastCompileOf?.(loaded),
                     ),
                     ...(gitRef !== undefined ? { gitRef } : {}),
                  },
                  promoteOnPublish(versionId, options.promotion),
                  {
                     createPackage: holdingPackageLock,
                     ...prepared?.commit,
                     // The location the placement names, with the row: a
                     // placement never commits without it (docs/inputs.md, §2).
                     ...(!prepared && options.contract?.location !== undefined
                        ? { contractLocation: options.contract?.location }
                        : {}),
                     // Standalone, the contract the load captured, with the
                     // row: never written after the commit, where a crash or a
                     // failed write would leave the version to capture a
                     // drifted warehouse as its baseline at its next load.
                     ...(captured !== undefined
                        ? { capturedContract: captured }
                        : {}),
                     // The package's own description is one a request set. A
                     // package that was unversioned may carry one synced from
                     // its old tree's publisher.json: its first version clears
                     // it, so the package reads as its latest version's until a
                     // request sets one. Written by the commit itself, so a
                     // crash cannot keep the old one beside the new version.
                     ...(first || options.description !== undefined
                        ? { packageDescription: options.description ?? null }
                        : {}),
                  },
               );
            } catch (commitError) {
               // A commit that lost its connection may have committed: the
               // catalog's answer, not the COMMIT, is what failed.
               commitOutcomeUnknown = isConnectionFailure(commitError);
               throw commitError;
            }
         } catch (err) {
            prepared?.drop();
            host.publishRolledBack?.(packageName, versionId);
            if (loaded !== undefined) {
               host.releaseVersion(packageName, versionId, loaded);
            }
            if (commitOutcomeUnknown) {
               // The catalog stopped answering mid-commit (a Postgres
               // catalog whose COMMIT went through but whose answer was
               // lost): the version may be committed, so its files, its
               // contract and the package's state stay. If it did not
               // commit, the next startup's sweep removes the folder no row
               // names, and restores an unversioned tree it holds.
               logger.error(
                  "The catalog stopped answering while a version was committed; its files are kept until the outcome is known",
                  { packageName, versionId, error: err },
               );
               throw err;
            }
            // What its load recorded of its contract goes with it.
            await host.discardVersionContract?.(packageName, versionId);
            // And the binding record its placement applied.
            host.discardBindingRecord?.(packageName, versionId);
            await store.remove(packageName, dirName);
            if (held) {
               await store
                  .restoreLegacy(held)
                  .catch((restoreErr) =>
                     logger.error(
                        "Could not put back an unversioned package tree after a failed first versioned publish; it is restored at the next startup",
                        { packageName, error: restoreErr },
                     ),
                  );
            } else if (madeFolder) {
               // An empty folder left here would tell the next boot that a
               // configured package's first publish failed, and bring back
               // one that was deleted before this publish (#3092).
               await store.removeEmptyPackageFolder(packageName);
            }
            failed ??= host.compileFailureOf?.(err);
            // An unversioned copy put back still serves: its own result stands.
            if (first && failed && !held) {
               try {
                  await this.registry.recordFailedFirstPublish(
                     this.environmentId,
                     packageName,
                     failed,
                     options.sourceLocation,
                  );
               } catch (error) {
                  logger.warn(
                     "Could not record a package's failed first publish; it is not listed",
                     { packageName, code: errorCodeOf(error) },
                  );
               }
            }
            throw err;
         }

         // Its row is in: the folder is no longer an uncommitted placement.
         const answers = !prepared || (await prepared.hold(committed.version));
         await store.settle(packageName, dirName);
         if (answers) this.adopt(packageName, versionId, loaded);
         if (committed.promoted) {
            this.latestSeen.set(packageName, versionId);
            this.noteLatestWritten(packageName, versionId);
            await host.latestMoved?.(packageName, versionId);
         }
         if (held) {
            await store.dropLegacy(held);
         }
         if (first) host.retireUnversioned(packageName);
         if (!answers) {
            host.releaseVersion(packageName, versionId, loaded);
            throw notBoundNow(packageName, versionId);
         }
         // The package's own description is one a request set. A package
         // that was unversioned may carry one synced from its old tree's
         // publisher.json: its first version clears it, so the package reads
         // as its latest version's until a request sets one.
         host.onVersionLoaded?.(packageName, loaded, committed.promoted);
         return {
            loaded,
            version: committed.version,
            created: true,
            promoted: committed.promoted,
         };
      });
   }

   /**
    * Publishing a version this server already holds: placement, not a new
    * publish. The same content succeeds and writes no files; different
    * content is 409 and an archived version 410. A non-null manifest on the
    * request binds the version to it. `latest` is left where it is: a
    * placement is the same publish again (a retry, or a load onto one more
    * server), so it must not undo a rollback made since. Only a package with
    * no `latest` at all takes the version as its `latest`, under
    * `on-publish`.
    */
   private async reload(
      existing: Version,
      staged: StagedVersion,
      options: PublishOptions<P>,
   ): Promise<PublishResult<P>> {
      const { packageName, versionId } = existing;
      const host = this.requireHost();
      if (existing.contentHash !== staged.contentHash) {
         throw new PackageVersionError(
            "VERSION_CONFLICT",
            `Version ${versionId} of package ${packageName} is already published with different content. Bump the "version" in publisher.json and publish again.`,
         );
      }
      if (existing.archived) {
         throw new PackageVersionError(
            "VERSION_ARCHIVED",
            `Version ${versionId} of package ${packageName} is archived. Unarchive it instead of publishing it again.`,
         );
      }
      // After the archived check, so a refused publish keeps no manifest.
      await this.verifyFiles(existing, staged);
      // A placement of a version already published may name where its host
      // keeps its contract, read at its next load (docs/inputs.md, §2):
      // checked and recorded before anything else, so a location that is
      // refused changes nothing, and put back when the placement fails.
      const recorded =
         options.contract?.location && !host.prepareVersion
            ? await host.recordContractLocation?.(
                 packageName,
                 existing,
                 options.contract?.location,
              )
            : undefined;
      const adoption: Adoption<P> = {};
      try {
         return await this.placeExistingLocked(
            packageName,
            versionId,
            staged,
            existing,
            options,
            recorded,
            adoption,
         );
      } catch (error) {
         await recorded
            ?.restore()
            .catch((restoreError) =>
               logger.error(
                  "Could not restore a version's contract location after its placement failed",
                  { packageName, versionId, error: restoreError },
               ),
            );
         // A read while the placement ran may have loaded the version
         // against the location it named: that copy, or such a load still
         // in flight, leaves the cache, so the next load reads the location
         // restored.
         //
         // A copy that adopted the location (its contract is the one there)
         // compiled against the one restored as well: it takes its previous
         // location back and serves on.
         const now = this.cache.peek(packageName, versionId);
         if (host.prepareVersion) {
            // What answered goes on answering.
         } else if (adoption.copy !== undefined && now === adoption.copy) {
            host.adoptContractLocation?.(now, adoption.previous);
         } else if (
            options.contract?.location !== undefined &&
            (now === undefined ||
               host.loadedContractLocationOf?.(now) ===
                  options.contract?.location)
         ) {
            this.cache.evict(packageName, versionId);
         }
         throw error;
      }
   }

   /** The rest of a placement of a version already published, after its contract location. */
   private async placeExistingLocked(
      packageName: string,
      versionId: string,
      staged: StagedVersion,
      existing: Version,
      options: PublishOptions<P>,
      recorded: RecordedContractLocation<P> | undefined,
      adoption: Adoption<P>,
   ): Promise<PublishResult<P>> {
      const host = this.requireHost();
      const store = this.requireStore();
      await this.withFilesLock(packageName, existing.versionId, async () => {
         if (!(await store.isPlaced(packageName, existing.dirName))) {
            await store.place(staged);
         }
      });

      // A copy served now that was not checked against the contract this
      // placement names is not what the placement answers: it leaves the
      // cache, and the load below checks the version against that contract
      // (docs/inputs.md, §2), as a cold replica's would. With no copy served,
      // a load in flight may have read the location before this one: it is
      // overtaken, so the load below never joins it. A copy whose contract
      // equals the one at that location is already checked against it: it
      // adopts the location and serves on, with no load.
      let resident = this.cache.peek(packageName, versionId);
      if (
         !host.prepareVersion &&
         options.contract?.location !== undefined &&
         (resident === undefined ||
            host.loadedContractLocationOf?.(resident) !==
               options.contract?.location)
      ) {
         if (
            resident !== undefined &&
            host.adoptContractLocation &&
            recorded?.sameContract(resident)
         ) {
            adoption.copy = resident;
            adoption.previous = host.loadedContractLocationOf?.(resident);
            host.adoptContractLocation(resident, options.contract?.location);
         } else {
            this.cache.evict(packageName, versionId);
         }
      }

      let version = existing;
      /** The bind wrote all that the request asks for: whether it promoted the version. */
      let promotedByBind: boolean | undefined;
      // A request's signed read binds even at the URI the row names: its
      // stored URI has lost the signature, so the URI says nothing of the bytes.
      const newManifest =
         options.manifestLocation &&
         (options.manifestLocation !== existing.manifestPath ||
            options.manifestPreread)
            ? options.manifestLocation
            : undefined;
      // One fetch of the manifest for the binds below: a bind that failed
      // reports no bound manifest, so the second would read it again.
      const loaded = await this.withCopyEvictedOnFailure(
         packageName,
         versionId,
         options.contract?.location !== undefined && !host.prepareVersion
            ? resident
            : NO_RESIDENT,
         () =>
            this.sharingManifestFetches(async () => {
               if (host.prepareVersion) {
                  if (
                     !newManifest &&
                     !options.contract?.location &&
                     !options.bindingRecord
                  ) {
                     return this.loadOrRefuse(packageName, versionId);
                  }
                  const bound = await this.bindPrepared(existing, {
                     manifestLocation: newManifest ?? existing.manifestPath,
                     contract: options.contract,
                     bindingRecord: options.bindingRecord,
                     preread: options.manifestPreread,
                     needsManifest: false,
                     ofPackage: {
                        packageDescription: options.description,
                        isLatestIfNone: options.promotion === "on-publish",
                     },
                  });
                  ({ version, promoted: promotedByBind } = bound);
                  return (resident = bound.loaded);
               }
               // A binding record the placement would refuse changes nothing: it
               // is checked against the version's contract before the manifest is
               // written or bound (docs/inputs.md, §3: an invalid record binds
               // nothing). Its load runs before the request's signed read is
               // armed, so a refused record leaves no copy bound to it.
               if (
                  newManifest &&
                  options.bindingRecord &&
                  host.checkBindingRecord
               ) {
                  host.checkBindingRecord(
                     packageName,
                     versionId,
                     await this.cache.get(packageName, versionId),
                     options.bindingRecord,
                  );
               }
               return this.sharingManifestFetches(async () => {
                  let boundResident: P | undefined;
                  if (newManifest) {
                     // The publish commits as it writes the row: a cancel past
                     // here waits for the bind below, so the row never names a
                     // binding the served copy did not adopt.
                     commitLoad();
                     version = await this.registry.setVersionManifestPath(
                        this.environmentId,
                        packageName,
                        versionId,
                        newManifest,
                     );
                     const resident = this.cache.peek(packageName, versionId);
                     if (resident !== undefined) {
                        await this.adoptingOrUndone(
                           packageName,
                           existing,
                           undefined,
                           () =>
                              host.bindVersionManifest(resident, newManifest, {
                                 strictOwner: true,
                              }),
                        );
                        boundResident = resident;
                     }
                  }

                  // Loaded before `latest` can point at it: a version that cannot load
                  // must never become what every request without a version reaches.
                  // A load that runs out of time after the row was written says
                  // so: the new manifest location stays recorded.
                  const loaded = await this.cache
                     .get(packageName, versionId)
                     .catch((error: unknown) => {
                        if (
                           newManifest &&
                           error instanceof PackageLoadTimeoutError
                        ) {
                           throw new PackageLoadTimeoutError(
                              error.packageName,
                              error.phase,
                              error.setting,
                              error.limitMs,
                              `version ${versionId}'s manifest location ${newManifest} was recorded before the load, and stays: the version binds it when it next loads`,
                           );
                        }
                        throw error;
                     });
                  // A load already running when the manifest was written binds the
                  // one it read before, and one that joined it has the same URI
                  // whatever it read; bring it up to the row.
                  if (
                     newManifest &&
                     host.boundManifestOf &&
                     loaded !== boundResident &&
                     (host.boundManifestOf(loaded) !== newManifest ||
                        options.manifestPreread)
                  ) {
                     // A copy loaded around the row's write, which may carry
                     // the mark its load's bind gave it: it leaves the cache
                     // when the adopt fails, as an adopted one does below.
                     await this.adoptingOrUndone(
                        packageName,
                        existing,
                        loaded,
                        () =>
                           host.bindVersionManifest(loaded, newManifest, {
                              strictOwner: true,
                           }),
                     );
                  } else if (newManifest && host.adoptBoundVersion) {
                     // Bound as it loaded, which marks leniently: the host's
                     // placement adopts it strictly, as a bind it names does.
                     await this.adoptingOrUndone(
                        packageName,
                        existing,
                        loaded,
                        () => host.adoptBoundVersion!(loaded),
                     );
                  }
                  // The placement's binding record, on the copy it serves.
                  if (options.bindingRecord) {
                     host.applyBindingRecord?.(
                        packageName,
                        versionId,
                        loaded,
                        options.bindingRecord,
                     );
                  }
                  // A copy held to a capture, now bound to a host's manifest
                  // naming no contract location, loads again, live, as a
                  // manifest bind's does (setManifestLocked); a load that fails
                  // leaves it bound in place.
                  if (
                     newManifest &&
                     options.contract?.location === undefined &&
                     host.holdsCapturedContract?.(loaded) === true
                  ) {
                     return this.loadSettingCaptureAside(
                        packageName,
                        versionId,
                        loaded,
                        version,
                     );
                  }
                  return loaded;
               }, options.manifestPreread);
            }),
      );
      const answered = async (promoted: boolean) => {
         if (promoted) {
            this.latestSeen.set(packageName, versionId);
            this.noteLatestWritten(packageName, versionId);
            await host.latestMoved?.(packageName, versionId);
            host.onVersionLoaded?.(packageName, loaded, true);
         }
         return { loaded, version, created: false, promoted };
      };
      if (promotedByBind !== undefined) return answered(promotedByBind);
      try {
         // A publish that bound nothing commits here, before its first write.
         commitLoad();
         if (options.description !== undefined) {
            // Never creates the row, as after a commit.
            await this.registry.setPackageDescription(
               this.environmentId,
               packageName,
               options.description,
            );
         }
         const promoted =
            options.promotion === "on-publish" &&
            (await this.registry.setLatestVersion(
               this.environmentId,
               packageName,
               versionId,
               (current) => current === null,
            ));
         const answer = await answered(promoted);
         version =
            (await this.registry.getVersion(
               this.environmentId,
               packageName,
               versionId,
            )) ?? version;
         return { ...answer, version };
      } catch (error) {
         // The placement failed, and its contract location is put back: a
         // copy it loaded against that location leaves the cache, so the
         // next load checks against the location restored.
         if (
            options.contract?.location !== undefined &&
            loaded !== resident &&
            this.cache.peek(packageName, versionId) === loaded
         ) {
            this.cache.evict(packageName, versionId);
         }
         throw error;
      }
   }

   /**
    * `fn`, a re-publish's bind of the manifest it names or its adopt of the
    * version for the host. When the store cannot record that the host owns
    * the version, nothing of the manifest stands: the row names the manifest
    * it named before (a bind already put its copy back), and a copy that
    * loaded bound to the new one leaves the cache, so the next load reads
    * the row restored.
    */
   private async adoptingOrUndone(
      packageName: string,
      existing: Version,
      loadedBound: P | undefined,
      fn: () => Promise<void>,
   ): Promise<void> {
      try {
         await fn();
      } catch (error) {
         if (this.requireHost().isHostMarkFailure?.(error)) {
            await this.registry
               .setVersionManifestPath(
                  this.environmentId,
                  packageName,
                  existing.versionId,
                  existing.manifestPath,
               )
               .catch((restoreError) =>
                  logger.error(
                     "Could not restore a version's manifest after its host mark failed",
                     {
                        packageName,
                        versionId: existing.versionId,
                        error: restoreError,
                     },
                  ),
               );
            if (
               loadedBound !== undefined &&
               this.cache.peek(packageName, existing.versionId) === loadedBound
            ) {
               this.cache.evict(packageName, existing.versionId);
            }
         }
         throw error;
      }
   }

   /**
    * `fn`, a placement's load and binds; when it fails and the placement
    * named a contract location, a copy it left in the cache other than
    * `resident` (compiled against that location, which the caller puts
    * back) leaves the cache, so the next load checks against the location
    * restored. With {@link NO_RESIDENT}, nothing is evicted.
    */
   private async withCopyEvictedOnFailure<T>(
      packageName: string,
      versionId: string,
      resident: P | undefined | typeof NO_RESIDENT,
      fn: () => Promise<T>,
   ): Promise<T> {
      try {
         return await fn();
      } catch (error) {
         if (resident !== NO_RESIDENT) {
            const now = this.cache.peek(packageName, versionId);
            if (now !== undefined && now !== resident) {
               this.cache.evict(packageName, versionId);
            }
         }
         throw error;
      }
   }

   /**
    * A package's versions, highest first, archived ones included, with the
    * package's `latest`. A package with no versions has none to list.
    */
   async listVersions(
      packageName: string,
   ): Promise<{ latest: string | null; versions: Version[] }> {
      const versions = await this.registry.listVersions(
         this.environmentId,
         packageName,
      );
      versions.sort((a, b) => {
         const order = compareSemver(b.versionId, a.versionId);
         // Build metadata does not order versions; the later publish first.
         return order !== 0
            ? order
            : b.createdAt.getTime() - a.createdAt.getTime();
      });
      return { latest: await this.latestOf(packageName), versions };
   }

   /** Every version in the environment, each with its package's `latest`. */
   async listAllVersions(): Promise<(Version & { latest: string | null })[]> {
      const rows = await this.registry.listVersionsByEnvironment(
         this.environmentId,
      );
      const latestByPackage = new Map<string, string | null>();
      for (const name of new Set(rows.map((r) => r.packageName))) {
         latestByPackage.set(name, await this.latestOf(name));
      }
      return rows.map((r) => ({
         ...r,
         latest: latestByPackage.get(r.packageName) ?? null,
      }));
   }

   /** Set the package's own description (not any version's). */
   async setPackageDescription(
      packageName: string,
      description: string,
   ): Promise<void> {
      try {
         if (
            !(await this.registry.setPackageDescription(
               this.environmentId,
               packageName,
               description,
            ))
         ) {
            throw new PackageNotFoundError(
               `Package ${packageName} was deleted while its description was being set.`,
            );
         }
      } finally {
         this.forgetRecords(packageName);
      }
   }

   /**
    * The package's own description, set by a create or PATCH request; null
    * when none was. A version's publisher.json description is that version's.
    */
   async packageDescriptionOf(packageName: string): Promise<string | null> {
      return (await this.recordsOf(packageName)).description;
   }

   /** Every registered version, archived ones included, of every package here. */
   async registeredVersions(): Promise<Version[]> {
      const rows = await this.registry.listVersionsByEnvironment(
         this.environmentId,
      );
      // A rebind under way: its previous manifest is registered too, until
      // the bind settles (pendingRebinds).
      const previous = [...this.pendingRebinds.values()].filter(
         (v) => v.manifestPath,
      );
      return previous.length === 0 ? rows : [...rows, ...previous];
   }

   /** Every version in service (not archived), of every package here. */
   async activeVersions(): Promise<Version[]> {
      return (
         await this.registry.listVersionsByEnvironment(this.environmentId)
      ).filter((v) => !v.archived);
   }

   /**
    * A version's publisher.json as it was published, read from its folder
    * without loading the version. The folder never changes, so it is read
    * once. Null when the folder is missing (it is fetched again when the
    * version next loads) or the file does not parse.
    *
    * The read itself is what is kept, from before it starts, so a delete, an
    * archive or the package's removal while it runs drops it, and nothing
    * puts its result back afterwards: a version id deleted and published
    * again with other content is read anew. A failed read is not kept.
    */
   async publishedManifestOf(
      version: Pick<Version, "packageName" | "dirName">,
   ): Promise<Record<string, unknown> | null> {
      const key = `${version.packageName}@${version.dirName}`;
      const kept = this.publishedManifests.get(key);
      if (kept) return kept;
      const reading = this.readPublishedManifest(version);
      this.publishedManifests.set(key, reading);
      const read = await reading;
      if (read === null && this.publishedManifests.get(key) === reading) {
         this.publishedManifests.delete(key);
      }
      return read;
   }

   private async readPublishedManifest(
      version: Pick<Version, "packageName" | "dirName">,
   ): Promise<Record<string, unknown> | null> {
      try {
         const versionRoot = this.requireStore().versionPath(
            version.packageName,
            version.dirName,
         );
         const read = await readPackageManifest(versionRoot);
         return "manifest" in read ? read.manifest : null;
      } catch {
         return null;
      }
   }

   /** Each version's publisher.json read, by `package@folder` (see publishedManifestOf). */
   private readonly publishedManifests = new Map<
      string,
      Promise<Record<string, unknown> | null>
   >();

   /** One version, archived or not: 400 for a malformed id, 404 for none. */
   async getVersion(
      packageName: string,
      rawVersion: unknown,
   ): Promise<Version> {
      const versionId = requiredVersionId(rawVersion);
      const row = await this.registry.getVersion(
         this.environmentId,
         packageName,
         versionId,
      );
      if (!row) throw versionNotFound(packageName, versionId);
      return row;
   }

   /**
    * Archive or unarchive a version. Archiving refuses the package's
    * `latest`, its last version in service, and a version a materialization
    * is building; then unloads it and hands its own tables to reclaim. Its
    * files stay. Unarchiving re-checks the tables its kept runs name in a
    * storage destination, then puts it back in service; it loads on its
    * next read. The state it is already in changes nothing.
    */
   async setArchived(
      packageName: string,
      rawVersion: unknown,
      archived: boolean,
   ): Promise<Version> {
      // An archive hands the version's tables to the reclaimer, which a
      // simulating server skips, so its debt would be orphaned.
      if (archived) refuseUnderSimulation("archiving a version");
      const versionId = requiredVersionId(rawVersion);
      // Looked up before the lock, so a request naming a version that does
      // not exist leaves no lock behind.
      await this.getVersion(packageName, versionId);
      const updated = await this.updateArchivedLocked(
         packageName,
         versionId,
         archived,
      );
      if (!archived) {
         // No query waits for its compile then. What stops it is in the version's status.
         await this.cache.get(packageName, versionId).catch((error: unknown) =>
            logger.warn("An unarchived version could not be loaded", {
               packageName,
               versionId,
               error,
            }),
         );
      }
      return updated;
   }

   /** {@link setArchived}'s write, under the version's lock. */
   private updateArchivedLocked(
      packageName: string,
      versionId: string,
      archived: boolean,
   ): Promise<Version> {
      const host = this.requireHost();
      return this.withVersionWrite(packageName, versionId, async () => {
         const current = await this.getVersion(packageName, versionId);
         if (current.archived === archived) {
            // An archived version is never served: if anything of it is
            // loaded, it goes, whatever let it in.
            if (archived) this.cache.evict(packageName, versionId);
            return current;
         }
         // A version being built is never archived: the archive would reclaim
         // the tables the run is writing. Refused whichever version it is; the
         // reason says why the archive cannot happen now.
         if (archived && host.isVersionBuilding?.(packageName, versionId)) {
            if ((await this.latestOf(packageName)) === versionId) {
               throw new PackageVersionError(
                  "VERSION_IS_LATEST",
                  `Version ${versionId} is the latest version of package ${packageName}; make another version latest before archiving it.`,
               );
            }
            throw new PackageVersionError(
               "VERSION_BUILDING",
               `A materialization of version ${versionId} of package ${packageName} is running, and archiving would reclaim the tables it is writing. Wait for it, or stop it.`,
            );
         }
         // Still archived while this runs, so nothing loads it meanwhile.
         if (!archived) await host.recheckUnarchived?.(packageName, versionId);
         const updated = await this.registry.setVersionArchived(
            this.environmentId,
            packageName,
            versionId,
            archived,
         );
         if (archived) {
            this.cache.evict(packageName, versionId);
            // Out of the scheduler's sweep, so its publisher.json is no longer
            // asked for; an unarchive reads it again.
            this.publishedManifests.delete(`${packageName}@${current.dirName}`);
            // The archive is committed; reclaiming its tables must not turn
            // that into a failure.
            try {
               host.onVersionArchived?.(packageName, versionId);
            } catch (error) {
               logger.warn("Could not start reclaiming an archived version", {
                  packageName,
                  versionId,
                  error,
               });
            }
         }
         // Only a real change: one already in that state returned above.
         logger.info(
            archived
               ? "Package version archived"
               : "Package version unarchived",
            { packageName, versionId },
         );
         return updated;
      });
   }

   /**
    * Delete a version for good: archiving takes it out of service, deleting
    * removes it. While other versions remain, the package's `latest` and its
    * last version in service (when archived ones remain) are refused. Under
    * the version's lock, so a publish of the same version id (which the
    * delete frees) waits for it, the version is unloaded and its row and its
    * folder go. Only then, in the background, are its running builds stopped
    * and the tables it alone owns reclaimed, as an archive reclaims them: a
    * refused delete has changed nothing. Deleting the package's only version
    * deletes the package, once no publish of another version of it is in
    * flight; `packageRemoved` says whether that happened now. Not a watched
    * package's: it is served from its source directory, so it stays, listed
    * and serving, with no versions.
    */
   async deleteVersion(
      packageName: string,
      rawVersion: unknown,
   ): Promise<{ version: Version; packageRemoved: boolean }> {
      // As an archive: the reclaimer would own what the version leaves.
      refuseUnderSimulation("deleting a version");
      const versionId = requiredVersionId(rawVersion);
      const host = this.requireHost();
      const store = this.requireStore();
      // Looked up before the lock, so a request naming a version that does
      // not exist leaves no lock behind.
      await this.getVersion(packageName, versionId);
      let packageGone = false;
      let purgeAttempted = false;
      const keepsPackage = await host.isWatchMounted(packageName);
      // The package's last version takes the package with it, so what the
      // package's auto-runs built (its `scope: package` tables among them,
      // whose run records go with the package's rows) is reclaimed first,
      // fail-closed, as a package delete does: under the package's lock,
      // then this version's, which a delete that finds it is the last must
      // hold. One that finds it is not takes no package lock.
      const deleteUnder = async (packageLocked: boolean) => {
         if (!packageLocked) {
            return this.withVersionWrite(packageName, versionId, () =>
               deleteLocked(false),
            );
         }
         await host.stopPackageRuns?.(packageName);
         return host.withPackageLock(packageName, () =>
            this.withVersionWrite(packageName, versionId, () =>
               deleteLocked(true),
            ),
         );
      };
      const deleteLocked = async (packageLocked: boolean) => {
         const current = await this.getVersion(packageName, versionId);
         // Refused here, before it is even unloaded, when it plainly must
         // be; the registry checks again in the transaction that deletes
         // the row.
         const all = await this.registry.listVersions(
            this.environmentId,
            packageName,
         );
         if (all.length <= 1 && !keepsPackage) {
            if (!packageLocked) throw new LastVersionUnlocked();
            await host.reclaimRemovedPackage?.(packageName);
         }
         if (all.length > 1) {
            refuseVersionDelete(
               packageName,
               versionId,
               !current.archived,
               (
                  await this.registry.getPackageByName(
                     this.environmentId,
                     packageName,
                  )
               )?.latestVersion ?? null,
               all.filter((v) => !v.archived).length,
            );
         }
         this.cache.evict(packageName, versionId);
         // A package's last version takes the package's rows with it in
         // the same transaction, unless a publish of it is in flight (it
         // places its folder in the package's, so the package goes once
         // the last of them finishes: removePackageIfEmpty). Asked inside
         // the transaction, right before the package's rows go, so a
         // publish that starts while the delete runs is seen.
         const purge = host.purgeWithPackageRow?.bind(host);
         const attempt = await this.deleteWithPurge(
            packageName,
            (within) =>
               this.registry.deleteVersion(
                  this.environmentId,
                  packageName,
                  versionId,
                  {
                     within,
                     allowed: () =>
                        !keepsPackage &&
                        (this.publishesInFlight.get(packageName) ?? 0) === 0,
                  },
               ),
            purge,
         );
         const result = attempt.result;
         packageGone = result.packageRemoved === true;
         purgeAttempted = attempt.purgeAttempted;
         // Again after the row: a load that read it before is overtaken by
         // this evict and released, and one that reads it now finds none.
         this.cache.evict(packageName, versionId);
         this.cache.forgetNotLoaded(packageName, versionId);
         this.restoreFailedAt.delete(
            `${packageName}@${versionId}@${current.contentHash}`,
         );
         this.publishedManifests.delete(`${packageName}@${current.dirName}`);
         if (this.latestSeen.get(packageName) === versionId) {
            this.latestSeen.delete(packageName);
         }
         // The whole package folder when the package's row went too, here
         // rather than in finishPackageRemoval, which comes after the locks
         // are released: a delete stopped in between must leave neither the
         // version's folder, which a boot can read as rows the store lost and
         // refuse (#2345), nor an empty package folder, which it reads as a
         // first publish that failed and publishes (#3092). Its own folder
         // only while a publish of another version may be placing its folder
         // beside it.
         try {
            await this.withFilesLock(packageName, current.versionId, () =>
               packageGone &&
               packageLocked &&
               (this.publishesInFlight.get(packageName) ?? 0) === 0
                  ? store.removePackage(packageName)
                  : store.remove(packageName, current.dirName),
            );
         } catch (error) {
            // The row is gone, so nothing serves the folder; startup
            // removes a version folder no row owns.
            logger.warn("Could not remove a deleted version's folder", {
               packageName,
               versionId,
               error,
            });
         }
         return result;
      };
      // Read first without a lock; a delete that finds otherwise under the
      // version's lock starts again under the package's.
      const lastFirst =
         !keepsPackage &&
         (await this.registry.listVersions(this.environmentId, packageName))
            .length <= 1;
      let deleted: Awaited<ReturnType<typeof deleteLocked>>;
      try {
         deleted = await deleteUnder(lastFirst);
      } catch (error) {
         if (!(error instanceof LastVersionUnlocked)) throw error;
         deleted = await deleteUnder(true);
      }
      // The delete is committed; stopping its builds and reclaiming its
      // tables must not turn it into a failure.
      try {
         host.onVersionDeleted?.(packageName, versionId);
      } catch (error) {
         logger.warn("Could not start reclaiming a deleted version", {
            packageName,
            versionId,
            error,
         });
      }
      const packageRemoved = packageGone
         ? await this.finishPackageRemoval(packageName, purgeAttempted)
         : deleted.wasLast && !keepsPackage
           ? await this.removePackageIfEmpty(packageName)
           : false;
      logger.info("Package version deleted", {
         packageName,
         versionId,
         packageRemoved,
      });
      return { version: deleted.version, packageRemoved };
   }

   /**
    * Delete a package whose last version was deleted: its rows, its folder
    * and what is held about it. Only once no publish of it is in flight,
    * since one already past its checks places its version's folder in the
    * package's folder and commits into the package's row; the last such
    * publish to finish calls this again. Under the package lock, which a
    * first versioned publish takes, and only if the package still has no
    * versions. Returns whether the package was deleted now.
    */
   private async removePackageIfEmpty(packageName: string): Promise<boolean> {
      if ((this.publishesInFlight.get(packageName) ?? 0) > 0) {
         this.packagesToRemove.add(packageName);
         return false;
      }
      this.packagesToRemove.delete(packageName);
      const host = this.requireHost();
      return host.withPackageLock(packageName, async () => {
         if ((this.publishesInFlight.get(packageName) ?? 0) > 0) {
            this.packagesToRemove.add(packageName);
            return false;
         }
         // The last version's delete emptied it. Before the row, as in
         // Environment.deletePackage.
         await this.requireStore().removeEmptyPackageFolder(packageName);
         const { result: removed, purgeAttempted } = await this.deleteWithPurge(
            packageName,
            (within) =>
               this.registry.deletePackageIfNoVersions(
                  this.environmentId,
                  packageName,
                  within,
               ),
            host.purgeWithPackageRow?.bind(host),
         );
         if (!removed) return false;
         return this.finishPackageRemoval(packageName, purgeAttempted, true);
      });
   }

   /**
    * Run a registry delete that removes a package's row, with the host's
    * purge on its transaction. A failure after the purge started rolls the
    * purge back with the delete, and the delete is repeated without it.
    * `purgeAttempted` is true only when nothing more is owed: the purge
    * committed with the delete, or it threw (the host counted the failure).
    * When something after it failed instead (a later statement, the COMMIT),
    * its rows are back, so it is false and the host cleans them up.
    */
   private async deleteWithPurge<T>(
      packageName: string,
      run: (within?: (tx: TransactionQueries) => Promise<void>) => Promise<T>,
      purge:
         | ((packageName: string, tx: TransactionQueries) => Promise<void>)
         | undefined,
   ): Promise<{ result: T; purgeAttempted: boolean }> {
      let ran = false;
      let failed = false;
      const within = purge
         ? async (tx: TransactionQueries): Promise<void> => {
              try {
                 await purge(packageName, tx);
                 ran = true;
              } catch (error) {
                 failed = true;
                 throw error;
              }
           }
         : undefined;
      try {
         return { result: await run(within), purgeAttempted: ran };
      } catch (error) {
         // The purge never started: the delete's own failure.
         if (!ran && !failed) throw error;
         return { result: await run(), purgeAttempted: failed };
      }
   }

   /**
    * What follows the commit that deleted a package's row: forget it, remove
    * its folder, tell the host. Under the package lock (`locked`: the caller
    * already holds it).
    */
   private async finishPackageRemoval(
      packageName: string,
      purgeAttempted: boolean,
      locked = false,
   ): Promise<boolean> {
      const host = this.requireHost();
      const store = this.requireStore();
      const finish = async (): Promise<boolean> => {
         // Re-checked under the lock: a publish that started after the
         // delete's transaction, or a first publish that took this lock
         // first and recreated the package, now owns the folder and the
         // registration. Leave both, as removePackageIfEmpty does.
         if ((this.publishesInFlight.get(packageName) ?? 0) > 0) {
            this.packagesToRemove.add(packageName);
            return false;
         }
         if (
            (await this.registry.listVersions(this.environmentId, packageName))
               .length > 0
         ) {
            return false;
         }
         this.forgetPackage(packageName);
         await store.removePackage(packageName);
         host.packageRemoved?.(packageName, purgeAttempted);
         return true;
      };
      return locked ? finish() : host.withPackageLock(packageName, finish);
   }

   /** Publishes of each package running now, past their first step. */
   private readonly publishesInFlight = new Map<string, number>();
   /** The same publishes by `package@version` (see publishingVersions). */
   private readonly versionsPublishing = new Map<
      string,
      { packageName: string; versionId: string; count: number; since: number }
   >();
   /** Packages whose last version was deleted while a publish of them ran. */
   private readonly packagesToRemove = new Set<string>();

   /**
    * Record that a host owns the version: a manifest it named bound, or a
    * run it instructed committed. Never cleared. Takes no lock (a bind
    * calls it holding the version's); a version with no row yet (one being
    * published) is marked by its publish's commit instead.
    */
   async markHostOwned(packageName: string, versionId: string): Promise<void> {
      await this.registry.markVersionHostOwned(
         this.environmentId,
         packageName,
         versionId,
      );
      await this.recordsWritten(packageName);
   }

   /**
    * Bind a version to a build manifest, or to none (null: serves live). The
    * binding is serving state, not content, so it is the one thing about a
    * published version that changes. An archived version is refused before
    * anything is written. Returns the version, loaded and bound.
    */
   async setManifest(
      packageName: string,
      rawVersion: unknown,
      manifestLocation: string | null,
      /** The version's input contract, where its host keeps it (docs/inputs.md, §2). */
      contract?: NamedContract,
      /** The version's binding record, with its generation (docs/inputs.md, §3, I16). */
      bindingRecord?: BindingRecord,
      /** The request's read of `manifestLocation`, when its URL carried a credential. */
      preread?: ManifestPreread,
   ): Promise<P> {
      refuseUnderSimulation("binding a version's manifest");
      const versionId = requiredVersionId(rawVersion);
      this.requireHost();
      // Looked up before the lock, so a request naming a version that does
      // not exist leaves no lock behind.
      const before = await this.getVersion(packageName, versionId);
      // One fetch of the manifest per request: a version not loaded binds
      // it as it loads, and a failed bind there reports no bound manifest,
      // so the refusing bind would read it again. The scope opens before
      // the lock, so what is fetched ahead of it is the bind's own fetch.
      return this.sharingManifestFetches(async () => {
         const key = versionKeyOf(packageName, versionId);
         if (this.requireHost().prepareVersion) {
            // So that a slow store holds up nobody who waits for the lock.
            if (manifestLocation !== null && preread === undefined) {
               this.requireHost().prefetchManifest?.(manifestLocation);
            }
            return this.bindOnRequest(packageName, versionId, () => ({
               manifestLocation,
               contract,
               bindingRecord,
               preread,
               needsManifest: manifestLocation !== null,
            }));
         }
         const writesBefore = this.versionWrites.get(key) ?? 0;
         // The copy loaded ahead of the lock, until it is handed to the
         // bind or released: whatever stops the bind before then (its wait
         // for the lock cancelled, the version gone) releases it here.
         // A request's signed read is armed only once its binding record
         // passes, under the lock (#2641): nothing is fetched or loaded
         // ahead of it then.
         let pending =
            preread === undefined
               ? await this.loadBeforeBind(
                    packageName,
                    before,
                    manifestLocation,
                    contract?.location,
                    bindingRecord,
                 )
               : undefined;
         try {
            return await this.withVersionWrite(
               packageName,
               versionId,
               async () => {
                  // Registered before the row is written and kept until the
                  // bind settles (and, on failure, the row is put back), so a
                  // reclaim in between always sees the previous manifest
                  // (pendingRebinds).
                  const current = await this.getVersion(packageName, versionId);
                  // Another write of the version settled while this one
                  // waited (a bind of a manifest rewritten in place, say):
                  // what was fetched and loaded ahead of the lock may be
                  // stale, so it is fetched and loaded again here, as before.
                  if ((this.versionWrites.get(key) ?? 0) !== writesBefore) {
                     if (manifestLocation !== null) {
                        this.requireHost().forgetPrefetchedManifest?.(
                           manifestLocation,
                        );
                     }
                     // A copy it cached ahead of the lock stays its own.
                     if (pending && !("cached" in pending)) {
                        if ("fresh" in pending) {
                           this.discardOffCache(packageName, pending);
                        }
                        pending = undefined;
                     }
                  }
                  this.pendingRebinds.set(key, current);
                  const preloaded = pending;
                  pending = undefined;
                  try {
                     return await this.setManifestLocked(
                        packageName,
                        versionId,
                        manifestLocation,
                        contract?.location,
                        bindingRecord,
                        preloaded,
                        preread,
                     );
                  } finally {
                     this.pendingRebinds.delete(key);
                  }
               },
            );
         } finally {
            if (pending && "fresh" in pending) {
               this.discardOffCache(packageName, pending);
            }
         }
      });
   }

   /**
    * The long part of a manifest bind, done before it takes the version's
    * lock (docs/design/server-domain.md §2.3, rule 3): fetch the manifest it
    * names, and load the version when it is not loaded, so neither runs
    * under the lock, where every other change to the version would wait on
    * it. What it loads is re-checked under the lock (setManifestLocked).
    *
    * A version loaded already: the manifest is only fetched. A version a
    * read is loading, or one whose bind carries a binding record (checked
    * on a copy under the manifest the version serves now, docs/inputs.md,
    * §3): it is loaded as a read would load it, into the cache, and the
    * bind binds that copy. Any other version not loaded: a copy is loaded
    * off the cache under the manifest the bind names, and served only once
    * the bind has written its row (`preloaded`). A bind naming a contract
    * location records it before its load, under the lock, and loads there.
    */
   private async loadBeforeBind(
      packageName: string,
      before: Version,
      manifestLocation: string | null,
      contractLocation: string | undefined,
      bindingRecord: BindingRecord | undefined,
   ): Promise<
      PreloadedCopy<P> | CaptureAsideFailed | CachedBeforeLock<P> | undefined
   > {
      const host = this.requireHost();
      const { versionId } = before;
      if (manifestLocation !== null) host.prefetchManifest?.(manifestLocation);
      if (contractLocation !== undefined) return undefined;
      const resident = this.cache.peek(packageName, versionId);
      if (resident !== undefined) {
         // A copy held to a contract this server captured, about to be bound
         // to a host's manifest naming no contract location: the bind serves
         // a copy loaded again, live, in its place (docs/inputs.md, §2). It
         // is loaded here, under the manifest the bind names, so the
         // capture is set aside without a load under the lock. A bind with a
         // binding record checks it on the copy served now first, so it
         // loads under the lock, after the check, as before.
         if (
            manifestLocation === null ||
            bindingRecord !== undefined ||
            host.holdsCapturedContract?.(resident) !== true
         ) {
            return undefined;
         }
         const generation = this.cache.generationOf(packageName, versionId);
         try {
            const fresh = await this.loadOffCache(
               packageName,
               versionId,
               manifestLocation,
            );
            return { fresh, generation, row: before };
         } catch (error) {
            // As a load under the lock that fails: the copy served is bound
            // in place, and serves until its next load.
            logger.warn(
               "A version bound to a host's manifest could not load again without the contract this server captured; the copy bound in place serves until its next load",
               { packageName, versionId, code: errorCodeOf(error) },
            );
            return { captureAsideFailed: true };
         }
      }
      if (
         bindingRecord !== undefined ||
         this.cache.isLoading(packageName, versionId)
      ) {
         try {
            return {
               cached: await this.loadOrRefuse(packageName, versionId),
            };
         } catch (error) {
            throw loadTimeoutOf(error) ?? error;
         }
      }
      // Read with the copy: an evict while it loads bumps it, and the copy
      // is then not served (replaceCopy).
      const generation = this.cache.generationOf(packageName, versionId);
      try {
         const fresh = await this.loadOffCache(
            packageName,
            versionId,
            manifestLocation,
         );
         return { fresh, generation, row: before };
      } catch (error) {
         // Why it is not loaded, as a load through the cache records it.
         this.cache.noteLoadFailed(packageName, versionId, error, generation);
         throw loadTimeoutOf(error) ?? error;
      }
   }

   /**
    * Gives a version that its host holds another contract, with the manifest that it
    * has once this holds its lock, which need not be readable now. `contentHash`: the
    * content that the caller read, for a version of another is refused.
    */
   async setContract(
      {
         packageName,
         versionId,
         contentHash,
      }: Pick<Version, "packageName" | "versionId" | "contentHash">,
      contract: NamedContract,
   ): Promise<void> {
      await this.sharingManifestFetches(() =>
         this.bindOnRequest(packageName, versionId, (current) => {
            if (current.contentHash !== contentHash) {
               throw new PackageVersionError(
                  "VERSION_CONFLICT",
                  `Version ${versionId} of package ${packageName} was published again while this request waited; send it again.`,
               );
            }
            return {
               manifestLocation: current.manifestPath,
               contract,
               bindingRecord: undefined,
               preread: undefined,
               needsManifest: false,
            };
         }),
      );
   }

   /** {@link bindPrepared} for a request: `to` is asked under the version's lock. */
   private bindOnRequest(
      packageName: string,
      versionId: string,
      to: (current: Version) => Parameters<typeof this.bindPrepared>[1],
   ): Promise<P> {
      const key = versionKeyOf(packageName, versionId);
      return this.withVersionWrite(packageName, versionId, async () => {
         const current = await this.getVersion(packageName, versionId);
         const named = to(current);
         this.pendingRebinds.set(key, current);
         try {
            const { loaded } = await withPackageLoadDeadline(
               packageName,
               () => this.bindPrepared(current, named),
               { startedAt: performance.now() },
            );
            return loaded;
         } catch (error) {
            throw loadTimeoutOf(error) ?? error;
         } finally {
            this.pendingRebinds.delete(key);
         }
      });
   }

   /**
    * Binds `current` to what a host names and serves the copy, for a host that holds
    * its versions. Nothing changes when it throws. Call it under the version's lock.
    */
   private async bindPrepared(
      current: Version,
      {
         manifestLocation,
         contract,
         bindingRecord,
         preread,
         needsManifest,
         ofPackage,
      }: {
         manifestLocation: string | null;
         contract: NamedContract | undefined;
         bindingRecord: BindingRecord | undefined;
         preread: ManifestPreread | undefined;
         needsManifest: boolean;
         /** What else the request writes, all of it with the bind or nothing. */
         ofPackage?: Pick<
            VersionBindWrite,
            "packageDescription" | "isLatestIfNone"
         >;
      },
   ): Promise<{ loaded: P; version: Version; promoted: boolean }> {
      const host = this.requireHost();
      const { packageName, versionId, contentHash } = current;
      if (current.archived) throw versionArchived(packageName, versionId);
      const row = await this.restoreIfMissing(current);
      const prepared = await this.sharingManifestFetches(
         () =>
            host.prepareVersion!(
               { ...row, manifestPath: manifestLocation },
               {
                  ...(contract && {
                     publish: { contract, accepted: true },
                  }),
                  needsManifest,
               },
            ),
         preread,
      );
      const { loaded } = prepared;
      let bound: Awaited<ReturnType<VersionRegistry["bindVersion"]>>;
      let isPassedOver = false;
      try {
         isPassedOver =
            bindingRecord !== undefined &&
            contract === undefined &&
            (isHostOwner(rowOwner(current)) || current.manifestPath !== null) &&
            (await host.isContractNamed?.(current)) === false;
         // One that is refused binds nothing.
         if (bindingRecord && !isPassedOver) {
            host.checkBindingRecord?.(
               packageName,
               versionId,
               loaded,
               bindingRecord,
            );
         }
         commitLoad();
         bound = await this.registry
            .bindVersion(
               this.environmentId,
               packageName,
               versionId,
               contentHash,
               {
                  ...prepared.commit,
                  manifestPath: manifestLocation,
                  hostOwned: prepared.manifestRead,
                  ...ofPackage,
               },
            )
            .catch((error: unknown) => {
               throw (
                  (prepared.manifestRead &&
                     host.hostMarkFailure?.(packageName, versionId, error)) ||
                  error
               );
            });
         if (!bound) {
            const now = await this.getVersion(packageName, versionId);
            if (now.archived) throw versionArchived(packageName, versionId);
            throw new PackageVersionError(
               "VERSION_CONFLICT",
               `Version ${versionId} of package ${packageName} changed while it was bound; send the bind again.`,
            );
         }
      } catch (error) {
         prepared.drop();
         host.releaseVersion(packageName, versionId, loaded);
         throw error;
      }
      // Before it answers anything: a record refuses some of its sources.
      if (bindingRecord) {
         host.applyBindingRecord?.(
            packageName,
            versionId,
            loaded,
            bindingRecord,
            isPassedOver,
         );
      }
      if (!(await prepared.hold(bound.version))) {
         host.releaseVersion(packageName, versionId, loaded);
         throw notBoundNow(packageName, versionId);
      }
      const { previous } = this.cache.replaceIfGeneration(
         packageName,
         versionId,
         loaded,
         this.cache.generationOf(packageName, versionId),
      )!;
      if (previous !== undefined) {
         host.releaseVersion(packageName, versionId, previous);
      }
      this.reportLoaded(packageName, versionId, loaded);
      return { loaded, ...bound };
   }

   /** A copy {@link loadBeforeBind} loaded that will not serve: released. */
   private discardOffCache(
      packageName: string,
      preloaded: PreloadedCopy<P>,
   ): void {
      const host = this.requireHost();
      const { versionId } = preloaded.row;
      host.releaseVersion(packageName, versionId, preloaded.fresh);
   }

   /**
    * {@link setManifest}, holding the version's write lock. `preloaded` is a
    * copy loaded before the lock under the manifest the bind names: served
    * in place of whatever is cached once the row is written, if the version
    * is still the one it loaded. A version deleted and published again
    * meanwhile is loaded again here, under the lock, as before.
    */
   private async setManifestLocked(
      packageName: string,
      versionId: string,
      manifestLocation: string | null,
      contractLocation: string | undefined,
      bindingRecord: BindingRecord | undefined,
      before?: PreloadedCopy<P> | CaptureAsideFailed | CachedBeforeLock<P>,
      /** The request's read of `manifestLocation`, when its URL carried a credential. */
      preread?: ManifestPreread,
   ): Promise<P> {
      const host = this.requireHost();
      // A load setting a capture aside that failed before the lock is not
      // tried again under it: the copy served is bound in place.
      const captureAsideFailed =
         before !== undefined && "captureAsideFailed" in before;
      const preloaded =
         before !== undefined && "fresh" in before ? before : undefined;
      // A copy the bind loaded into the cache ahead of the lock (a read's
      // load it joined, or its own for a binding record): this request's
      // load, as one under the lock was, so a failed bind binds it to what
      // the row names again.
      const cachedBefore =
         before !== undefined && "cached" in before ? before.cached : undefined;
      let current: Version;
      try {
         current = await this.getVersion(packageName, versionId);
         if (current.archived) {
            throw versionArchived(packageName, versionId);
         }
      } catch (error) {
         if (preloaded) this.discardOffCache(packageName, preloaded);
         throw error;
      }
      // The copy loaded before the lock serves only if the version is still
      // the one it loaded; otherwise it is released, and loaded again below.
      let usable = preloaded;
      if (
         usable !== undefined &&
         (usable.row.contentHash !== current.contentHash ||
            usable.row.createdAt.getTime() !== current.createdAt.getTime())
      ) {
         this.discardOffCache(packageName, usable);
         usable = undefined;
      }
      // Read and recorded before anything is bound: a location holding no
      // contract is refused and binds nothing, and the bind's load (a
      // version not loaded yet) reads the new location, not the old. A bind
      // that then fails puts the previous location back with the manifest.
      const recorded =
         contractLocation && host.recordContractLocation
            ? await host.recordContractLocation(
                 packageName,
                 current,
                 contractLocation,
              )
            : undefined;
      const restoreContractLocation = recorded?.restore;
      const resident = this.cache.peek(packageName, versionId);
      // Why it is not loaded before this bind: a load against a proposed
      // contract location that is then rolled back says nothing about the
      // version, so the rollback puts this back.
      const causeBefore = this.cache.notLoadedCause(packageName, versionId);
      // Read with the copy: a delete, an archive or a memory unload while
      // the bind loads a copy in its place bumps it (replaceCopy).
      const generation =
         usable?.generation ?? this.cache.generationOf(packageName, versionId);
      // A copy loaded already compiled against the contract location it
      // loaded with. Naming another, it adopts that one in place when the
      // contract there equals its own; otherwise it must load again, which
      // this bind does below, so the version is never left unloaded.
      const otherLocation =
         resident !== undefined &&
         contractLocation !== undefined &&
         host.loadedContractLocationOf?.(resident) !== contractLocation;
      const adopt =
         otherLocation &&
         host.adoptContractLocation !== undefined &&
         recorded !== undefined &&
         recorded.sameContract(resident);
      const reload = otherLocation && !adopt;
      let loaded = resident;
      // The copy this bind loads in place of `resident`, until it is served.
      let fresh: P | undefined = usable?.fresh;
      if (fresh !== undefined) loaded = fresh;
      // `resident` left the cache before the bind reached it (a memory
      // unload): the bind binds the copy cached now, which it may have
      // loaded itself.
      let residentLeft = false;
      // Whether the manifest row has been written: a failure before it
      // (the binding record's check) leaves the copy loaded under the
      // manifest the version serves now as it is.
      let written = false;
      try {
         // Not loaded: a load already running may have read the contract
         // location before this bind's, so it is overtaken, and every load
         // below (the record's check, the bind's own) reads the new one.
         if (
            resident === undefined &&
            contractLocation !== undefined &&
            usable === undefined
         ) {
            this.cache.evict(packageName, versionId);
         }
         // A copy loaded under another contract location loads again, off
         // the cache, while it serves on. Loaded before the binding record's
         // check, under the manifest it serves now and the contract location
         // just recorded, so the record is checked against the contract the
         // bind will serve, not the one it replaces; the new manifest is
         // bound to it below.
         if (reload) {
            fresh = await this.loadOffCache(packageName, versionId);
            loaded = fresh;
         }
         // A binding record the bind would refuse binds nothing: checked
         // against the version's contract, on a copy loaded under the
         // manifest it serves now, before the new one is written, so no
         // read reaches the proposed manifest (docs/inputs.md, §3).
         if (bindingRecord && host.checkBindingRecord) {
            loaded ??= await this.loadOrRefuse(packageName, versionId);
            host.checkBindingRecord(
               packageName,
               versionId,
               loaded,
               bindingRecord,
            );
         }
         written = true;
         // Armed only from here: the loads above checked the record against the copy
         // served now, and a refused record binds nothing.
         return await this.sharingManifestFetches(
            async () => {
               await this.registry.setVersionManifestPath(
                  this.environmentId,
                  packageName,
                  versionId,
                  manifestLocation,
               );
               // Not loaded: load it (through memory admission, like any load).
               // A load already running read the row before this write and binds
               // the previous manifest, so it is brought up to the row after; one
               // that may have read the contract location before this bind's was
               // overtaken above, so this load reads the new one.
               //
               // One that had to load again did so above, under the manifest it
               // serves now; it binds the new one below.
               loaded ??= await this.loadOrRefuse(packageName, versionId);
               // A memory unload may have released `resident` since it was read:
               // never bind a released copy.
               if (fresh === undefined && resident !== undefined) {
                  const now = this.cache.peek(packageName, versionId);
                  if (now !== resident) {
                     residentLeft = true;
                     loaded =
                        now ??
                        (await this.loadOrRefuse(packageName, versionId));
                  }
               }
               // The bind's binding record (docs/inputs.md, §3, I16), applied
               // before the manifest binds: one naming a handle the version does
               // not read is refused with nothing bound. Its flags stand if the
               // bind then fails, as a push's would. A copy this bind loads in
               // place of another is only checked here: the record applies once it
               // serves, so a bind that fails first leaves the copy served, its
               // verdicts and the applied generation as they were.
               if (bindingRecord) {
                  if (fresh !== undefined) {
                     host.checkBindingRecord?.(
                        packageName,
                        versionId,
                        fresh,
                        bindingRecord,
                     );
                  } else {
                     host.applyBindingRecord?.(
                        packageName,
                        versionId,
                        loaded,
                        bindingRecord,
                     );
                  }
               }
               if (
                  (resident !== undefined && fresh === undefined) ||
                  !host.boundManifestOf ||
                  host.boundManifestOf(loaded) !== manifestLocation ||
                  // Its recorded URI has lost the signature, so it says nothing of the bytes bound.
                  preread !== undefined
               ) {
                  // A manifest that does not bind is refused, not served live.
                  await host.bindVersionManifest(loaded, manifestLocation, {
                     refuseOnFailure: true,
                  });
               } else if (manifestLocation !== null && host.adoptBoundVersion) {
                  // Bound as it loaded (this bind's own load, before the lock
                  // or under it), which marks leniently: the bind adopts the
                  // version strictly, as one that binds here does, so a store
                  // that cannot record it refuses the bind.
                  await host.adoptBoundVersion(loaded);
               }
               if (fresh !== undefined) {
                  const served = fresh;
                  await this.replaceCopy(
                     packageName,
                     versionId,
                     served,
                     generation,
                     current,
                     // The bind's copy is the one the row now names: it serves
                     // even after a memory unload overtook its load.
                     { afterUnload: "serve" },
                  );
                  fresh = undefined;
                  if (bindingRecord) {
                     host.applyBindingRecord?.(
                        packageName,
                        versionId,
                        served,
                        bindingRecord,
                     );
                  }
               } else if (adopt && !residentLeft && resident !== undefined) {
                  host.adoptContractLocation?.(resident, contractLocation);
               }
               // A copy held to a contract this server captured, now bound to a
               // host's manifest naming no contract location: the version is the
               // host's from here, and a host's version is never held to a
               // capture (docs/inputs.md, §2). It loads again, live, and serves in
               // its place, so the capture is set aside now, not on its next load.
               if (
                  contractLocation === undefined &&
                  manifestLocation !== null &&
                  !captureAsideFailed &&
                  host.holdsCapturedContract?.(loaded) === true
               ) {
                  loaded = await this.loadSettingCaptureAside(
                     packageName,
                     versionId,
                     loaded,
                     current,
                  );
               }
               return loaded;
            },
            preread ??
               (manifestLocation ? { location: manifestLocation } : undefined),
         );
      } catch (error) {
         // The store could not record that the host owns the version: a
         // copy this bind loaded carries the host's mark its load's bind
         // gave it, which no rebind takes back, so it is never kept.
         const hostMarkFailed = host.isHostMarkFailure?.(error) === true;
         // A copy this bind loaded that never served is released; the copy
         // loaded before serves on, as it was.
         // A copy loaded before the lock, for a version nothing else has
         // loaded since, is cached as a cold bind's own load was: it is
         // bound to what the row names again below, rather than left for
         // the next read to load under a manifest this bind was refused.
         if (fresh !== undefined) {
            const keep =
               !hostMarkFailed &&
               usable !== undefined &&
               written &&
               this.cache.peek(packageName, versionId) === undefined &&
               this.cache.replaceIfGeneration(
                  packageName,
                  versionId,
                  fresh,
                  generation,
               ) !== undefined;
            if (keep) {
               this.reportLoaded(packageName, versionId, fresh);
            } else {
               host.releaseVersion(packageName, versionId, fresh);
               // Loaded before the lock and never served: nothing cached is
               // this bind's to put back.
               if (usable !== undefined && loaded === fresh) loaded = undefined;
            }
         }
         // Nothing was bound: the row goes back, so it never names a
         // binding the version does not serve.
         await this.registry
            .setVersionManifestPath(
               this.environmentId,
               packageName,
               versionId,
               current.manifestPath,
            )
            .catch((restoreError) =>
               logger.error(
                  "Could not restore a version's manifest after its bind failed",
                  { packageName, versionId, error: restoreError },
               ),
            );
         await restoreContractLocation?.().catch((restoreError) =>
            logger.error(
               "Could not restore a version's contract location after its bind failed",
               { packageName, versionId, error: restoreError },
            ),
         );
         if (restoreContractLocation && resident === undefined && !loaded) {
            this.forgetLoadOfRestoredContract(packageName, versionId);
         }
         // A copy this request loaded bound the row's new manifest as it
         // loaded. It is cached, and other requests may hold it already (one
         // that joined the load, or read it since), so it is not evicted
         // from under their queries: it is bound, in place, to what the row
         // names again, as a load of that row binds it.
         //
         // Unless this request also named a contract location: that copy
         // compiled against the location just put back, so it leaves the
         // cache (its connections drain before release) and the next read
         // loads against the restored one (docs/inputs.md, decided
         // 2026-12-12).
         // Or the store refused the host's mark: that copy carries the mark
         // its load gave it, so it leaves the cache and the next read loads
         // the version standalone, as the row says.
         // Or `resident` is no longer the copy cached: a memory unload let
         // a read load the version, after this bind's writes, against what
         // it proposed. That copy, or its load in flight, is treated as this
         // request's own.
         const loadedHere =
            resident === undefined ||
            residentLeft ||
            (cachedBefore !== undefined && resident === cachedBefore) ||
            this.cache.peek(packageName, versionId) !== resident;
         const evictLoadedHere =
            loadedHere &&
            loaded !== undefined &&
            (restoreContractLocation !== undefined || hostMarkFailed);
         if (evictLoadedHere) this.cache.evict(packageName, versionId);
         if (restoreContractLocation !== undefined) {
            this.cache.restoreNotLoaded(packageName, versionId, causeBefore);
         }
         if (
            !evictLoadedHere &&
            written &&
            loadedHere &&
            loaded !== undefined
         ) {
            await host
               .bindVersionManifest(loaded, current.manifestPath, {
                  withoutFetch: true,
               })
               .catch((rebindError) =>
                  logger.error(
                     "Could not rebind a version after its manifest was refused",
                     { packageName, versionId, error: rebindError },
                  ),
               );
         }
         // A load within the bind (its copy's, or a recompile the manifest
         // needed) that ran out of time answers as a load does: 504, now
         // that everything it changed is put back.
         throw loadTimeoutOf(error) ?? error;
      }
   }

   /**
    * Load `bound`'s version again, off the cache, and serve the new copy in
    * its place: a manifest bind's copy that still serves the contract this
    * server captured, which the new copy's load sets aside. Never throws: a
    * load that fails (admission refused it, a model no longer compiles, a
    * delete or an unload overtook it) leaves `bound` serving, bound in
    * place, as a bind did before, until its next load. Called holding the
    * version's lock.
    */
   private async loadSettingCaptureAside(
      packageName: string,
      versionId: string,
      bound: P,
      expected: Version,
   ): Promise<P> {
      const host = this.requireHost();
      const generation = this.cache.generationOf(packageName, versionId);
      let fresh: P | undefined;
      try {
         fresh = await this.loadOffCache(packageName, versionId);
         await this.replaceCopy(
            packageName,
            versionId,
            fresh,
            generation,
            expected,
            { afterUnload: "refuse" },
         );
         return fresh;
      } catch (error) {
         if (fresh !== undefined) {
            host.releaseVersion(packageName, versionId, fresh);
         }
         logger.warn(
            "A version bound to a host's manifest could not load again without the contract this server captured; the copy bound in place serves until its next load",
            { packageName, versionId, code: errorCodeOf(error) },
         );
         return bound;
      }
   }

   /**
    * A request that recorded a contract location stopped (its client left, or
    * its deadline passed) while the version's shared load, started for it,
    * ran on with that location. The location was put back, so that load's
    * result is not cached: it is evicted, and the next read loads the
    * version against the restored location. A waiter on the overtaken load
    * retries (VersionEvictedDuringLoadError).
    */
   private forgetLoadOfRestoredContract(
      packageName: string,
      versionId: string,
   ): void {
      this.cache.evict(packageName, versionId);
   }

   /**
    * {@link loadFromRegistry} as one package load, under a deadline of its
    * own from its start, as a load through the cache is (VersionCache.get):
    * a bind's copy loaded off the cache, whose waits, compile and binds the
    * deadline bounds together. A copy produced though the deadline then
    * refused it (it passed during the binds after the compile) is released:
    * nothing serves it.
    */
   private async loadOffCache(
      packageName: string,
      versionId: string,
      /** The manifest to load under, in place of the row's. */
      manifestPath?: string | null,
   ): Promise<P> {
      let produced: { value: P } | undefined;
      try {
         return await withPackageLoadDeadline(
            packageName,
            async () => {
               const loaded = await this.loadFromRegistry(
                  packageName,
                  versionId,
                  manifestPath,
               );
               produced = { value: loaded };
               return loaded;
            },
            { startedAt: performance.now() },
         );
      } catch (error) {
         if (produced) {
            // Never served.
            const host = this.requireHost();
            host.releaseVersion(packageName, versionId, produced.value);
         }
         throw error;
      }
   }

   /** Run `fn` with one fetch per build manifest (VersionHost.shareManifestFetches). */
   private sharingManifestFetches<T>(
      fn: () => Promise<T>,
      preread?: ManifestPreread,
   ): Promise<T> {
      return this.host?.shareManifestFetches
         ? this.host.shareManifestFetches(fn, preread)
         : fn();
   }

   /**
    * Load a version for a lifecycle change. A load an archive or a delete
    * overtook, whether it finished or failed, answers what that change means
    * (410, 404) rather than a 500.
    */
   private async loadOrRefuse(
      packageName: string,
      versionId: string,
   ): Promise<P> {
      for (let attempt = 0; ; attempt++) {
         try {
            return await this.cache.get(packageName, versionId);
         } catch (error) {
            if (
               !(error instanceof VersionEvictedDuringLoadError) &&
               !(await this.removedDuringLoad(packageName, versionId))
            ) {
               throw error;
            }
            const row = await this.getVersion(packageName, versionId);
            if (row.archived) {
               throw versionArchived(packageName, versionId);
            }
            if (attempt >= 2) throw error;
         }
      }
   }

   /**
    * Make a version the package's `latest`: the one every request with no
    * version is served. It must exist and be in service, and it is loaded
    * first, so a version that cannot load never becomes `latest`.
    */
   async setLatest(packageName: string, rawVersion: unknown): Promise<Version> {
      const versionId = requiredVersionId(rawVersion);
      const target = await this.getVersion(packageName, versionId);
      if (target.archived) {
         throw versionArchived(packageName, versionId);
      }
      // Loaded before the package's lock: a compile there would hold up
      // every other change to the package.
      await this.loadOrRefuse(packageName, versionId);
      // The move holds the package's lock, as a versioned package's PATCH
      // does, so this move never lands while the PATCH runs. (A publish that
      // promotes its version to `latest` holds only that version's lock.)
      return this.requireHost().withPackageLock(packageName, async () => {
         let moved: boolean;
         try {
            moved = await this.registry.setLatestVersion(
               this.environmentId,
               packageName,
               versionId,
            );
         } finally {
            await this.recordsWritten(packageName);
         }
         if (moved) {
            logger.info("Package latest moved", { packageName, versionId });
            this.latestSeen.set(packageName, versionId);
            this.noteLatestWritten(packageName, versionId);
            await this.requireHost().latestMoved?.(packageName, versionId);
            // The copy that serves now: one a re-check swapped in while this
            // waited for the lock, not the one loaded before it; none when it
            // was unloaded meanwhile (its next load reports it).
            const serving = this.cache.peek(packageName, versionId);
            if (serving !== undefined) {
               this.requireHost().onVersionLoaded?.(packageName, serving, true);
            }
         }
         return this.getVersion(packageName, versionId);
      });
   }

   /**
    * Run `fn` holding one version's lock, on its slot in the package's node
    * (SD-Q14). A slot is keyed by the folded package name and the version's
    * spelling key, so two versions that are one version written two ways
    * (`1.0.0-RC1` and `1.0.0-rc1`, which would share a folder on a
    * case-insensitive filesystem; `01.0.0` and `1.0.0`) never run side by
    * side.
    */
   async withVersionLock<T>(
      packageName: string,
      versionId: string,
      fn: () => Promise<T>,
   ): Promise<T> {
      // Inside a package load (a publish), the wait ends when it is cancelled.
      return runExclusiveUnlessAborted(
         await this.requireHost().versionSlotLock(
            packageName,
            versionId,
            "versionSlot",
         ),
         "waiting for the version's lock",
         fn,
      );
   }

   /**
    * Run `fn`, which writes one version or what it serves (a run's commit,
    * a rebind), holding the version's lock, and count it as a write of the
    * version once it settles: a manifest bind waiting on the lock then
    * fetches and loads again rather than install what it fetched before.
    */
   async withVersionLockForWrite<T>(
      packageName: string,
      versionId: string,
      fn: () => Promise<T>,
   ): Promise<T> {
      return this.withVersionLock(packageName, versionId, async () => {
         try {
            return await fn();
         } finally {
            this.noteVersionWritten(packageName, versionId);
         }
      });
   }

   /** Count a write of the version (see `versionWrites`). */
   private noteVersionWritten(packageName: string, versionId: string): void {
      const key = versionKeyOf(packageName, versionId);
      this.versionWrites.set(key, (this.versionWrites.get(key) ?? 0) + 1);
   }

   /**
    * Run `fn`, which writes one version's rows, holding the version's lock.
    * The package's kept records are forgotten once it settles, whether it
    * wrote everything or failed partway, and before the lock is let go: what
    * waits on the lock to re-check the version (a run of it, say) reads what
    * `fn` wrote.
    */
   private async withVersionWrite<T>(
      packageName: string,
      versionId: string,
      fn: () => Promise<T>,
   ): Promise<T> {
      return this.withVersionLock(packageName, versionId, async () => {
         try {
            return await fn();
         } finally {
            this.noteVersionWritten(packageName, versionId);
            await this.recordsWritten(packageName);
         }
      });
   }

   /**
    * Run `fn` holding the lock on one version's folder: every placement,
    * removal and restore of it, so two of them never rename into the same
    * target.
    */
   private async withFilesLock<T>(
      packageName: string,
      versionId: string,
      fn: () => Promise<T>,
   ): Promise<T> {
      // The slot's folder lock: a version's folder is its id with `+` as `_`
      // (versionDirName), one folder per slot.
      return runExclusiveUnlessAborted(
         await this.requireHost().versionSlotLock(
            packageName,
            versionId,
            "versionSlotFiles",
         ),
         "waiting for the version's files",
         fn,
      );
   }

   /**
    * Load a version again beside the copy served (a re-check of its
    * inputs), and serve the new copy in its place only once it has loaded:
    * the copy served serves on while it loads, and if the load fails.
    * `retire` takes the copy replaced (the host releases it, or holds it for
    * a build still running on it). Call it holding the version's lock.
    */
   async reloadBeside(
      packageName: string,
      versionId: string,
      retire: (previous: P) => void,
   ): Promise<P> {
      // Read with the copy: an unload while the new one loads bumps it.
      const generation = this.cache.generationOf(packageName, versionId);
      const expected = await this.getVersion(packageName, versionId);
      // One package load under its own deadline: a copy produced past it
      // is released, and the copy served serves on.
      const fresh = await this.loadOffCache(packageName, versionId);
      try {
         await this.replaceCopy(
            packageName,
            versionId,
            fresh,
            generation,
            expected,
            { afterUnload: "refuse", retire },
         );
      } catch (error) {
         const host = this.requireHost();
         host.releaseVersion(packageName, versionId, fresh);
         throw error;
      }
      return fresh;
   }

   /**
    * Serve `fresh`, loaded off the cache, in place of the copy cached now,
    * which `retire` takes (by default released: its connections drain as an
    * eviction's do). A load in flight for the version is overtaken, as by
    * an evict.
    *
    * Only if nothing took the version out of the cache since `generation`
    * was read; otherwise, unless `afterUnload` says to serve it, this throws
    * and the caller releases `fresh`. A delete or an archive did: 404, 410.
    * A version published again since: 409. A memory unload did, with the row
    * still the one loaded: under `afterUnload: "serve"` (a bind, whose copy
    * the row now names) `fresh` serves; under `"refuse"` (a re-check) 503,
    * and the version stays unloaded, so a copy loaded beside another never
    * undoes the unload the memory governor made.
    */
   private async replaceCopy(
      packageName: string,
      versionId: string,
      fresh: P,
      generation: number,
      expected: Version,
      options: {
         afterUnload: "serve" | "refuse";
         retire?: (previous: P) => void;
      },
   ): Promise<void> {
      const retire =
         options.retire ??
         ((previous: P) =>
            this.requireHost().releaseVersion(
               packageName,
               versionId,
               previous,
            ));
      let swap = this.cache.replaceIfGeneration(
         packageName,
         versionId,
         fresh,
         generation,
      );
      if (swap === undefined) {
         const now = this.cache.generationOf(packageName, versionId);
         const row = await this.registry.getVersion(
            this.environmentId,
            packageName,
            versionId,
         );
         if (!row) throw versionNotFound(packageName, versionId);
         if (row.archived) throw versionArchived(packageName, versionId);
         const sameRow =
            row.contentHash === expected.contentHash &&
            row.createdAt.getTime() === expected.createdAt.getTime();
         if (sameRow && options.afterUnload === "refuse") {
            throw new PackageAdmissionRefusedError(
               `Version ${versionId} of package ${packageName} was unloaded while it was loaded again; its next request loads it.`,
            );
         }
         if (sameRow) {
            swap = this.cache.replaceIfGeneration(
               packageName,
               versionId,
               fresh,
               now,
            );
         }
         if (swap === undefined) {
            throw new PackageVersionError(
               "VERSION_CONFLICT",
               options.afterUnload === "serve"
                  ? `Version ${versionId} of package ${packageName} changed while the bind loaded it; send the bind again.`
                  : `Version ${versionId} of package ${packageName} changed while it was loaded again; try again.`,
            );
         }
      }
      this.noteVersionWritten(packageName, versionId);
      if (swap.previous !== undefined) retire(swap.previous);
      this.reportLoaded(packageName, versionId, fresh);
   }

   /**
    * Load a registered version for the cache, restoring a missing tree;
    * under `manifestPath` in place of the row's, for a copy a bind loads
    * before it writes the row.
    */
   private async loadFromRegistry(
      packageName: string,
      versionId: string,
      manifestPath?: string | null,
   ): Promise<P> {
      const host = this.requireHost();
      const store = this.requireStore();
      const row = await this.registry.getVersion(
         this.environmentId,
         packageName,
         versionId,
      );
      if (!row) throw versionNotFound(packageName, versionId);
      // An archived version is never loaded, whatever a caller checked before.
      if (row.archived) {
         throw versionArchived(packageName, versionId);
      }
      host.admit(packageName, "load a package version");
      // The row the restore placed the folder for: the one re-read under the
      // folder's lock, if the version was published again meanwhile.
      const placed = await this.restoreIfMissing(row);
      // A registered version was accepted when it was published; the cache
      // loads it only when no copy of it is loaded.
      return host.loadVersion(
         packageName,
         store.versionPath(packageName, placed.dirName),
         manifestPath === undefined ? placed : { ...placed, manifestPath },
         manifestPath === undefined
            ? { accepted: true }
            : { accepted: true, aheadOfBind: true },
      );
   }

   /** Where a registered version's folder is, whether it is there or not. */
   folderPath({ packageName, dirName }: Version): string {
      return this.requireStore().versionPath(packageName, dirName);
   }

   /** Where the files of `version` are: fetched again first when they are gone. */
   async folderOf(version: Version): Promise<string> {
      const { packageName, dirName } = await this.restoreIfMissing(version);
      return this.requireStore().versionPath(packageName, dirName);
   }

   /**
    * Put a registered version's missing folder back from where it was
    * published, kept only when it hashes to the published hash. A fetch or a
    * placement that failed is remembered for a while, so reads that keep touching the version
    * do not fetch the location again each time. A location that answered with
    * other content is recorded on the version (`restore_status`), and never
    * fetched again until the version is placed again: fetching it would only
    * find the same content.
    *
    * The fetch runs holding no lock (docs/design/server-domain.md §2.3, rule
    * 3): only the placement takes the folder's lock, and re-checks there
    * that the version still wants what was fetched. Deleted meanwhile: the
    * fetch is discarded and the version is not found. Placed meanwhile (a
    * publish of it, or another restore): the fetch is discarded and the
    * folder there is used. Published again with other content: the fetch is
    * discarded and the new row's folder fetched instead, once. Answers the
    * row the folder now belongs to.
    */
   private async restoreIfMissing(first: Version): Promise<Version> {
      const store = this.requireStore();
      const host = this.requireHost();
      let row = first;
      for (let attempt = 0; ; attempt++) {
         const { packageName, versionId, dirName } = row;
         if (await store.isPlaced(packageName, dirName)) {
            // Placed again (a publish of the same content): it can serve, and
            // a later loss may be fetched again.
            if (row.restoreStatus) {
               await this.registry.setVersionRestoreStatus(
                  this.environmentId,
                  packageName,
                  versionId,
                  null,
               );
            }
            return row;
         }
         const mismatch = new VersionFilesMissingError(
            `The files of version ${versionId} of package ${packageName} are missing, and the location it was published from no longer holds what was published, so it is not fetched again. Publish the version again from its original content to serve it.`,
         );
         if (row.restoreStatus === "hash_mismatch") throw mismatch;
         const failureKey = `${packageName}@${versionId}@${row.contentHash}`;
         const failedAt = this.restoreFailedAt.get(failureKey);
         const missing = new VersionFilesMissingError(
            `The files of version ${versionId} of package ${packageName} are missing and could not be fetched again from where it was published.`,
            true,
         );
         if (
            failedAt !== undefined &&
            Date.now() - failedAt < RESTORE_RETRY_AFTER_MS
         ) {
            throw missing;
         }
         // The recorded location lost its query, which held the signature, so
         // an unsigned fetch of it would be refused: the restore refuses
         // instead (#2641).
         if (
            row.sourceLocation !== null &&
            isHttpsArchiveURL(row.sourceLocation)
         ) {
            throw new VersionFilesMissingError(
               `The files of version ${versionId} of package ${packageName} are missing, and it was installed from an https URL: publish it again.`,
            );
         }
         const fetched =
            row.sourceLocation === null
               ? "failed"
               : await store.fetchForRestore(
                    packageName,
                    row,
                    host.downloaderFor(packageName, row.sourceLocation),
                 );
         if (fetched === "mismatch") {
            // Backed off in memory too: a status write that fails must not
            // turn every read into a download, or the mismatch into the
            // store's error.
            this.restoreFailedAt.set(failureKey, Date.now());
            await this.registry
               .setVersionRestoreStatus(
                  this.environmentId,
                  packageName,
                  versionId,
                  "hash_mismatch",
               )
               .catch((error) =>
                  logger.warn(
                     "Could not record that a missing version's location no longer holds it; it is not fetched again for a minute",
                     { packageName, versionId, error },
                  ),
               );
            throw mismatch;
         }
         if (fetched === "failed") {
            this.restoreFailedAt.set(failureKey, Date.now());
            throw missing;
         }
         this.restoreFailedAt.delete(failureKey);
         const outcome = await this.withFilesLock(
            packageName,
            versionId,
            async (): Promise<Version | "gone" | { changed: Version }> => {
               const now = await this.registry.getVersion(
                  this.environmentId,
                  packageName,
                  versionId,
               );
               if (!now) {
                  await store.discard(fetched);
                  return "gone";
               }
               if (await store.isPlaced(packageName, now.dirName)) {
                  await store.discard(fetched);
                  return now;
               }
               if (now.contentHash !== fetched.contentHash) {
                  await store.discard(fetched);
                  return { changed: now };
               }
               try {
                  await store.place(fetched);
               } catch (error) {
                  // As a fetch that failed: a disk that cannot take the
                  // files must not make every read download them again. A
                  // client that left says nothing of the disk.
                  if (!loadCancelledByClient()) {
                     this.restoreFailedAt.set(failureKey, Date.now());
                  }
                  throw error;
               }
               if (fetched.files) await this.backfillFiles(now, fetched.files);
               return now;
            },
         );
         if (outcome === "gone") throw versionNotFound(packageName, versionId);
         if (!("changed" in outcome)) return outcome;
         if (attempt >= 1) throw missing;
         row = outcome.changed;
      }
   }

   /**
    * Hold `staged`, a version's files as just fetched, to the file manifest
    * it was published with: a file whose content differs (one a link
    * reaches, which the content hash names only by its target) refuses it
    * (VERSION_CONFLICT). A version published before its manifest was kept
    * takes this one, once.
    */
   private async verifyFiles(
      existing: Version,
      staged: StagedVersion,
   ): Promise<void> {
      if (!staged.files) return;
      const kept = decodeVersionFiles(existing.fileManifest);
      if (kept) {
         const differ = versionFilesDiffer(kept, staged.files);
         if (differ.length > 0) {
            throw new PackageVersionError(
               "VERSION_CONFLICT",
               `Version ${existing.versionId} of package ${existing.packageName} is already published, and these files differ from what was published: ${differ.slice(0, 5).join(", ")}${differ.length > 5 ? `, and ${differ.length - 5} more` : ""}. Bump the "version" in publisher.json and publish again.`,
            );
         }
         return;
      }
      await this.backfillFiles(existing, staged.files);
   }

   /** Keep `files` as the manifest of `version`, which has none. */
   private async backfillFiles(
      version: Version,
      files: VersionFiles,
   ): Promise<void> {
      if (version.fileManifest) return;
      await this.registry
         .setVersionFiles(
            this.environmentId,
            version.packageName,
            version.versionId,
            encodeVersionFiles(files),
         )
         .catch((error) =>
            // Its sources fold its id until a later write keeps it.
            logger.warn("Could not keep a version's file manifest", {
               packageName: version.packageName,
               versionId: version.versionId,
               error,
            }),
         );
   }

   /** Put a version compiled by its publish into the cache. */
   private adopt(packageName: string, versionId: string, loaded: P): void {
      this.cache.put(packageName, versionId, loaded);
      // Cached, unless a copy already was (put released this one).
      if (this.cache.peek(packageName, versionId) === loaded) {
         this.noteCached(packageName, versionId, loaded);
      }
   }

   private requireHost(): VersionHost<P> {
      if (!this.host) throw new Error("VersionService has no host");
      return this.host;
   }

   private requireStore(): VersionStore {
      if (!this.store) throw new Error("VersionService has no store");
      return this.store;
   }
}

/** The row of a version that is being published, as its commit writes it. */
export function newRow(
   version: Omit<NewVersion, "gitRef"> & Pick<Version, "gitRef">,
): Version {
   const now = new Date();
   return {
      ...version,
      hostOwned: false,
      archived: false,
      archivedAt: null,
      promotedAt: null,
      demotedAt: null,
      createdAt: now,
      updatedAt: now,
      revision: 1,
      seq: null,
      origin: "publish",
      parentVersion: null,
      pinned: false,
   };
}

/**
 * Whether a newly published version becomes `latest`: under `on-publish`,
 * unless a later version already is (a version that ties by semver
 * precedence, differing only in build metadata, is not later, so the newer
 * publish wins); under `explicit`, never.
 */
export function promoteOnPublish(
   versionId: string,
   promotion: VersionPromotionMode,
): PromoteRule {
   if (promotion === "explicit") return () => false;
   return (current) =>
      current === null || compareSemver(current, versionId) <= 0;
}

/** How long a failed restore of a version's folder is not tried again. */
const RESTORE_RETRY_AFTER_MS = 60_000;

/**
 * A version a route names in its path or body: required, and semver. The
 * `latest` alias is not one: these routes act on one version by name.
 */
function requiredVersionId(raw: unknown): string {
   const versionId = requestedVersionId(raw);
   if (versionId === undefined) {
      throw new PackageVersionError(
         "VERSION_ID_INVALID",
         'A version is required, such as "1.2.0".',
      );
   }
   return versionId;
}

function versionNotFound(packageName: string, versionId: string) {
   return new PackageVersionError(
      "VERSION_NOT_FOUND",
      `Package ${packageName} has no version ${versionId}.`,
   );
}

/** Its row is written, but the version does not answer. */
const notBoundNow = (packageName: string, versionId: string) =>
   new ServiceUnavailableError(
      `What version ${versionId} of package ${packageName} binds was recorded, but its stored tables could not be bound now, so the version does not answer. It is tried again when a query names it; or send the same request again.`,
   );

function versionArchived(packageName: string, versionId: string) {
   return new PackageVersionError(
      "VERSION_ARCHIVED",
      `Version ${versionId} of package ${packageName} is archived. Unarchive it first.`,
   );
}

/**
 * The {@link PackageLoadTimeoutError} that `error` is, or that it wraps (a
 * manifest bind refused because its recompile ran out of time).
 */
function loadTimeoutOf(error: unknown): PackageLoadTimeoutError | undefined {
   for (
      let current: unknown = error, depth = 0;
      current instanceof Error && depth < 8;
      current = current.cause, depth++
   ) {
      if (current instanceof PackageLoadTimeoutError) return current;
   }
   return undefined;
}

/** A version's key in {@link VersionService}'s in-flight maps (`package@version`). */
function versionKeyOf(packageName: string, versionId: string): string {
   return `${packageName}@${versionId}`;
}

/**
 * A delete found, under its version's lock, that it takes the package's last
 * version without holding the package's lock its reclaim needs: it starts
 * again under that lock. Never leaves {@link VersionService.deleteVersion}.
 */
class LastVersionUnlocked extends Error {}
