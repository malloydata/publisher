// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What the materialization module needs from the rest of the server, stated as
 * interfaces it owns. `EnvironmentStore`, `Environment` and `Package` satisfy
 * them structurally, so the module depends on these shapes rather than on the
 * concrete classes, and a spec can hand it a fake of exactly this surface.
 */

import type { BoundBuild } from "./domain/types";
import type { PlannedReads } from "./domain/compiled_build_plan";
import type { UpstreamTypes } from "./domain/upstream_schemas";
import type { Connection as MalloyConnection } from "@malloydata/malloy";
import type {
   Materialization,
   ResourceRepository,
   Version,
} from "../../storage/DatabaseInterface";
import type {
   EnvironmentName,
   PackageName,
   VersionRef,
} from "../core/identity";
import type { InputCheckPendingError, SourceRefusedError } from "../../errors";
import type { ApiConnection } from "../package/model";
import type { BuildPlanPackage } from "./domain/plan_input";
import type { ColumnContract } from "./domain/column_contract";
import type { ExtractPlaces } from "../extracts/extract_places";
import type { ExtractDescription } from "../extracts/extract_types";
import type {
   extractTargetFormOf,
   PlannedExtract,
} from "./domain/extract_generation";

import type {
   FetchedManifest,
   KeptTable,
   LateRows,
   MergeKeyNotUnique,
} from "./domain/types";
import type {
   IncrementalCheckFinding,
   LedgerParent,
   UnprovenGeneration,
} from "./domain/incremental";
import type {
   BuildPlan,
   FreshnessManifest,
   ManifestEntry,
   RunManifestLoad,
} from "./domain/types";

/** Why a build may not read its inputs now; undefined when it may. */
export type BuildRefusal =
   | SourceRefusedError
   | InputCheckPendingError
   | undefined;

/**
 * What a package version binds now, read live at each call: its database
 * entries, what its bound entries record for an incremental build (late
 * rows, the build each starts from, the parent builds each was reached
 * over), and the columns and contract of the table bound for a source,
 * which a plan judges a build over that table by. The binding lifecycle
 * holds it; the facade hands it out (`boundTables`).
 */
export interface BoundTables {
   /** The database entries bound now, by identity: a bind replaces them wholesale. */
   boundDatabaseEntries(): FreshnessManifest | undefined;
   /**
    * The bound entries that name an extract's generation (`extract` set),
    * as the host echoed them: what a package's extract binding reads
    * (extracts/extract_binding.ts).
    */
   boundExtractEntries(): readonly ManifestEntry[];
   /**
    * The `lateRows` the bound entries report, by content address, which an
    * incremental delta carries until a rebuild.
    */
   boundLateRows(): ReadonlyMap<string, LateRows>;
   /**
    * The `mergeKeyNotUnique` the bound entries report, by content address:
    * what the `incremental-merge-key-not-unique` warning names on every
    * replica that binds the manifest, and what a delta or skip that does not
    * check the key again carries.
    */
   boundMergeKeysNotUnique(): ReadonlyMap<string, MergeKeyNotUnique>;
   /**
    * Which build of each parent's table each bound entry was reached over,
    * by the entry's address (incremental_upstream.ts, `boundParentReads`).
    */
   boundParentReads(): ReadonlyMap<string, readonly LedgerParent[]>;
   /**
    * Each bound entry's `builtAt`, `ledger`, `generation` and
    * `builtAddress`, by content address: the build an incremental source's
    * step starts from.
    */
   boundIncrementalEntries(): ReadonlyMap<string, BoundBuild>;
   /** The column contract bound for the database table of `sourceID`. */
   boundTableContract(sourceID: string): ColumnContract | undefined;
}

/**
 * The explicit skip of a build-plan read: its stored entries alone, for code
 * that must not see the package's extracts (see
 * `PackageMaterialization.getBuildPlan`).
 */
export interface StoredEntriesOnly {
   mechanism: "stored";
}

/** The package surface a run reads: its plan, its metadata, its connections. */
export interface MaterializationPackage extends BuildPlanPackage {
   getPackageName(): string;
   /**
    * Whether the package's contract reads connection `name`, or an extract of
    * its is stored there. Absent: not known.
    */
   readsConnection?(name: string): Promise<boolean>;
   /** The published version this package is; undefined for an unversioned one. */
   getVersionId(): string | undefined;
   /** The build manifest the package names that this server may read (Package.getReadableManifestLocation), if any. */
   getReadableManifestLocation(): string | null;
   /**
    * The package's one build plan, extracts included; with `{ mechanism:
    * "stored" }`, its stored entries alone (null when it declares none).
    * See `PackageMaterialization.getBuildPlan`.
    */
   getBuildPlan(only?: StoredEntriesOnly): BuildPlan | null;
   /**
    * The extracts the package declares, as its binding plans them
    * (`PlannedExtract`): what an extract instruction is checked against and
    * a standalone run builds. Absent, or empty, it declares none.
    */
   getExtractPlan?(): readonly PlannedExtract[];
   /** Plan the extracts again, where the plan left one undecided or a connection it read leads elsewhere now. It waits for a bounded time, and the plan stays in force until the next. */
   planUndecidedExtracts?(): Promise<void>;
   /**
    * Plan the extracts again, for a bounded time, when a connection that one
    * was named from leads elsewhere now, and answer the addresses so named.
    * Absent: none moved.
    */
   replanMovedExtracts?(): Promise<readonly string[]>;
   /**
    * How an extract's origin describes its query now: a staged build's
    * column types (run/extract_staged_build.ts). Absent, no origin with no
    * passthrough is built.
    */
   describeExtractOrigin?: OriginDescribe;
   /**
    * The first package-file pattern `planned` reads whose files are not,
    * now, the ones the package's load hashed into its address; undefined
    * when each still is. Absent: nothing is checked.
    */
   extractPackageFilesChanged?(
      planned: PlannedExtract,
   ): Promise<string | undefined>;
   /**
    * The first connection `planned` reads that does not lead, now, to the
    * database its address was made from; undefined when each still does.
    * Absent: nothing is checked.
    */
   extractConnectionChanged?(
      planned: PlannedExtract,
   ): Promise<string | undefined>;
   /** Where the extract builds it has bound are. Absent: only their commits say. */
   extractPlaces?(): ExtractPlaces | undefined;
   /**
    * Why a build of the source `name`, compiled as `root` in
    * `modelDef`, may not read its inputs: this server's last check found one
    * that no longer holds what the version needs, or no check has read it
    * yet (docs/inputs.md, §5). Undefined when it may. Absent: nothing is
    * refused. Asked for each source before the run claims a table, with what
    * its build compiles, and again before the table it built replaces the one
    * served. It is compiled with a strict manifest, so what a stored source it
    * reads was built from does not count (`CompiledQuery.build`).
    */
   buildRefusal?(
      name: string,
      root: unknown,
      modelDef: unknown,
   ): BuildRefusal | Promise<BuildRefusal>;
   /**
    * Whether the package lists the model file or report at `modelPath`, so that a
    * run's record may name it. Absent: none is named.
    */
   publishesFile?(modelPath: string): boolean;
   /**
    * {@link buildRefusal}, of an extract's query: as `compiled` over stored
    * tables when it is built from them, else as its model compiled it. Its
    * author SQL is that of the model's own query in both (`readsOfBuild`).
    * One that the plan leaves undecided is refused as that.
    */
   extractBuildRefusal?(
      planned: PlannedExtract,
      compiled?: {
         query: unknown;
         modelDef: unknown;
         tables?: ReadonlySet<string>;
      },
   ): BuildRefusal | Promise<BuildRefusal>;
   /**
    * Why no other extract is built from the copy at `snapshot` of `table`, of the
    * extract into `target`: its columns differ from those that the version was compiled
    * over, and that is not only reported.
    */
   extractUpstreamRefusal?(upstream: {
      target: string;
      table: string;
      snapshot: number;
   }): Promise<Awaited<BuildRefusal>>;
   /**
    * An extract over stored tables' query routed over the stored tables
    * `entries` name, never run: the SQL of the leg that answers, its
    * connection and columns, and the tables it reads by content address;
    * or why no leg answers. Absent, no such extract is built.
    */
   storedReadOf?(
      planned: PlannedExtract,
      entries: Record<string, ManifestEntry>,
   ): Promise<
      | {
           sql: string;
           connectionName: string | undefined;
           columns: string[];
           reads: ReadonlySet<string>;
           /** The query as compiled over those tables. */
           compiled: { query: unknown; modelDef: unknown };
           /** The SQL is the live query's: those tables do not give what it gives. */
           isLive?: true;
           /** With `isLive`, for the log: each leg that did not answer, with its codes. */
           skipped?: string[];
        }
      | {
           notAnswered: string;
           /** `extract-caller-dependent` when governance refused its query. */
           code?: string;
        }
   >;
   /**
    * Resolves once the plan reflects the current connections (a connection
    * edit re-derives it).
    */
   whenBuildPlanCurrent(): Promise<void>;
   /**
    * Whether the plan could not be derived (at load, or re-derived after a
    * connection edit).
    */
   isBuildPlanUnavailable(): boolean;
   getPackageMetadata(): {
      scope?: string | null;
      manifestLocation?: string | null;
      materialization?: { schedule?: string | null } | null;
   };
   /** The publish-gate rejections the scheduler honours before it arms a cron. */
   persistencePolicyWarnings(): string[];
   /**
    * Drop the bound rollup key checks of the tables at
    * these content addresses, which a run is about to write. Required, so a
    * package that stops implementing it fails to compile rather than
    * silently serving a check over rows the run rewrote.
    */
   forgetKeyUniqueness(sourceEntityIds: Iterable<string>): void;
   /**
    * Whether a model that answers from the tables at these addresses was compiled
    * on their key checks. It answers nothing once they are forgotten, so a run binds
    * them again first.
    */
   isCompiledOnKeysOf(sourceEntityIds: Iterable<string>): boolean;
   /**
    * The bound tables a bind found incompatible with their contracts, by
    * address, which a standalone run rebuilds in full rather than carry.
    * Required: a host object without it (one built against older types, or
    * plain JS) has every table it would carry rebuilt in full.
    */
   incompatibleTables(
      prior?: Readonly<Record<string, ManifestEntry>>,
   ): ReadonlySet<string>;
   /**
    * Hold the tables a standalone run may carry to their contracts as they
    * are now, handing each that moved since the bind to the drift handler,
    * so {@link incompatibleTables} names it (see
    * BindingLifecycle.holdCarriedToContracts).
    */
   holdCarriedToContracts?(
      prior: Readonly<Record<string, ManifestEntry>>,
      /** The reads' overall budget, and the run's cancel signal. */
      options?: { budgetMs?: number; signal?: AbortSignal },
   ): Promise<{ moved: ReadonlySet<string>; unread: ReadonlySet<string> }>;
   /**
    * The drift handler, for a build that found an upstream's table not as
    * its plan recorded it: read the tables and derive the plan again.
    */
   reportIncompatible?(handles: readonly string[]): void;
   /**
    * The tables the newest auto-run of this package lists as kept after a
    * rename, which its warnings name (`table-kept`).
    */
   setKeptTables?(tables: readonly KeptTable[]): void;
   /**
    * What the package binds now, read live: the late rows, the incremental
    * entries and the parent reads a run's incremental builds start from.
    */
   boundTables?(): BoundTables;
   /**
    * The upstream column types a planned table's build reads
    * (`CompiledBuildPlan.addressReads`), live from the database, or a throw
    * (run/live_upstream_types.ts). Absent, an incremental refresh compares
    * and records none.
    */
   readLiveUpstreamTypes?(planned: PlannedReads): Promise<UpstreamTypes>;
   /**
    * What a run found of an incremental source's checks, by content address
    * (IncrementalRunContext.noteIncrementalCheck), which the package warns of.
    */
   noteIncrementalCheck?(
      sourceEntityId: string,
      finding: IncrementalCheckFinding,
   ): void;
   /**
    * The incremental extensions the newest run rebuilt because no record
    * said which build of their parent's table they last read, which the
    * package warns about.
    */
   setUnprovenGenerations?(list: readonly UnprovenGeneration[]): void;
   /**
    * A run's outcome, for the materialization summary: the addresses it
    * built, the failures it reports, and the refreshes it skipped, by
    * sourceEntityId.
    */
   noteRunOutcome?(
      built: Iterable<string>,
      failures: Readonly<Record<string, { reason: string }>>,
      /** Tables that came due and were skipped, with why, by sourceEntityId. */
      skipped?: Readonly<Record<string, string>>,
   ): void;
   /**
    * Re-derive the package's plan when a run's own plan (`planned`, its
    * sources by sourceID) plans a source the package's plan refused for what
    * it read of the warehouse, before the run's manifest binds (see
    * Package.replanWhereRunPlans). Nothing when they agree.
    */
   replanWhereRunPlans?(planned: ReadonlySet<string>): Promise<boolean>;
   /**
    * Re-derive the package's plan when a run found sources dispatched at
    * addresses of it (`dispatched`) compiling to others now
    * (`definition_changed`), so the plan the host reads next names them
    * (see Package.replanWhereDefinitionChanged). Nothing when the plan
    * names none of them.
    */
   replanWhereDefinitionChanged?(
      dispatched: readonly string[],
   ): Promise<boolean>;
   /**
    * The physical names of the database tables this copy is bound to now,
    * as the bind wrote them (possibly quoted): a caller's drop refuses any of
    * them (Reclaimer.dropConnectionTable). Required: a host object without
    * it is taken to be bound to every table, so no drop it could serve goes
    * through.
    */
   boundTableNames(): string[];
   /**
    * The tables in storage destination `destination` (every destination
    * when absent) this copy is bound to
    * now, an extract generation's, by bare name: a
    * caller's drop refuses any of them (Reclaimer.dropDestinationTable).
    * Required, as {@link boundTableNames} is.
    */
   boundStorageTableNames(destination?: string): string[];
}

/** The part of an environment's version registry a run consults. */
interface MaterializationVersions {
   resolve(
      packageName: string,
      rawVersionId?: unknown,
   ): Promise<{ versionId: string } | null>;
   latestOf(packageName: string): Promise<string | null>;
   isVersioned(packageName: string): Promise<boolean>;
   withVersionLock<T>(
      packageName: string,
      versionId: string,
      fn: () => Promise<T>,
   ): Promise<T>;
   /** {@link withVersionLock} for a write of the version, counted as one. */
   withVersionLockForWrite?<T>(
      packageName: string,
      versionId: string,
      fn: () => Promise<T>,
   ): Promise<T>;
   activeVersions(): Promise<Version[]>;
   publishedManifestOf(
      version: Pick<Version, "packageName" | "dirName">,
   ): Promise<Record<string, unknown> | null>;
}

/** An environment's connections at one moment: their generation and names. */
export interface ConnectionsAt {
   readonly generation: number;
   readonly names: ReadonlySet<string>;
}

/**
 * The environment surface a run, a reclaim and the scheduler use. The two
 * lookups stay disjoint (see `BuildEnvironment`): `getApiConnection` resolves
 * where a source is READ, `getStorageDestination` where a table is WRITTEN.
 */
export interface MaterializationEnvironment {
   /**
    * Publish again a configured package whose boot publish was refused, so a
    * run resolves the version it makes (Environment.setConfiguredPublishRetry).
    */
   publishRefusedConfiguredPackage(
      packageName: string,
      requestedVersion?: string,
   ): Promise<void>;
   getEnvironmentName(): string;
   getEnvironmentPath(): string;
   /** The manifest a copy bound, as fetched (Environment.boundManifestSnapshot); absent where none is kept. */
   boundManifestSnapshot?(
      pkg: MaterializationPackage,
   ): FetchedManifest | undefined;
   getApiConnection(connectionName: string): ApiConnection;
   getStorageDestination(destinationName: string): ApiConnection;
   /** Every configured storage destination (see `BuildEnvironment`). */
   listStorageDestinations?(): readonly ApiConnection[];
   getMalloyConnection(connectionName: string): Promise<MalloyConnection>;
   /**
    * The connections as they are now, and whether an edit since pointed one
    * `pkg` builds from elsewhere (Environment.connectionsMovedSince). Absent
    * in test doubles: none did.
    */
   connectionsNow?(): ConnectionsAt;
   connectionsMovedSince?(
      start: ConnectionsAt,
      pkg: MaterializationPackage,
   ): boolean;
   /** Each connection an edit since pointed elsewhere or deleted, set back since or not. */
   movedConnectionsSince?(start: ConnectionsAt): ReadonlySet<string>;

   getPackage(
      packageName: PackageName,
      reload?: boolean,
      options?: { versionId?: VersionRef },
   ): Promise<MaterializationPackage>;
   /**
    * Check what a version's inputs hold now, before a run builds from it
    * (Environment.checkInputsForRun): the copy to build. Absent: nothing is
    * checked.
    */
   checkInputsForRun?(
      pkg: MaterializationPackage,
   ): Promise<MaterializationPackage>;
   getLoadedPackages(): MaterializationPackage[];
   /**
    * Whether the package serves a model older than its files, because its
    * last reload did not compile (a `stale: true` load error).
    */
   getRefusedReloads(): ReadonlyMap<string, unknown>;
   /** The packages a build refuses up front (see Environment.getBuildRefusingReloads). */
   getBuildRefusingReloads(): ReadonlySet<string>;
   withPackageLock<T>(packageName: string, fn: () => Promise<T>): Promise<T>;
   /**
    * Whether a compiled copy of the package is in memory; never loads it
    * (`Environment.hasLoadedPackage`). A run's start reads it under the
    * package's lock, so a package a delete removed starts no build.
    */
   hasLoadedPackage(packageName: string): boolean;

   getVersionService(): MaterializationVersions | null;
   /**
    * Whether a host owns the package's binding: bound to a host manifest, or
    * a version a host has bound (see Environment.isHostOwned). Such a
    * package's tables are the host's to build and bind.
    */
   isHostOwned(pkg: MaterializationPackage): boolean;
   /**
    * Whether a host owns a version, read from its row, or from what this
    * server holds in memory when that says a host does and the row does not
    * (a host mark whose row write failed). For a version that may not be
    * loaded, such as the scheduler's.
    */
   isVersionHostOwned?(
      version: Pick<
         Version,
         "packageName" | "versionId" | "hostOwned" | "owner"
      >,
   ): boolean;
   /** A host's instructed run of the version committed (see isHostOwned). */
   markVersionHostOwned(packageName: string, versionId: string): Promise<void>;
   peekVersion(
      packageName: string,
      versionId: string,
   ): MaterializationPackage | undefined;
   getLoadedVersionIds(packageName: string): string[];
   /** Hold a version's build open until the returned release is called. */
   registerVersionBuild(packageName: string, versionId: string): () => void;
   /** As registerVersionBuild, for an unversioned package's build. */
   registerUnversionedBuild?(packageName: string): () => void;
   versionBuildsSettled(packageName: string, versionId: string): Promise<void>;

   /**
    * Load an auto-run's manifest into the slot it built and run `commit`, all
    * under that slot's lock (see Environment.loadRunManifest).
    */
   loadRunManifest(params: {
      packageName: string;
      versionId?: string;
      database: FreshnessManifest;
      extracts: Record<string, ManifestEntry>;
      commit: (outcome: RunManifestLoad) => Promise<void>;
   }): Promise<RunManifestLoad>;
   /**
    * Read an unversioned package's tables from the store and bind them, the
    * read and the bind under the package's lock (see
    * Environment.rebindPackageFromStore).
    */
   rebindPackageFromStore(
      packageName: string,
      read: () => Promise<{
         database: FreshnessManifest;
         extracts?: Record<string, ManifestEntry>;
      }>,
   ): Promise<void>;
   rebindVersionFromStore(
      packageName: string,
      versionId: string,
      options?: { onlyIfMoved?: boolean; keepServingOnTransient?: boolean },
   ): Promise<boolean>;
   /**
    * Every build manifest a registered copy of a package in the environment
    * binds when it loads, loaded now or not (Environment.registeredManifests):
    * each registered version's `manifestLocation` (archived ones included,
    * flagged), and each unversioned package's, from its publisher.json and
    * its loaded copy. A caller's drop refuses a table one of them names
    * (Reclaimer.dropRecordedTable), and a superseded-generation reclaim keeps
    * one an unarchived one names (Reclaimer.reclaimSupersededGenerations).
    * Required: an environment without it refuses every drop.
    */
   registeredManifests(): Promise<RegisteredManifest[]>;
   /**
    * The entries of the manifest at `manifestLocation` as its bytes read
    * now, rejecting after the manifest fetch timeout.
    */
   readRegisteredManifest(manifestLocation: string): Promise<{
      tableNameManifest: FreshnessManifest;
      extractEntries: Record<string, ManifestEntry>;
   }>;
}

/**
 * A build manifest a registered copy of a package binds when it loads
 * ({@link MaterializationEnvironment.registeredManifests}).
 */
export interface RegisteredManifest {
   packageName: string;
   /** The version; absent for the package's unversioned slot. */
   versionId?: string;
   manifestLocation: string;
   /** An archived version's (never served, kept with its row). */
   archived: boolean;
   /** A copy of this version (or slot) is in memory now. */
   loaded: boolean;
   /**
    * A location the drop cannot know is complete, such as an unversioned
    * package's publisher.json that could not be read: refuses every drop.
    */
   unreadable?: string;
}

/**
 * The part of the server's repository a run, a reclaim, the run lifecycle
 * and the table claims read and write: materialization records,
 * versions, and the environment lookup by name.
 */
export type RunStore = Pick<
   ResourceRepository,
   | "createMaterialization"
   | "deleteMaterialization"
   | "getActiveMaterialization"
   | "getEnvironmentByName"
   | "getLatestScheduledFireAt"
   | "getMaterializationById"
   | "newestMaterializationHostFence"
   | "getVersion"
   | "listEnvironmentMaterializations"
   | "listMaterializations"
   | "listRunHistory"
   | "listVersionsByEnvironment"
   | "renewMaterializationLease"
   | "updateMaterialization"
   | "updateMaterializationFrom"
   | "writeMaterializationTarget"
   | "writeMaterializationTargets"
   | "listMaterializationTargets"
   | "findSwappedMaterializationTarget"
   | "writeMaterializationTargetHandles"
   | "listOwingMaterializationTargets"
> &
   // Optional: a store without generation marks mints from its run history
   // alone, as a release before 0.30.0 does.
   Partial<Pick<ResourceRepository, "listStoredGenerationMarks">>;

/**
 * The server the materialization module runs in: the run store, and the
 * environments it builds for. `EnvironmentStore` is one; `main_server.ts`
 * passes it.
 */
export interface MaterializationHost {
   /** The handle the run store (materializations, ledgers, versions) is read through. */
   readonly storageManager: {
      getRepository(): RunStore;
      /**
       * Hand each run a store sweep settles (lease lapsed, or interrupted by
       * a restart) to the run lifecycle. Absent: such runs are not counted.
       */
      onRunsSwept?(listener: (runs: readonly Materialization[]) => void): void;
      /** Call `listener` once if another process takes this server's store. */
      onStoreTakenOver?(listener: () => void): void;
   };
   getEnvironment(
      environmentName: EnvironmentName,
      reload?: boolean,
   ): Promise<MaterializationEnvironment>;
   /** The environments in memory, without loading any. */
   getLoadedEnvironments(): MaterializationEnvironment[];
}

/**
 * How an origin describes an extract query's columns now
 * (extracts/describe_extract.ts `describeExtractColumns`): what a staged
 * build reads its column types from (run/extract_staged_build.ts). The
 * package supplies it, since the describe reads the materialization
 * facade.
 */
export type OriginDescribe = (
   connection: MalloyConnection,
   sql: string,
   options: {
      file: string;
      target: ReturnType<typeof extractTargetFormOf>;
      exactCompare: readonly string[];
   },
) => Promise<ExtractDescription>;
