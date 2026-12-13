// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type {
   BuildManifestResult,
   IncrementalStrategy,
   MaterializationStatus,
} from "../service/materialization/domain/types";
import type { MarkRule } from "../service/materialization/domain/watermark";
import type { CatalogQueries } from "./catalog_driver";
import type { RevisionedWrite } from "./revision";

// The materialization domain types moved to service/materialization/domain/types.ts;
// re-exported here so the store and its repositories keep compiling unchanged.
export type {
   BuildInstruction,
   BuildManifest,
   BuildManifestEntry,
   BuildManifestResult,
   BuildPlan,
   FreshnessAwareManifestEntry,
   FreshnessManifest,
   IncrementalStrategy,
   LedgerEntry,
   ManifestEntry,
   ManifestReference,
   MaterializationStatus,
   Realization,
   RefusedSource,
   SourceFailure,
} from "../service/materialization/domain/types";
export { isLegacyFailedEntry } from "../service/materialization/domain/types";

/**
 * A published version's input contract as `version_contracts` keeps it
 * (docs/inputs.md, section 2): the contract a load captured, for the content
 * it was captured from, and where the version's host keeps one.
 */
export interface StoredVersionContract {
   contentHash: string | null;
   /** The machine form, JSON. */
   contract: string | null;
   contractsMalloy: string | null;
   capturedAt: string | null;
   contractLocation: string | null;
}

/** The version contract store; a repository without one keeps none. */
export interface VersionContractStore {
   getVersionContract(
      environmentId: string,
      packageName: string,
      versionId: string,
   ): Promise<StoredVersionContract | null>;
   putCapturedVersionContract(
      environmentId: string,
      packageName: string,
      versionId: string,
      captured: {
         contentHash: string | null;
         contract: string;
         contractsMalloy: string;
         capturedAt: string;
      },
   ): Promise<void>;
   setVersionContractLocation(
      environmentId: string,
      packageName: string,
      versionId: string,
      location: string | null,
      /** The version's content hash the location is for; null for any. */
      contentHash: string | null,
   ): Promise<void>;
   deleteVersionContract(
      environmentId: string,
      packageName: string,
      versionId: string,
   ): Promise<void>;
}

export interface ResourceRepository extends Partial<VersionContractStore> {
   // Environments
   listEnvironments(): Promise<EnvironmentRecord[]>;
   getEnvironmentById(id: string): Promise<EnvironmentRecord | null>;
   getEnvironmentByName(name: string): Promise<EnvironmentRecord | null>;
   createEnvironment(
      environment: Omit<
         EnvironmentRecord,
         "id" | "createdAt" | "updatedAt" | "revision"
      >,
   ): Promise<EnvironmentRecord>;
   /** With `expectedRevision`, REVISION_CONFLICT unless the row is at it, writing nothing. */
   updateEnvironment(
      id: string,
      updates: Partial<EnvironmentRecord>,
      options?: RevisionedWrite,
   ): Promise<EnvironmentRecord>;
   /**
    * Deletes the environment and everything keyed by it. `within` runs on the
    * transaction that deletes the rows keyed by it, so what it deletes commits
    * or rolls back with them; the environment's own row goes after that
    * transaction commits (DuckDB's foreign-key limitation).
    */
   deleteEnvironment(
      id: string,
      within?: (tx: CatalogQueries) => Promise<void>,
   ): Promise<void>;
   /**
    * What one environment request changed, in one transaction: its
    * description, and each list it carried as that list's desired state
    * (environment_change.ts). Nothing it did not carry is read or written.
    */
   applyEnvironmentChange(
      environmentId: string,
      change: EnvironmentChange,
   ): Promise<void>;
   /**
    * A row for the package if it has none, and nothing otherwise: it never
    * writes over a row, a versioned package's included.
    */
   ensurePackage(environmentId: string, name: string): Promise<void>;

   // Packages
   listPackages(environmentId: string): Promise<PackageRecord[]>;
   getPackageById(id: string): Promise<PackageRecord | null>;
   getPackageByName(
      environmentId: string,
      name: string,
   ): Promise<PackageRecord | null>;
   createPackage(
      pkg: Omit<PackageRecord, "id" | "createdAt" | "updatedAt" | "revision">,
   ): Promise<PackageRecord>;
   /** With `expectedRevision`, REVISION_CONFLICT unless the row is at it, writing nothing. */
   updatePackage(
      id: string,
      updates: Partial<PackageRecord>,
      options?: RevisionedWrite,
   ): Promise<PackageRecord>;
   /**
    * Deletes the package's row and everything keyed by it, versions included,
    * in one transaction. Returns the ids of the versions it deleted (none when
    * the package has no row), which their reclaim needs. `within` runs on that
    * transaction when the package has a row, so what it deletes (retrieval's
    * rows for the package) commits or rolls back with the package's row.
    */
   deletePackage(
      id: string,
      within?: (tx: CatalogQueries) => Promise<void>,
   ): Promise<string[]>;
   /**
    * Set a package's own description (null clears it) on its existing row,
    * in one statement. Never creates the row: false when there is none (the
    * package was deleted), so a write that raced a delete changes nothing.
    */
   setPackageDescription(
      environmentId: string,
      packageName: string,
      description: string | null,
   ): Promise<boolean>;
   /**
    * Whether a package holds run state a deletePackage would remove: a run
    * record or an incremental-ledger boundary tagged with its name.
    */
   hasPackageRunState(
      environmentId: string,
      packageName: string,
   ): Promise<boolean>;

   // Versions
   listVersions(environmentId: string, packageName: string): Promise<Version[]>;
   hasVersions(environmentId: string, packageName: string): Promise<boolean>;
   listVersionsByEnvironment(environmentId: string): Promise<Version[]>;
   getVersion(
      environmentId: string,
      packageName: string,
      versionId: string,
   ): Promise<Version | null>;
   /**
    * Record a newly published version and, when `promote` says so, make it the
    * package's `latest`, in one transaction. `promote` is handed the current
    * `latest` read inside that transaction. Throws PackageVersionError
    * VERSION_CONFLICT when the version already has a row. A package with no
    * row throws, writing nothing, unless `createPackage` is set: then the
    * package's row is written in the same transaction, so a package's first
    * version and its row commit together and a crash cannot leave one
    * without the other. `packageDescription`, when given (null clears it),
    * is written to the package's row in the same transaction, so a crash
    * cannot keep the old description beside the new version; it never creates
    * a row.
    */
   commitPublish(
      version: NewVersion,
      promote: PromoteRule,
      options?: { createPackage?: boolean; packageDescription?: string | null },
   ): Promise<{ version: Version; promoted: boolean }>;
   /**
    * Whether a publish of `versionId` would clear run records: the settled
    * `scope: version` runs a deleted version of that id left, which
    * commitPublish deletes (their tables owed to its reclaim among them).
    */
   hasRunRecordsClearedByPublish(
      environmentId: string,
      packageName: string,
      versionId: string,
   ): Promise<boolean>;
   /**
    * Make an existing, unarchived version the package's `latest`, stamping its
    * `promoted_at` and the outgoing version's `demoted_at`. With `onlyIf`, it
    * moves only when `onlyIf(current latest)` holds. Returns whether it moved;
    * naming the version that is already `latest` moves nothing.
    */
   setLatestVersion(
      environmentId: string,
      packageName: string,
      versionId: string,
      onlyIf?: PromoteRule,
   ): Promise<boolean>;
   /**
    * Archive or unarchive a version. Archiving refuses the package's `latest`
    * (VERSION_IS_LATEST) and its last unarchived version
    * (VERSION_IS_LAST_ACTIVE), checked in the same transaction as the write.
    */
   setVersionArchived(
      environmentId: string,
      packageName: string,
      versionId: string,
      archived: boolean,
   ): Promise<Version>;
   /**
    * Record the version's manifest. Leaves `hostOwned` as it is, except on
    * a row the backfill never reached (NULL), which takes whether it named
    * a manifest before this write.
    */
   setVersionManifestPath(
      environmentId: string,
      packageName: string,
      versionId: string,
      manifestPath: string | null,
   ): Promise<Version>;
   /**
    * Mark a version host-owned (`Version.hostOwned`): a host bound it to a
    * manifest that bound, or built it. Never cleared. A version with no row
    * (yet) is left alone.
    */
   markVersionHostOwned(
      environmentId: string,
      packageName: string,
      versionId: string,
   ): Promise<void>;
   /** Record, or clear with null, why a version's folder is not fetched again. */
   setVersionRestoreStatus(
      environmentId: string,
      packageName: string,
      versionId: string,
      status: VersionRestoreStatus | null,
   ): Promise<void>;
   /**
    * Delete a version's row. While other versions remain it refuses the
    * package's `latest` (VERSION_IS_LATEST) and its last version in service
    * while archived ones remain (VERSION_IS_LAST_ACTIVE), checked in the same
    * transaction as the delete. Returns the row as it was, and whether it was
    * the package's only version (`wasLast`); the package's own rows go
    * separately, with deletePackageIfNoVersions.
    */
   deleteVersion(
      environmentId: string,
      packageName: string,
      versionId: string,
      /**
       * Given, and the version is the package's only one: the package's own
       * rows (as deletePackageIfNoVersions deletes them) go in this same
       * transaction, then `within` runs on it, so a crash cannot leave a
       * package row with no versions. `packageRemoved` then says so.
       */
      removePackageIfLast?: {
         within?: (tx: CatalogQueries) => Promise<void>;
         /**
          * Asked right before the package's rows are deleted, inside the
          * transaction: false leaves them (a publish of the package started).
          */
         allowed?: () => boolean;
      },
   ): Promise<{ version: Version; wasLast: boolean; packageRemoved?: boolean }>;
   /**
    * Delete a package left with no versions: its row, its ledger and its runs,
    * apart from its deleted versions' own `scope: version` auto-runs, which
    * their reclaim deletes. False, deleting nothing, when it has a version.
    * `within` runs on the same transaction, after the deletes, only when the
    * package was deleted.
    */
   deletePackageIfNoVersions(
      environmentId: string,
      packageName: string,
      within?: (tx: CatalogQueries) => Promise<void>,
   ): Promise<boolean>;

   // Connections
   listConnections(environmentId: string): Promise<ConnectionRecord[]>;
   getConnectionById(id: string): Promise<ConnectionRecord | null>;
   getConnectionByName(
      environmentId: string,
      name: string,
   ): Promise<ConnectionRecord | null>;
   createConnection(
      connection: Omit<
         ConnectionRecord,
         "id" | "createdAt" | "updatedAt" | "revision"
      >,
   ): Promise<ConnectionRecord>;
   /** With `expectedRevision`, REVISION_CONFLICT unless the row is at it, writing nothing. */
   updateConnection(
      id: string,
      updates: Partial<ConnectionRecord>,
      options?: RevisionedWrite,
   ): Promise<ConnectionRecord>;
   deleteConnection(id: string): Promise<void>;
   /** Deletes the rows in one transaction: all of them, or none if a delete fails. */
   deleteConnections(ids: string[]): Promise<void>;

   // Storage destinations
   listStorageDestinations(
      environmentId: string,
   ): Promise<StorageDestination[]>;
   getStorageDestinationByName(
      environmentId: string,
      name: string,
   ): Promise<StorageDestination | null>;
   upsertStorageDestination(
      destination: Omit<
         StorageDestination,
         "id" | "createdAt" | "updatedAt" | "revision"
      >,
   ): Promise<StorageDestination>;
   deleteStorageDestination(id: string): Promise<void>;
   /** Deletes the rows in one transaction: all of them, or none if a delete fails. */
   deleteStorageDestinations(ids: string[]): Promise<void>;
   deleteStorageDestinationsByEnvironmentId(id: string): Promise<void>;

   // Materializations
   listMaterializations(
      environmentId: string,
      packageName: string,
      options?: MaterializationListOptions,
   ): Promise<Materialization[]>;
   /**
    * Drop any cached run history: for a writer outside this repository (the
    * lease sweep and the open-time sweep write runs directly).
    */
   forgetRunHistory?(): void;
   /**
    * A slot's whole run history, newest first, for the callers that fold it
    * (what a package serves, what a run owns, what a reclaim may drop). Kept
    * in memory until a write that can change it, so a burst of loads, commits
    * and scans reads the store once. `version` and `includeUnversioned` narrow
    * it as in {@link listMaterializations}; there is no page. A store that
    * keeps no such copy omits it, and callers read the whole list instead (see
    * `readRunHistory`).
    */
   listRunHistory?(
      environmentId: string,
      packageName: string,
      options?: Pick<
         MaterializationListOptions,
         "version" | "includeUnversioned"
      >,
   ): Promise<Materialization[]>;
   /** Every run of an environment, across its packages, newest first. */
   listEnvironmentMaterializations(
      environmentId: string,
   ): Promise<Materialization[]>;
   getLatestScheduledFireAt(
      environmentId: string,
      packageName: string,
      version?: string,
   ): Promise<Date | null>;
   getMaterializationById(id: string): Promise<Materialization | null>;
   /**
    * The active run holding the package's slot, or with `lockVersion` that
    * version's slot: a run that writes only one version's own tables holds
    * its version's slot, so versions build side by side.
    */
   getActiveMaterialization(
      environmentId: string,
      packageName: string,
      lockVersion?: string,
   ): Promise<Materialization | null>;
   createMaterialization(
      environmentId: string,
      packageName: string,
      status?: MaterializationStatus,
      metadata?: Record<string, unknown> | null,
      options?: { version?: string | null; lockVersion?: string },
   ): Promise<Materialization>;
   updateMaterialization(
      id: string,
      updates: MaterializationUpdate,
   ): Promise<Materialization>;
   /**
    * Update a run only while its status is one of `fromStatuses`, in one
    * statement: null when it is not (or the run is gone), and nothing is
    * written.
    */
   updateMaterializationFrom(
      id: string,
      updates: MaterializationUpdate,
      fromStatuses: readonly MaterializationStatus[],
   ): Promise<Materialization | null>;
   /**
    * Extend the lease of a run this process owns, while the run is still
    * active: false when it is not (it was stopped, failed by a sweep, or is
    * gone), so its owner knows to stop.
    */
   renewMaterializationLease(id: string): Promise<boolean>;
   deleteMaterialization(id: string): Promise<void>;

   // Incremental ledger
   getIncrementalLedgerEntry(
      environmentId: string,
      table: LedgerTableIdentity,
   ): Promise<IncrementalLedgerEntry | null>;
   upsertIncrementalLedgerEntry(
      entry: Omit<IncrementalLedgerEntry, "createdAt" | "advancedAt">,
   ): Promise<IncrementalLedgerEntry>;
   deleteIncrementalLedgerEntry(
      environmentId: string,
      table: LedgerTableIdentity,
   ): Promise<void>;
}

/** A named entry of a connection or destination list, as its row stores it. */
export interface NamedSettings {
   name: string;
   type: string;
   config: Record<string, unknown>;
}

/** What one environment request changed; an absent field was not carried. */
export interface EnvironmentChange {
   description?: string;
   connections?: readonly NamedSettings[];
   storageDestinations?: readonly NamedSettings[];
   /**
    * Whether a list carried is its desired state, deleting the rows it does
    * not hold (the default), or entries to write over rows of the same name
    * and nothing more: a list known to be partial, such as the config
    * standing in for a missing directory, must not delete what it lacks.
    */
   prune?: { connections?: boolean; storageDestinations?: boolean };
}

export interface EnvironmentRecord {
   id: string;
   name: string;
   path: string;
   description?: string;
   createdAt: Date;
   updatedAt: Date;
   /** Each update adds 1; v1's ETag, and the If-Match a write names. */
   revision: number;
}

export interface PackageRecord {
   id: string;
   environmentId: string;
   name: string;
   /** Null when cleared; absent when never set. */
   description?: string | null;
   manifestPath: string;
   createdAt: Date;
   updatedAt: Date;
   /** Each update adds 1; v1's ETag, and the If-Match a write names. */
   revision: number;
   /**
    * The package's `latest` version, or null when it has none. Moved only by
    * the version calls (`commitPublish`, `setLatestVersion`); `createPackage`
    * and `updatePackage` never write it.
    */
   latestVersion?: string | null;
}

/**
 * One published, immutable version of a package. Its files never change after
 * publish; its lifecycle state, `latest` stamps and manifest binding do.
 */
/** Why a missing version's folder is not fetched again (Version.restoreStatus). */
export type VersionRestoreStatus = "hash_mismatch";

/** What made a version: docs/publisher-v1.md's `versions.origin`. */
export type VersionOrigin = "publish" | "republish" | "edit" | "migration";

export interface Version {
   /** The semantic version, exactly as the version's publisher.json declared it. */
   versionId: string;
   environmentId: string;
   packageName: string;
   /** The version's folder under the package: the version with `+` as `_`. */
   dirName: string;
   /** SHA-256 (hex) over the version's files at publish. */
   contentHash: string;
   /** The location it was published from, exactly as given; re-fetched from. */
   sourceLocation: string | null;
   /** The build manifest the version is bound to; null serves live. */
   manifestPath: string | null;
   /**
    * A host has bound the version to a manifest that bound, or built it (a
    * run with `buildInstructions`). Its binding is then the host's: with no
    * manifest it serves live, never this server's own run store. Never
    * cleared.
    */
   hostOwned: boolean;
   /**
    * `hash_mismatch`: the version's folder went missing and its location no
    * longer hashes to what was published, so it is not fetched again until
    * the version is placed again (a publish of the same content). Absent or
    * null otherwise.
    */
   restoreStatus?: VersionRestoreStatus | null;
   /** Taken out of service: never loaded or served. */
   archived: boolean;
   archivedAt: Date | null;
   /** When it last became the package's `latest`. */
   promotedAt: Date | null;
   /** When it last stopped being the package's `latest`. */
   demotedAt: Date | null;
   /** The description from the version's own publisher.json. */
   description: string | null;
   gitCommitSha: string | null;
   gitRef: string | null;
   createdAt: Date;
   updatedAt: Date;
   /** Each update adds 1; v1's ETag, and the If-Match a write names. */
   revision: number;
   /**
    * The server's order of the package's versions: a publish takes the
    * package's highest plus one. Null on a row the release before inserted
    * after a rollback: that row keeps no number, and the next publish takes
    * the highest the package has.
    */
   seq: number | null;
   /** What made the version (docs/publisher-v1.md, the versions table). */
   origin: VersionOrigin;
   /** The version this one was made from; null for a publish. */
   parentVersion: string | null;
   /** Kept by retention whatever its age. */
   pinned: boolean;
}

/** What a publish records; the rest of a Version is set by the registry. */
export type NewVersion = Pick<
   Version,
   | "versionId"
   | "environmentId"
   | "packageName"
   | "dirName"
   | "contentHash"
   | "sourceLocation"
   | "manifestPath"
   | "description"
> &
   /** Whether the publish bound a host manifest; false when absent. */
   Partial<Pick<Version, "hostOwned">>;

/**
 * Decides, from the package's current `latest` (null when it has none),
 * whether a version should become `latest`. Evaluated inside the registry
 * transaction, so the `latest` it sees is the one the write replaces.
 */
export type PromoteRule = (currentLatest: string | null) => boolean;

export interface ConnectionRecord {
   id: string;
   environmentId: string;
   name: string;
   type: "bigquery" | "postgres" | "duckdb" | "mysql" | "snowflake" | "trino";
   config: Record<string, unknown>;
   createdAt: Date;
   updatedAt: Date;
   /** Each update adds 1; v1's ETag, and the If-Match a write names. */
   revision: number;
}

/**
 * A warehouse materialization builds write to and materialized queries are
 * served from. Stored apart from {@link ConnectionRecord} because it is not one: it is
 * never resolvable by name from a model, and its name lives in its own namespace
 * (so a row here and a connection row may share a name and mean two different
 * warehouses). `type` is a plain string rather than a union because the set of
 * warehouses a destination may be is enforced where destinations are validated,
 * not by the store.
 */
export interface StorageDestination {
   id: string;
   environmentId: string;
   name: string;
   type: string;
   config: Record<string, unknown>;
   createdAt: Date;
   updatedAt: Date;
   /** Each update adds 1; v1's ETag, and the If-Match a write names. */
   revision: number;
}

export interface Materialization {
   id: string;
   environmentId: string;
   packageName: string;
   status: MaterializationStatus;
   /**
    * Build output. Null until the tables are built (MANIFEST_ROWS_READY), and
    * on a run that failed or was cancelled before then. A run interrupted at
    * MANIFEST_ROWS_READY ends FAILED with it (`failInterrupted`).
    */
   manifest: BuildManifestResult | null;
   startedAt: Date | null;
   completedAt: Date | null;
   error: string | null;
   metadata: Record<string, unknown> | null;
   /** The package version the run built; null for a package with none. */
   version: string | null;
   createdAt: Date;
   updatedAt: Date;
   /**
    * The lease a non-terminal run holds, `<hostname>:<pid>:<bootId>` and
    * when it lapses unless renewed. Null on a run written by a release
    * without leases. Internal: no API response carries them.
    */
   leaseOwner?: string | null;
   leaseExpiresAt?: Date | null;
}

/** The error a run the store's open sweep settles is FAILED with. */
export const INTERRUPTED_RUN_ERROR =
   "Interrupted: the server restarted during this run";

/** The error a run the lease sweep settles is FAILED with. */
export const LEASE_EXPIRED_RUN_ERROR =
   "Interrupted: the run stopped renewing its lease and was failed so its slot is free";

/**
 * Whether a sweep settled `m`: the open sweep (its process died mid-run) or
 * the lease sweep (it stopped renewing its lease). Its tables are reclaimed
 * the next time its package's build plan is derived
 * (Reclaimer.reclaimSweptRunTables), never by the sweep.
 */
export function isSweptRun(m: Materialization): boolean {
   return (
      m.status === "FAILED" &&
      (m.error === INTERRUPTED_RUN_ERROR || m.error === LEASE_EXPIRED_RUN_ERROR)
   );
}

/** Narrows a materialization listing to one version's runs. */
export interface MaterializationListOptions {
   limit?: number;
   offset?: number;
   /** Only the runs that built this version. */
   version?: string;
   /** With `version`: also the runs from before any version existed. */
   includeUnversioned?: boolean;
}

/**
 * The durable boundary of one incrementally-refreshed source lineage: the
 * EXCLUSIVE upper end of the watermark range its serving table is known to
 * contain. A delta run starts exactly here and advances it only after its DML
 * commits, so a crash in between costs a repeated (idempotent) range rather than
 * a gap.
 *
 * The declarations are recorded, not merely described. A change to `watermark=`
 * or `merge_key=` changes the DML the publisher would issue WITHOUT moving the
 * source's content address, so the address cannot detect it; comparing these
 * against the plan's current declaration is what forces a re-seed instead of a
 * delta computed under one set of rules being applied under another.
 */
export interface IncrementalLedgerEntry {
   environmentId: string;
   /** Whoever last advanced this boundary. Recorded, not part of the key. */
   packageName: string;
   /**
    * The source's content address, as of the build that last advanced this
    * boundary. Recorded, not part of the key — and therefore COMPARED on read
    * (see ledgerLineageMismatch), because a table whose definition changed keeps
    * its name in a standalone publisher and a delta must not be applied across
    * that change.
    */
   sourceEntityId: string;
   /**
    * Canonical scalar text of the boundary (ISO-8601 for temporal types,
    * decimal for numbers, the value itself for strings) — NOT a pre-rendered
    * literal, because a boundary outlives any one statement's spelling of it and
    * has to be COMPARED to the next run's frontier, not just pasted into SQL.
    */
   coveredThroughValue: string;
   /** The watermark's Malloy type, which decides how the value is rendered. */
   coveredThroughType: string;
   /**
    * Which rule placed the boundary (domain/watermark.ts, `markRule`);
    * absent, reported as `unknown`, for one an earlier release recorded.
    */
   markRule?: MarkRule;
   /** The `watermark=` dimension the boundary was computed over. */
   watermarkDimension: string;
   /** The `merge_key=` dimensions, in declared order; empty for range replace. */
   mergeKeyDimensions: string[];
   derivedStrategy: IncrementalStrategy;
   /**
    * The table the boundary is a fact about. With `environmentId` and
    * `connectionName` this is the row's KEY, which is what makes a boundary
    * survive a package being presented under a different (version-qualified)
    * name between refreshes.
    */
   physicalTableName: string;
   connectionName: string;
   /**
    * The storage destination the table lives in, absent when it lives in
    * `connectionName`'s own warehouse. Part of the table's identity: a
    * destination and a connection are separate namespaces that may share a name,
    * and a source keeps its physical name when it moves between them.
    */
   storageDestinationName?: string;
   /** Audit: which run last advanced this boundary, and when. */
   advancedByMaterializationId: string | null;
   advancedAt: Date;
   createdAt: Date;
}

/**
 * Which physical table a boundary belongs to. Three fields rather than two
 * because where a table LIVES is not implied by the connection that computes it:
 * a `storage=` source is read from its warehouse and materialized into a
 * destination, so the pair (connection, table) does not identify it.
 */
export interface LedgerTableIdentity {
   /** The connection whose SQL computes the table's rows. */
   connectionName: string;
   /** The storage destination holding it, absent when database. */
   storageDestinationName?: string;
   /** The table's logical (unquoted) name, as the manifest reports it. */
   physicalTableName: string;
}

export interface MaterializationUpdate {
   status?: MaterializationStatus;
   manifest?: BuildManifestResult | null;
   startedAt?: Date;
   completedAt?: Date;
   error?: string | null;
   metadata?: Record<string, unknown> | null;
}
