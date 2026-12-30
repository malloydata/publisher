// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type {
   BuildManifestResult,
   MaterializationStatus,
} from "../service/materialization/domain/types";
import type { CatalogQueries } from "./catalog_driver";
import type { RevisionedWrite } from "./revision";
import type { ConnectionRecord } from "./records/connection";
import type { EnvironmentRecord } from "./records/environment";
import type {
   LastCompile,
   PackageListRecord,
   ReadOutcome,
} from "./records/last_compile";
import type { PackageRecord } from "./records/package";
import type { StorageDestination } from "./records/storage_destination";
import type { SyncInput, SyncRecord } from "./records/sync";
import type { CredentialInput, CredentialRecord } from "./records/credential";
import type {
   NewVersion,
   Version,
   VersionRestoreStatus,
} from "./records/version";

// The stored records live in storage/records/; re-exported for the store's
// callers.
export type { ConnectionRecord } from "./records/connection";
export type { EnvironmentRecord } from "./records/environment";
export type {
   LastCompile,
   PackageListRecord,
   ReadOutcome,
} from "./records/last_compile";
export type { PackageRecord } from "./records/package";
export type { StorageDestination } from "./records/storage_destination";
export type { SyncInput, SyncRecord } from "./records/sync";
export type { CredentialInput, CredentialRecord } from "./records/credential";
export type {
   NewVersion,
   Version,
   VersionOrigin,
   VersionRestoreStatus,
} from "./records/version";

// The materialization domain types live in service/materialization/domain/types.ts;
// the ones the store's callers import from here are re-exported.
export type {
   BuildManifestResult,
   ManifestEntry,
   MaterializationStatus,
} from "../service/materialization/domain/types";

/**
 * A published version's input contract as `version_contracts` keeps it
 * (docs/inputs.md, section 2): the contract a load captured, for the content
 * it was captured from, and where the version's host keeps one.
 */
export interface StoredVersionContract {
   contentHash: string | null;
   /** The machine form, JSON. */
   contract: string | null;
   contractLocation: string | null;
}

/** A contract a version's publish load captured, as `version_contracts` keeps it. */
interface CapturedVersionContract {
   /** The machine form, JSON. */
   contract: string;
}

/** A version's whole contract: every input its compiles read, written once for its content. */
export interface WholeVersionContract {
   /** The contract, JSON. */
   text: string;
   /** The `compileInputsHash` of every schema the version's compiles were given. */
   inputsHash: string;
   /** When it was captured; null for a text that a 0.30.x server wrote, which says it itself. */
   capturedAt: Date | null;
   /** What its capture asked for beside its inputs, JSON (service/inputs/capture_requests.ts). */
   requests?: string;
}

/** A {@link WholeVersionContract} as the store holds it. */
export interface KeptVersionContract
   extends Pick<WholeVersionContract, "inputsHash" | "capturedAt"> {
   /** The contract file, byte for byte (service/address/contract_file.ts). */
   file: string;
   /** The file's hash. */
   hash: string;
   /** Whether the version's host named it; false: this server captured it. */
   named: boolean;
}

/** A contract file that a version's host named. */
export interface NamedVersionContract {
   /** The file's exact text. */
   file: string;
   /** The hash of the file's bytes. */
   hash: string;
   /** Where it is, with no signature. */
   location: string;
   /** The `compileInputsHash` of its schemas; null when it lacks one the version reads, so that it is not whole. */
   inputsHash: string | null;
}

/** What a publish knows of the version's contract, for the transaction that writes its row. */
export interface PublishedContract {
   /** Where its host keeps it, when its file was not read, or is not the one that counts. */
   contractLocation?: string;
   /** As a release before 0.31.0 keeps it. */
   capturedContract?: CapturedVersionContract;
   /** The file that its host names, as it was read. */
   namedContract?: NamedVersionContract;
   /** The contract that this server captured whole. */
   wholeContract?: WholeVersionContract;
   /** Of a capture that is not whole. */
   captureRequests?: string;
}

/** What a host binds a version to. */
export interface VersionBindWrite
   extends Omit<PublishedContract, "capturedContract"> {
   manifestPath: string | null;
   /** The bind marks the version as a host's. False leaves it as it is. */
   hostOwned: boolean;
   /** The package's own description, which the same request sets. */
   packageDescription?: string;
   /** It becomes the package's `latest` when there is none. */
   isLatestIfNone?: boolean;
}

/** What a version's last binding check found, as `version_input_checks` keeps it. */
export interface StoredVersionInputChecks {
   /** The content the check was of. */
   contentHash: string | null;
   /** JSON (service/inputs/check_state.ts). */
   checkState: string;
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
   /** The version's whole contract, or null while it has none for its content. */
   getWholeVersionContract?(
      environmentId: string,
      packageName: string,
      versionId: string,
   ): Promise<KeptVersionContract | null>;
   /**
    * Which contract the version has, whole or not, and where. The same text as
    * long as that stays, also where a capture's requests change.
    */
   getContractMark?(
      environmentId: string,
      packageName: string,
      versionId: string,
   ): Promise<string>;
   /**
    * Keep `contract` as the version's, unless it has one: that one is never
    * changed, and is what this answers. Null, and nothing written, when the
    * version is gone or no longer has `contentHash`, or when `over`, the mark
    * of the contract that this one was made from, is no longer its mark.
    */
   keepWholeVersionContract?(
      environmentId: string,
      packageName: string,
      versionId: string,
      contentHash: string,
      contract: WholeVersionContract,
      over?: string,
   ): Promise<KeptVersionContract | null>;
   /** What a version's last capture asked for, JSON; null when none is kept for its content. */
   getCaptureRequests?(
      environmentId: string,
      packageName: string,
      versionId: string,
   ): Promise<string | null>;
   /**
    * Keep them for a version with no whole contract. A file that its host named,
    * and that is not whole, stays. False, and nothing written, for any other
    * version, one that is gone or has other content, or whose mark is not `over`.
    */
   putCaptureRequests?(
      environmentId: string,
      packageName: string,
      versionId: string,
      contentHash: string,
      requests: string,
      over?: string,
   ): Promise<boolean>;
   /**
    * Record the file that the version's host named, in place of any contract
    * it had, with its location. The old column stays as it is: it is what a
    * 0.30.x server captured or was given. False, and nothing written, when
    * the version is gone or no longer has `contentHash`.
    */
   nameVersionContract?(
      environmentId: string,
      packageName: string,
      versionId: string,
      contentHash: string,
      named: NamedVersionContract,
   ): Promise<boolean>;
   getVersionInputChecks(
      environmentId: string,
      packageName: string,
      versionId: string,
   ): Promise<StoredVersionInputChecks | null>;
   /** Kept only while the version is registered with `contentHash`. */
   putVersionInputChecks(
      environmentId: string,
      packageName: string,
      versionId: string,
      checks: StoredVersionInputChecks,
   ): Promise<void>;
}

/**
 * What checks found of one input of a connection, as `input_observations`
 * keeps it. `checkedAt` equal to `lastAttempt` says that the last check
 * finished; finished with no schema, that it found no table.
 */
export interface StoredInputObservation {
   environmentId: string;
   connectionName: string;
   /** A digest (service/address/input_key.ts), never a path or an SQL text. */
   inputKey: string;
   connectionIdentity: string;
   readerVersion: number;
   lastAttempt: Date;
   checkedAt: Date | null;
   /** JSON: column names and types, and nothing else. */
   observedSchema: string | null;
   changedAt: Date | null;
}

/** The store of input observations; a repository without one keeps none. */
export interface InputObservationStore {
   listInputObservations(): Promise<StoredInputObservation[]>;
   /**
    * Written together, each over the row before it unless that one has a
    * later `lastAttempt`; not for an environment that is gone.
    */
   putInputObservations(rows: readonly StoredInputObservation[]): Promise<void>;
}

/** What a version is bound to, as `version_bindings` keeps it. */
export interface StoredVersionBinding {
   /** The content the row is of. */
   contentHash: string;
   /** The location, with no query, and the digest of the manifest whose tables it holds. */
   manifestPath: string | null;
   manifestDigest: string | null;
   /** JSON with a format number, and no credential (service/extracts/extract_places.ts). */
   binding: string;
}

/** The store of version bindings; a repository without one keeps none. */
export interface VersionBindingStore {
   getVersionBinding(
      environmentId: string,
      packageName: string,
      versionId: string,
   ): Promise<StoredVersionBinding | null>;
   /** Every version's, of every environment. */
   listVersionBindings(): Promise<Pick<StoredVersionBinding, "binding">[]>;
   /** Whether it was written: only while the version is registered with `contentHash`. */
   putVersionBinding(
      environmentId: string,
      packageName: string,
      versionId: string,
      binding: StoredVersionBinding,
   ): Promise<boolean>;
}

export interface ResourceRepository
   extends Partial<VersionContractStore>,
      Partial<VersionBindingStore>,
      Partial<InputObservationStore> {
   // Environments
   listEnvironments(): Promise<EnvironmentRecord[]>;
   getEnvironmentById(id: string): Promise<EnvironmentRecord | null>;
   getEnvironmentByName(name: string): Promise<EnvironmentRecord | null>;
   /** `id`, when given, is the new row's: a create records it before its row (#2345). */
   createEnvironment(
      environment: Omit<
         EnvironmentRecord,
         "id" | "createdAt" | "updatedAt" | "revision"
      > & { id?: string },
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
    * description, each list it carried as that list's desired state, and its
    * syncs and credentials (environment_change.ts). Nothing it did not carry
    * is read or written, and a step that fails undoes the others. Answers the
    * credentials it changed as {@link updateCredentials} does, and as `owned`
    * the storage destinations of a `configured` change that may build into a
    * schema some package's pipelines own, read in that transaction: saved, for
    * the caller to leave out of what it serves.
    */
   applyEnvironmentChange(
      environmentId: string,
      change: EnvironmentChange,
   ): Promise<{ owned: OwnedDestination[]; credentials: string[] }>;
   /** Those of `destinations` that may build into a schema some package's pipelines own, of any environment. */
   listOwnedDestinations(
      destinations: readonly NamedSettings[],
   ): Promise<OwnedDestination[]>;
   /**
    * A row for the package if it has none, and nothing otherwise: it never
    * writes over a row, a versioned package's included.
    */
   ensurePackage(environmentId: string, name: string): Promise<void>;

   // Package lists (PackageListRepository)
   /** What every package list answers: each package's row and its latest version's. */
   listPackageEntries(environmentId: string): Promise<PackageListRecord[]>;
   /** Record how a version's compile ended, for the content it compiled. */
   recordVersionCompile(
      environmentId: string,
      packageName: string,
      version: { versionId: string; contentHash: string },
      compile: LastCompile | ReadOutcome,
   ): Promise<void>;
   /**
    * Record how a compile of a package with no version ended, holding its
    * lock. A success creates its row if it has none; a failure of a package
    * with no row is kept as a failed first publish.
    */
   recordPackageCompile(
      environmentId: string,
      packageName: string,
      compile: LastCompile | (ReadOutcome & { result: "unread" }),
      facts?: { location?: string; description?: string },
   ): Promise<void>;
   /**
    * Record that a package's first publish failed, on the row it has or as a
    * failed first publish; nothing when it has versions.
    */
   recordFailedFirstPublish(
      environmentId: string,
      packageName: string,
      compile: (LastCompile | ReadOutcome) & { result: "failed" | "unread" },
      location: string | null,
   ): Promise<void>;
   /**
    * Forget a failed first publish of a package with no row. `within` runs on
    * the same transaction, after the delete.
    */
   deleteFailedFirstPublish(
      environmentId: string,
      packageName: string,
      within?: (tx: CatalogQueries) => Promise<void>,
   ): Promise<void>;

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
    * record tagged with its name.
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
    * a row. `contractLocation`, when given, is recorded as where the
    * version's host keeps its input contract, in the same transaction: a
    * placement that names one never commits without it (docs/inputs.md, §2).
    * `capturedContract`, when given, is the contract the publish's load
    * captured, for the version's content, written in the same transaction:
    * a version never serves with no baseline, which its next load would
    * capture from the warehouse as it is then. The version's `lastCompile`
    * is written with its row, and a failed first publish of the package is
    * forgotten in the same transaction.
    */
   commitPublish(
      version: NewVersion,
      promote: PromoteRule,
      options?: {
         createPackage?: boolean;
         packageDescription?: string | null;
      } & PublishedContract,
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
    * Writes what a host binds the version to, all of it or nothing. Undefined, and
    * nothing written, unless it is in service with `contentHash`. `promoted`: it
    * became the package's `latest`.
    */
   bindVersion(
      environmentId: string,
      packageName: string,
      versionId: string,
      contentHash: string,
      bind: VersionBindWrite,
   ): Promise<{ version: Version; promoted: boolean } | undefined>;
   /**
    * Record the version's manifest. Leaves who owns the version as it is.
    */
   setVersionManifestPath(
      environmentId: string,
      packageName: string,
      versionId: string,
      manifestPath: string | null,
   ): Promise<Version>;
   /**
    * Mark a version host-owned (`Version.hostOwned`): a host bound it to a
    * manifest that bound, or built it. Writes its owner `host:legacy` (v0's
    * implicit adopt) unless a host owns it already. Never cleared on v0. A
    * version with no row (yet) is left alone.
    */
   markVersionHostOwned(
      environmentId: string,
      packageName: string,
      versionId: string,
   ): Promise<void>;
   /**
    * Record the file manifest (`Version.fileManifest`) of a version that has
    * none; one it has is never replaced.
    */
   setVersionFiles(
      environmentId: string,
      packageName: string,
      versionId: string,
      fileManifest: string,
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

   // Syncs, keyed by the id of the environment that holds them; the
   // environment's cascade removes them.
   listSyncs(environmentId: string): Promise<SyncRecord[]>;
   /** Reads no secret, unlike {@link listSyncs}. */
   listSyncNames(environmentId: string): Promise<string[]>;
   getSync(environmentId: string, name: string): Promise<SyncRecord | null>;
   /** Reads the environment's syncs and writes the list `decide` returns, in one transaction; answers the list as written, or undefined when the environment has no row. */
   updateSyncs(
      environment: string,
      decide: (current: SyncRecord[]) => SyncInput[],
   ): Promise<SyncRecord[] | undefined>;

   // Credentials, keyed by the id of the environment that holds them; the
   // environment's cascade removes them.
   listCredentials(environmentId: string): Promise<CredentialRecord[]>;
   /** Reads the environment's credentials and writes the list `decide` returns, in one transaction; answers the names it added, removed or changed, or undefined when the environment has no row. */
   updateCredentials(
      environment: string,
      decide: (current: CredentialRecord[]) => CredentialInput[],
   ): Promise<string[] | undefined>;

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
   /**
    * The newest host fence a run of the package carried, or
    * undefined when none was fenced.
    */
   newestMaterializationHostFence(
      environmentId: string,
      packageName: string,
   ): Promise<number | undefined>;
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
    * written. With `whileLatest`, also only while the run's package's
    * `latest` is that version or unset, read in the same statement and
    * atomic against a concurrent move of it.
    */
   updateMaterializationFrom(
      id: string,
      updates: MaterializationUpdate,
      fromStatuses: readonly MaterializationStatus[],
      whileLatest?: string,
   ): Promise<Materialization | null>;
   /**
    * Extend the lease of a run this process owns, while the run is still
    * active: false when it is not (it was stopped, failed by a sweep, or is
    * gone), so its owner knows to stop.
    */
   renewMaterializationLease(id: string): Promise<boolean>;
   deleteMaterialization(id: string): Promise<void>;
   /**
    * The highest generation any run of the package recorded writing at each
    * address (`stored_generation_marks`, raised with the record that names
    * it and kept when the record is deleted): what a standalone run mints
    * past beside its run history (docs/design/stored-generations.md, W5).
    */
   listStoredGenerationMarks(
      environmentId: string,
      packageName: string,
   ): Promise<{ address: string; generation: number }[]>;
   /**
    * Write one target's row (insert, or update the row of the same run and
    * source entity). Throws when the store does not take it: the build does
    * not take the step the phase guards.
    */
   writeMaterializationTarget(write: MaterializationTargetWrite): Promise<void>;
   /** Write several targets' first rows in one transaction. */
   writeMaterializationTargets(
      writes: readonly MaterializationTargetWrite[],
   ): Promise<void>;
   /**
    * The newest `swapped` target with an entry for `generation` of the build
    * at `address` into `physicalTableName`, in environment `environmentId`,
    * of any host-instructed run but `excludeRunId`: what proves a re-sent instruction was
    * already built. Null when there is none.
    */
   findSwappedMaterializationTarget(query: {
      environmentId: string;
      address: string;
      generation: number;
      physicalTableName: string;
      excludeRunId: string;
   }): Promise<MaterializationTarget | null>;
   /**
    * Replace the statement handles of one target's row, its phase kept:
    * where a statement of its build runs, learned once the phase is written.
    */
   writeMaterializationTargetHandles(
      key: Pick<
         MaterializationTargetWrite,
         "materializationId" | "sourceEntityId" | "physicalTableName"
      >,
      handles: StatementHandles,
   ): Promise<void>;
   /**
    * The targets of environment `environmentId` at `physicalTableName` that
    * owe tables to the warehouse (`owes` not empty), of any run.
    */
   listOwingMaterializationTargets(query: {
      environmentId: string;
      physicalTableName: string;
   }): Promise<MaterializationTarget[]>;
   /** A run's targets, by source entity and table. */
   listMaterializationTargets(
      materializationId: string,
   ): Promise<MaterializationTarget[]>;
   /**
    * Make `packageName` the owner of a lake schema that has none, or whose
    * owner is still `released`, a package of the same environment, and answer
    * who owns it afterwards. A schema another environment owns stays its. Null,
    * with no owner recorded, when it has none and `takeUnowned` is false or a
    * stored storage destination, of any environment, may build into it. The
    * write itself compares the owner, so a claim whose `released` no longer
    * owns the schema changes nothing and answers the owner of now.
    */
   claimSchema(claim: SchemaClaim): Promise<SchemaClaimHolder | null>;
   /** The package that owns a lake schema now, in whichever environment, or null when none does: an owner whose environment is gone owns nothing. */
   getSchemaOwner(key: SchemaKey): Promise<SchemaOwner | null>;
   /** Every lake schema the environment's packages own. */
   listOwnedSchemas(environmentId: string): Promise<OwnedSchema[]>;
   /** Forget the schema's owner, if it is still `holder`. */
   releaseSchema(key: SchemaKey, holder: SchemaClaimHolder): Promise<void>;
   /** Whether a stored storage destination, of any environment, may build into the schema: one whose catalog its settings do not tell counts by schema name alone. */
   isDestinationSchema(key: SchemaKey): Promise<boolean>;
}

/** A lake schema some package of one environment owns. */
export interface OwnedSchema extends SchemaKey {
   packageName: string;
}

/** Where a storage destination builds. No catalog when its settings do not tell which: it may then be any. */
export interface DestinationSchema {
   catalog?: CatalogHash;
   /** In lower case. */
   schemaName: string;
}

/** Where a storage destination of these settings builds; undefined when it is no lake. The service layer's rule (destination_overlap.ts), given to the store so it imports none of it. */
export type DestinationPlaceOf = (
   config: Record<string, unknown>,
) => DestinationSchema | undefined;

/** Who a schema's row names: a package, in the environment of this id. */
export interface SchemaClaimHolder {
   environmentId: string;
   packageName: string;
}

/** The package that owns a schema. */
export interface SchemaOwner extends SchemaClaimHolder {
   environmentName: string;
}

declare const catalogHashBrand: unique symbol;

/**
 * A lake catalog, the same through any connection on it: the digest of its
 * catalog database and metadata schema. Only `catalogHash`
 * (ducklake_inlining.ts) makes one.
 */
export type CatalogHash = string & { readonly [catalogHashBrand]: true };

/** One schema of a lake catalog, as `schema_claims` is keyed. */
export interface SchemaKey {
   catalog: CatalogHash;
   /** Matched whatever its case, as DuckLake matches it. */
   schemaName: string;
}

/** A claim to own {@link SchemaKey} for one package. */
export interface SchemaClaim extends SchemaKey, SchemaClaimHolder {
   /** The owner, a package of the same environment, the caller read and proved no longer declares the schema. */
   released?: string;
   /** Whether the claim may take a schema with no owner. */
   takeUnowned: boolean;
}

/** A named entry of a connection or destination list, as its row stores it. */
export interface NamedSettings {
   name: string;
   type: string;
   config: Record<string, unknown>;
}

/** A storage destination that may build into a schema some package's pipelines own. */
export interface OwnedDestination {
   name: string;
   /** The rest of a sentence its name opens: the schema, never whose it is. */
   reason: string;
}

/** What one environment request changed; an absent field was not carried. */
export interface EnvironmentChange {
   description?: string;
   connections?: readonly NamedSettings[];
   storageDestinations?: readonly NamedSettings[];
   /** The syncs `updateSyncs` takes: the environment's whole list, decided from what the transaction reads. */
   syncs?: (current: SyncRecord[]) => SyncInput[];
   /** The credentials `updateCredentials` takes: the environment's whole list, decided from what the transaction reads. */
   credentials?: (current: CredentialRecord[]) => CredentialInput[];
   /**
    * Whether a list carried is its desired state, deleting the rows it does
    * not hold (the default), or entries to write over rows of the same name
    * and nothing more: a list known to be partial, such as the config
    * standing in for a missing directory, must not delete what it lacks.
    */
   prune?: { connections?: boolean; storageDestinations?: boolean };
   /** Save a storage destination that may build into a schema some package's pipelines own and answer it, rather than refuse the change: for lists from a configuration load, which has no caller to refuse ({@link ResourceRepository.applyEnvironmentChange}). */
   configured?: boolean;
}

/**
 * Decides, from the package's current `latest` (null when it has none),
 * whether a version should become `latest`. Evaluated inside the registry
 * transaction, so the `latest` it sees is the one the write replaces.
 */
export type PromoteRule = (currentLatest: string | null) => boolean;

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
   /**
    * What started the run (`materializations.trigger`): `on_demand`,
    * `scheduler`, and so on. The run's control fields are read from their
    * columns; `metadata` still carries a copy for the release before, which
    * reads it there (#2852). Null on a run that recorded none.
    */
   trigger: string | null;
   /** `auto` (its own tables) or `orchestrated` (a host's instructions). */
   mode: string | null;
   /** `version` or `package`: whose tables a version's run builds. */
   scope: string | null;
   createdAt: Date;
   updatedAt: Date;
   /**
    * Each change of the run adds 1 (a lease renewal is not one); v1's ETag.
    */
   revision: number;
   /**
    * The lease a non-terminal run holds, `<hostname>:<pid>:<bootId>` and
    * when it lapses unless renewed. Null on a run written by a release
    * without leases. Internal: no API response carries them.
    */
   leaseOwner?: string | null;
   leaseExpiresAt?: Date | null;
}

/**
 * Where a run's build of one table has got to, each written before the
 * warehouse step it guards (docs/local-state.md, "What a run records as it
 * builds"):
 * - `planned`: the run means to build it, and has written nothing;
 * - `building`: its statement that writes may be running (a staging CTAS,
 *   a delta, an extract generation's write);
 * - `built`: the staging table is complete and its contract read;
 * - `swapping`: the swap onto the served name may be under way;
 * - `swapped`: the served name holds this build (`entry` says what it is);
 * - `failed`: the build stopped; the served name holds what it held before;
 * - `parked`: a settle of a cut-short swap (cut_swap.ts) is moving the table
 *   at the served name aside to this run's scratch name, then putting a
 *   backup back; `owes` names both. Written before the first rename, so a
 *   boot after a crash between them finishes it (target_repair.ts). Never
 *   on the wire: the run routes answer it as `swapping`.
 */
export type MaterializationTargetPhase =
   | "planned"
   | "building"
   | "built"
   | "swapping"
   | "swapped"
   | "failed"
   | "parked";

/**
 * Where a build's warehouse statements run, so a statement a dead process
 * left running can be found: the connection, and where the warehouse names
 * the statement, its handle.
 */
export interface StatementHandles {
   connectionName: string;
   [handle: string]: unknown;
}

/** One table a run builds, as `materialization_targets` keeps it. */
export interface MaterializationTarget {
   materializationId: string;
   sourceEntityId: string;
   environmentId: string;
   /** `stored` (a table swapped onto its name) or `extract` (a generation's own table). */
   kind: "stored" | "extract";
   /** The address the build is at, which its generation counts at. */
   address: string;
   generation: number | null;
   physicalTableName: string;
   /** The name a stored build writes before its swap; null for an extract or a delta. */
   stagingTableName: string | null;
   phase: MaterializationTargetPhase;
   statementHandles: StatementHandles | null;
   /** The manifest entry, once swapped. */
   entry: Record<string, unknown> | null;
   /** The range an incremental delta applies, recorded before it runs. */
   deltaRange: Record<string, unknown> | null;
   /**
    * Tables the build left in the warehouse that a later repair or re-send
    * must settle; empty or null when it owes none.
    */
   owes: string[] | null;
   /**
    * When the row last changed: a phase or a statement handle written, or a
    * renewal of the run's lease while the target is `building`, `built`,
    * `swapping` or `parked`. That renewal shows the process running the
    * build is alive and holds the run, not that its statement is advancing.
    */
   updatedAt: Date;
   /**
    * When the target first entered `building`, never overwritten; null
    * before then, and on a row a release without the column wrote.
    */
   startedAt: Date | null;
}

/**
 * A write of one target's row: its key (the run, the source entity and the
 * table), its phase and the fields that phase learned. A field left out
 * keeps what the row holds; the first write of a row must name `kind` and
 * `address`.
 */
export type MaterializationTargetWrite = Pick<
   MaterializationTarget,
   | "materializationId"
   | "sourceEntityId"
   | "physicalTableName"
   | "environmentId"
   | "phase"
> &
   Partial<
      Pick<
         MaterializationTarget,
         | "kind"
         | "address"
         | "generation"
         | "stagingTableName"
         | "statementHandles"
         | "entry"
         | "deltaRange"
         | "owes"
      >
   >;

/**
 * Set (`true`) in the metadata of a deleted version's run that still owes
 * the drop of a table when a publish of the same version id begins
 * (Reclaimer.reclaimOwedNow): the publish keeps that run rather than clear
 * it with the deleted version's other runs, so a later reclaim of the
 * version drops the table, and it is never left with no record naming it.
 */
export const OWES_DROPS_KEY = "owesDrops";

/** The error a run the store's open sweep settles is FAILED with. */
export const INTERRUPTED_RUN_ERROR =
   "Interrupted: the server restarted during this run";

/** The error a run the lease sweep settles is FAILED with. */
export const LEASE_EXPIRED_RUN_ERROR =
   "Interrupted: the run stopped renewing its lease and was failed so its slot is free";

/**
 * The error a run this process's shutdown interrupted is FAILED with: the
 * shutdown aborted it and it unwound before the store closed.
 */
export const SHUTDOWN_INTERRUPTED_RUN_ERROR =
   "Interrupted: the server shut down";

/**
 * The code an interrupted run records in its metadata (`errorCode`), beside
 * `errorRetryable: true`: a run settled by a sweep or by its own process's
 * shutdown ({@link isSweptRun}), whose failure says nothing of its inputs,
 * so building it again can succeed. Not CANCELLED, which says someone asked
 * for it to stop.
 */
export const RUN_INTERRUPTED_CODE = "RUN_INTERRUPTED";

/**
 * The code a run that resumed an interrupted one records once it is
 * interrupted in turn, beside `errorRetryable: false`: a run is resumed at
 * most once (run_resume.ts), so a second interruption ends the chain.
 */
export const RUN_INTERRUPTED_REPEATEDLY_CODE = "RUN_INTERRUPTED_REPEATEDLY";

/** What an interrupted run's metadata gains as it is settled. */
export const INTERRUPTED_RUN_METADATA = {
   errorCode: RUN_INTERRUPTED_CODE,
   errorRetryable: true,
} as const;

/**
 * The code a run records in its metadata (`errorCode`), beside
 * `errorRetryable: false`, when `materialization.runTimeoutSeconds` ended
 * it: FAILED, not CANCELLED, which says someone asked for it to stop. A
 * scheduled run's retry is its schedule's next instant. A run's code, not an
 * HTTP reason: no request is answered with it.
 */
export const RUN_TIMED_OUT_CODE = "RUN_TIMED_OUT";

/**
 * Whether `m` was settled because its process went away mid-run: the open
 * sweep (its process died), the lease sweep (it stopped renewing its lease),
 * or its own process's shutdown (aborted, and unwound before the store
 * closed). Its tables are reclaimed the next time its package's build plan
 * is derived (Reclaimer.reclaimSweptRunTables), never by what settled it.
 */
export function isSweptRun(m: Materialization): boolean {
   return (
      m.status === "FAILED" &&
      (m.error === INTERRUPTED_RUN_ERROR ||
         m.error === LEASE_EXPIRED_RUN_ERROR ||
         m.error === SHUTDOWN_INTERRUPTED_RUN_ERROR)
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

export interface MaterializationUpdate {
   status?: MaterializationStatus;
   manifest?: BuildManifestResult | null;
   startedAt?: Date;
   completedAt?: Date;
   error?: string | null;
   metadata?: Record<string, unknown> | null;
}
