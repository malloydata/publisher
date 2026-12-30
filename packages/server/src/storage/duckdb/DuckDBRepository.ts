// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type {
   DestinationPlaceOf,
   ResourceRepository,
} from "../DatabaseInterface";
import { ConnectionRepository } from "./ConnectionRepository";
import { CredentialRepository } from "./CredentialRepository";
import type { CatalogDriver } from "../catalog_driver";
import { EnvironmentRepository } from "./EnvironmentRepository";
import {
   applyEnvironmentChange,
   ownedDestinations,
} from "./environment_change";
import { StorageDestinationRepository } from "./StorageDestinationRepository";
import { SchemaClaimRepository } from "./SchemaClaimRepository";
import { SyncRepository } from "./SyncRepository";
import { MaterializationTargetRepository } from "./MaterializationTargetRepository";
import { MaterializationRepository } from "./MaterializationRepository";
import { createRunLeasePolicy, type RunLeasePolicy } from "./run_lease";
import { PackageListRepository } from "./PackageListRepository";
import { PackageRepository } from "./PackageRepository";
import { RunHistoryCache } from "./RunHistoryCache";
import { InputObservationRepository } from "./InputObservationRepository";
import { VersionBindingRepository } from "./VersionBindingRepository";
import { VersionContractRepository } from "./VersionContractRepository";
import { VersionRepository } from "./VersionRepository";

/**
 * The {@link ResourceRepository} over one DuckDB store: each method delegates
 * to the entity repository that owns its table, except the deletes that
 * cascade across tables.
 */
export function createDuckDBRepository(
   db: CatalogDriver,
   // The lease a run created through this repository holds; a spec's own
   // clock and owner, otherwise this process's.
   lease?: RunLeasePolicy,
   // Where a destination builds. Not given, asking throws: passing one unplaced would let it onto an owned schema.
   placeOf: DestinationPlaceOf = () => {
      throw new Error("This store was not told where a destination builds.");
   },
): ResourceRepository {
   const environments = new EnvironmentRepository(db);
   const packages = new PackageRepository(db);
   const packageLists = new PackageListRepository(db);
   const versions = new VersionRepository(db);
   const contracts = new VersionContractRepository(db);
   const bindings = new VersionBindingRepository(db);
   const observations = new InputObservationRepository(db);
   const connections = new ConnectionRepository(db);
   const syncs = new SyncRepository(db);
   const credentials = new CredentialRepository(db);
   const destinations = new StorageDestinationRepository(db);
   const leasePolicy = lease ?? createRunLeasePolicy();
   const materializations = new MaterializationRepository(db, leasePolicy);
   const targets = new MaterializationTargetRepository(db, () =>
      leasePolicy.now(),
   );
   const schemaClaims = new SchemaClaimRepository(db, placeOf);
   const history = new RunHistoryCache();

   /**
    * `write`, then the history it may have changed is dropped: once the write
    * has completed (a read that began earlier is never kept), and also when it
    * threw, since a write that failed part-way may have landed.
    */
   async function writing<T>(
      write: () => Promise<T>,
      slot?: (
         result: T,
      ) => { environmentId: string; packageName: string } | undefined,
   ): Promise<T> {
      try {
         const result = await write();
         if (slot) {
            const written = slot(result);
            if (written) {
               history.invalidate(written.environmentId, written.packageName);
            }
         } else {
            history.invalidateAll();
         }
         return result;
      } catch (err) {
         history.invalidateAll();
         throw err;
      }
   }

   return {
      listEnvironments: () => environments.listEnvironments(),
      getEnvironmentById: (id) => environments.getEnvironmentById(id),
      getEnvironmentByName: (name) => environments.getEnvironmentByName(name),
      createEnvironment: (environment) =>
         environments.createEnvironment(environment),
      updateEnvironment: (id, updates, options) =>
         environments.updateEnvironment(id, updates, options),
      deleteEnvironment: (id, within) =>
         writing(() => environments.deleteEnvironmentCascade(id, within)),
      applyEnvironmentChange: (environmentId, change) =>
         writing(
            () => applyEnvironmentChange(db, environmentId, change, placeOf),
            // Syncs and credentials hold no run history; only a change carrying more drops it.
            change.description === undefined &&
               change.connections === undefined &&
               change.storageDestinations === undefined
               ? () => undefined
               : undefined,
         ),
      listOwnedDestinations: (destinations) =>
         ownedDestinations(db, destinations, placeOf),
      ensurePackage: (environmentId, name) =>
         writing(() => packages.ensurePackage(environmentId, name)),

      listPackageEntries: (environmentId) => packageLists.list(environmentId),
      recordVersionCompile: (environmentId, packageName, version, compile) =>
         packageLists.recordVersionCompile(
            environmentId,
            packageName,
            version,
            compile,
         ),
      recordPackageCompile: (environmentId, packageName, compile, facts) =>
         packageLists.recordPackageCompile(
            environmentId,
            packageName,
            compile,
            facts,
         ),
      recordFailedFirstPublish: (
         environmentId,
         packageName,
         compile,
         location,
      ) =>
         packageLists.recordFailedFirstPublish(
            environmentId,
            packageName,
            compile,
            location,
         ),
      deleteFailedFirstPublish: (environmentId, packageName, within) =>
         packageLists.deleteFailedFirstPublish(
            environmentId,
            packageName,
            within,
         ),

      listPackages: (environmentId) => packages.listPackages(environmentId),
      getPackageById: (id) => packages.getPackageById(id),
      getPackageByName: (environmentId, name) =>
         packages.getPackageByName(environmentId, name),
      createPackage: (pkg) => packages.createPackage(pkg),
      updatePackage: (id, updates, options) =>
         packages.updatePackage(id, updates, options),
      deletePackage: (id, within) =>
         writing(() => versions.deletePackage(id, within)),
      setPackageDescription: (environmentId, name, description) =>
         packages.setPackageDescription(environmentId, name, description),
      hasPackageRunState: (environmentId, packageName) =>
         materializations.hasAnyForPackage(environmentId, packageName),

      listVersions: (environmentId, packageName) =>
         versions.list(environmentId, packageName),
      hasVersions: (environmentId, packageName) =>
         versions.hasAny(environmentId, packageName),
      listVersionsByEnvironment: (environmentId) =>
         versions.listByEnvironment(environmentId),
      getVersion: (environmentId, packageName, versionId) =>
         versions.get(environmentId, packageName, versionId),
      commitPublish: (version, promote, options) =>
         writing(() => versions.commitPublish(version, promote, options)),
      hasRunRecordsClearedByPublish: (environmentId, packageName, versionId) =>
         versions.hasRunRecordsClearedByPublish(
            environmentId,
            packageName,
            versionId,
         ),
      setLatestVersion: (environmentId, packageName, versionId, onlyIf) =>
         versions.setLatest(environmentId, packageName, versionId, onlyIf),
      setVersionArchived: (environmentId, packageName, versionId, archived) =>
         versions.setArchived(environmentId, packageName, versionId, archived),
      bindVersion: (...bind) => writing(() => versions.bindVersion(...bind)),
      setVersionManifestPath: (
         environmentId,
         packageName,
         versionId,
         manifestPath,
      ) =>
         versions.setManifestPath(
            environmentId,
            packageName,
            versionId,
            manifestPath,
         ),
      getVersionContract: (environmentId, packageName, versionId) =>
         contracts.get(environmentId, packageName, versionId),
      putCapturedVersionContract: (
         environmentId,
         packageName,
         versionId,
         captured,
      ) =>
         contracts.putCaptured(environmentId, packageName, versionId, captured),
      setVersionContractLocation: (
         environmentId,
         packageName,
         versionId,
         location,
         contentHash,
      ) =>
         contracts.setLocation(
            environmentId,
            packageName,
            versionId,
            location,
            contentHash,
         ),
      deleteVersionContract: (environmentId, packageName, versionId) =>
         contracts.delete(environmentId, packageName, versionId),
      getWholeVersionContract: (environmentId, packageName, versionId) =>
         contracts.getWhole(environmentId, packageName, versionId),
      keepWholeVersionContract: (
         environmentId,
         packageName,
         versionId,
         contentHash,
         contract,
         over,
      ) =>
         contracts.keepWhole(
            [environmentId, packageName, versionId],
            contentHash,
            contract,
            over,
         ),
      getContractMark: (environmentId, packageName, versionId) =>
         contracts.getMark(environmentId, packageName, versionId),
      getVersionBinding: (environmentId, packageName, versionId) =>
         bindings.getVersionBinding(environmentId, packageName, versionId),
      listVersionBindings: () => bindings.listVersionBindings(),
      putVersionBinding: (environmentId, packageName, versionId, binding) =>
         bindings.putVersionBinding(
            environmentId,
            packageName,
            versionId,
            binding,
         ),
      getCaptureRequests: (environmentId, packageName, versionId) =>
         contracts.getRequests(environmentId, packageName, versionId),
      putCaptureRequests: (
         environmentId,
         packageName,
         versionId,
         contentHash,
         requests,
         over,
      ) =>
         contracts.putRequests(
            [environmentId, packageName, versionId],
            contentHash,
            requests,
            over,
         ),
      nameVersionContract: (
         environmentId,
         packageName,
         versionId,
         contentHash,
         named,
      ) =>
         contracts.name(
            [environmentId, packageName, versionId],
            contentHash,
            named,
         ),
      listInputObservations: () => observations.listInputObservations(),
      putInputObservations: (rows) => observations.putInputObservations(rows),
      getVersionInputChecks: (environmentId, packageName, versionId) =>
         contracts.getChecks(environmentId, packageName, versionId),
      putVersionInputChecks: (environmentId, packageName, versionId, checks) =>
         contracts.putChecks(environmentId, packageName, versionId, checks),
      markVersionHostOwned: (environmentId, packageName, versionId) =>
         versions.markHostOwned(environmentId, packageName, versionId),
      setVersionFiles: (environmentId, packageName, versionId, fileManifest) =>
         writing(() =>
            versions.setFiles(
               environmentId,
               packageName,
               versionId,
               fileManifest,
            ),
         ),
      setVersionRestoreStatus: (
         environmentId,
         packageName,
         versionId,
         status,
      ) =>
         versions.setRestoreStatus(
            environmentId,
            packageName,
            versionId,
            status,
         ),
      deleteVersion: (
         environmentId,
         packageName,
         versionId,
         removePackageIfLast,
      ) =>
         writing(() =>
            versions.delete(
               environmentId,
               packageName,
               versionId,
               removePackageIfLast,
            ),
         ),
      deletePackageIfNoVersions: (environmentId, packageName, within) =>
         writing(() =>
            versions.deletePackageIfNoVersions(
               environmentId,
               packageName,
               within,
            ),
         ),

      listConnections: (environmentId) =>
         connections.listConnections(environmentId),
      getConnectionById: (id) => connections.getConnectionById(id),
      getConnectionByName: (environmentId, name) =>
         connections.getConnectionByName(environmentId, name),
      createConnection: (connection) =>
         connections.createConnection(connection),
      updateConnection: (id, updates, options) =>
         connections.updateConnection(id, updates, options),
      deleteConnection: (id) => connections.deleteConnection(id),
      deleteConnections: (ids) => connections.deleteConnections(ids),

      listSyncs: (environmentId) => syncs.list(environmentId),
      listSyncNames: (environmentId) => syncs.listNames(environmentId),
      getSync: (environmentId, name) => syncs.get(environmentId, name),
      updateSyncs: (environment, decide) => syncs.update(environment, decide),

      listCredentials: (environmentId) => credentials.list(environmentId),
      updateCredentials: (environment, decide) =>
         credentials.update(environment, decide),

      listStorageDestinations: (environmentId) =>
         destinations.list(environmentId),
      getStorageDestinationByName: (environmentId, name) =>
         destinations.getByName(environmentId, name),
      upsertStorageDestination: (destination) =>
         destinations.upsert(destination),
      deleteStorageDestination: (id) => destinations.deleteById(id),
      deleteStorageDestinations: (ids) => destinations.deleteByIds(ids),
      deleteStorageDestinationsByEnvironmentId: (id) =>
         destinations.deleteByEnvironmentId(id),

      listMaterializations: (environmentId, packageName, options) =>
         materializations.list(environmentId, packageName, options),
      listRunHistory: (environmentId, packageName, options) =>
         history.read(
            environmentId,
            packageName,
            () => materializations.list(environmentId, packageName),
            options,
         ),
      listEnvironmentMaterializations: (environmentId) =>
         materializations.listByEnvironment(environmentId),
      getLatestScheduledFireAt: (environmentId, packageName, version) =>
         materializations.getLatestScheduledFireAt(
            environmentId,
            packageName,
            version,
         ),
      newestMaterializationHostFence: (environmentId, packageName) =>
         materializations.newestHostFence(environmentId, packageName),
      getMaterializationById: (id) => materializations.getById(id),
      getActiveMaterialization: (environmentId, packageName, lockVersion) =>
         materializations.getActive(environmentId, packageName, lockVersion),
      createMaterialization: (
         environmentId,
         packageName,
         status,
         metadata,
         options,
      ) =>
         writing(
            () =>
               materializations.create(
                  environmentId,
                  packageName,
                  status,
                  metadata,
                  options,
               ),
            (run) => run,
         ),
      updateMaterialization: (id, updates) =>
         writing(
            () => materializations.update(id, updates),
            (run) => run,
         ),
      updateMaterializationFrom: (id, updates, fromStatuses, whileLatest) =>
         writing(
            () =>
               materializations.updateFrom(
                  id,
                  updates,
                  fromStatuses,
                  whileLatest,
               ),
            // Null: the status was another, and nothing was written.
            (run) => run ?? undefined,
         ),
      forgetRunHistory: () => history.invalidateAll(),
      // A lease renewal changes no field a run-history reader folds; the
      // target rows it touches are not part of that history.
      renewMaterializationLease: (id) => materializations.renewLease(id),
      deleteMaterialization: (id) =>
         writing(() => materializations.deleteById(id)),
      listStoredGenerationMarks: (environmentId, packageName) =>
         materializations.generationMarks(environmentId, packageName),
      // A target's row is not part of the run history the cache folds.
      writeMaterializationTarget: (write) => targets.write(write),
      writeMaterializationTargets: (writes) => targets.writeAll(writes),
      listMaterializationTargets: (id) => targets.listByRun(id),
      findSwappedMaterializationTarget: (query) => targets.findSwapped(query),
      listOwingMaterializationTargets: (query) => targets.listOwing(query),
      writeMaterializationTargetHandles: (key, handles) =>
         targets.writeHandles(key, handles),
      claimSchema: (claim) => schemaClaims.claim(claim),
      getSchemaOwner: (key) => schemaClaims.owner(key),
      listOwnedSchemas: (environmentId) => schemaClaims.ownedIn(environmentId),
      releaseSchema: (key, holder) => schemaClaims.release(key, holder),
      isDestinationSchema: (key) => schemaClaims.isDestination(key),
   };
}
