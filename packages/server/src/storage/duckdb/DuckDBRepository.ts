// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { ResourceRepository } from "../DatabaseInterface";
import { ConnectionRepository } from "./ConnectionRepository";
import { DuckDBConnection } from "./DuckDBConnection";
import { EnvironmentRepository } from "./EnvironmentRepository";
import { IncrementalLedgerRepository } from "./IncrementalLedgerRepository";
import { StorageDestinationRepository } from "./StorageDestinationRepository";
import { MaterializationRepository } from "./MaterializationRepository";
import type { RunLeasePolicy } from "./run_lease";
import { PackageRepository } from "./PackageRepository";
import { VersionRepository } from "./VersionRepository";

/**
 * The {@link ResourceRepository} over one DuckDB store: each method delegates
 * to the entity repository that owns its table, except the deletes that
 * cascade across tables.
 */
export function createDuckDBRepository(
   db: DuckDBConnection,
   // The lease a run created through this repository holds; a spec's own
   // clock and owner, otherwise this process's.
   lease?: RunLeasePolicy,
): ResourceRepository {
   const environments = new EnvironmentRepository(db);
   const packages = new PackageRepository(db);
   const versions = new VersionRepository(db);
   const connections = new ConnectionRepository(db);
   const destinations = new StorageDestinationRepository(db);
   const materializations = new MaterializationRepository(db, lease);
   const ledger = new IncrementalLedgerRepository(db);

   return {
      listEnvironments: () => environments.listEnvironments(),
      getEnvironmentById: (id) => environments.getEnvironmentById(id),
      getEnvironmentByName: (name) => environments.getEnvironmentByName(name),
      createEnvironment: (environment) =>
         environments.createEnvironment(environment),
      updateEnvironment: (id, updates) =>
         environments.updateEnvironment(id, updates),
      deleteEnvironment: (id) => environments.deleteEnvironmentCascade(id),

      listPackages: (environmentId) => packages.listPackages(environmentId),
      getPackageById: (id) => packages.getPackageById(id),
      getPackageByName: (environmentId, name) =>
         packages.getPackageByName(environmentId, name),
      createPackage: (pkg) => packages.createPackage(pkg),
      updatePackage: (id, updates) => packages.updatePackage(id, updates),
      deletePackage: (id) => versions.deletePackage(id),
      setPackageDescription: (environmentId, name, description) =>
         packages.setPackageDescription(environmentId, name, description),
      async hasPackageRunState(environmentId, packageName) {
         return (
            (await materializations.hasAnyForPackage(
               environmentId,
               packageName,
            )) || (await ledger.hasAnyForPackage(environmentId, packageName))
         );
      },

      listVersions: (environmentId, packageName) =>
         versions.list(environmentId, packageName),
      hasVersions: (environmentId, packageName) =>
         versions.hasAny(environmentId, packageName),
      listVersionsByEnvironment: (environmentId) =>
         versions.listByEnvironment(environmentId),
      getVersion: (environmentId, packageName, versionId) =>
         versions.get(environmentId, packageName, versionId),
      commitPublish: (version, promote, options) =>
         versions.commitPublish(version, promote, options),
      hasRunRecordsClearedByPublish: (environmentId, packageName, versionId) =>
         versions.hasRunRecordsClearedByPublish(
            environmentId,
            packageName,
            versionId,
         ),
      setLatestVersion: (environmentId, packageName, versionId, onlyIf) =>
         versions.setLatest(environmentId, packageName, versionId, onlyIf),
      setVersionArchiveStatus: (
         environmentId,
         packageName,
         versionId,
         status,
      ) =>
         versions.setArchiveStatus(
            environmentId,
            packageName,
            versionId,
            status,
         ),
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
      markVersionHostOwned: (environmentId, packageName, versionId) =>
         versions.markHostOwned(environmentId, packageName, versionId),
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
      deleteVersion: (environmentId, packageName, versionId) =>
         versions.delete(environmentId, packageName, versionId),
      deletePackageIfNoVersions: (environmentId, packageName) =>
         versions.deletePackageIfNoVersions(environmentId, packageName),

      listConnections: (environmentId) =>
         connections.listConnections(environmentId),
      getConnectionById: (id) => connections.getConnectionById(id),
      getConnectionByName: (environmentId, name) =>
         connections.getConnectionByName(environmentId, name),
      createConnection: (connection) =>
         connections.createConnection(connection),
      updateConnection: (id, updates) =>
         connections.updateConnection(id, updates),
      deleteConnection: (id) => connections.deleteConnection(id),

      listStorageDestinations: (environmentId) =>
         destinations.list(environmentId),
      getStorageDestinationByName: (environmentId, name) =>
         destinations.getByName(environmentId, name),
      upsertStorageDestination: (destination) =>
         destinations.upsert(destination),
      deleteStorageDestination: (id) => destinations.deleteById(id),
      deleteStorageDestinationsByEnvironmentId: (id) =>
         destinations.deleteByEnvironmentId(id),

      listMaterializations: (environmentId, packageName, options) =>
         materializations.list(environmentId, packageName, options),
      listEnvironmentMaterializations: (environmentId) =>
         materializations.listByEnvironment(environmentId),
      getLatestScheduledFireAt: (environmentId, packageName, version) =>
         materializations.getLatestScheduledFireAt(
            environmentId,
            packageName,
            version,
         ),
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
         materializations.create(
            environmentId,
            packageName,
            status,
            metadata,
            options,
         ),
      updateMaterialization: (id, updates) =>
         materializations.update(id, updates),
      updateMaterializationFrom: (id, updates, fromStatuses) =>
         materializations.updateFrom(id, updates, fromStatuses),
      renewMaterializationLease: (id) => materializations.renewLease(id),
      deleteMaterialization: (id) => materializations.deleteById(id),

      getIncrementalLedgerEntry: (environmentId, table) =>
         ledger.get(environmentId, table),
      upsertIncrementalLedgerEntry: (entry) => ledger.upsert(entry),
      deleteIncrementalLedgerEntry: (environmentId, table) =>
         ledger.deleteEntry(environmentId, table),
   };
}
