// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An in-memory stand-in for the repository's package rows and version
 * registry, for specs that boot an `EnvironmentStore` over a stubbed
 * `StorageManager` (see storage_manager_stub.ts). A configured package is
 * published as a version at boot, so such a store needs somewhere to record
 * it; these specs are about boot resilience, not the registry, which
 * VersionRepository.spec.ts covers against the real database.
 *
 * It follows DuckDB's VersionRepository: one package row per environment and
 * name (a duplicate create throws a UNIQUE error, as the store expects), the
 * package's `latest` on that row and moved only by the version calls, a
 * duplicate version is VERSION_CONFLICT, and a version recorded against a
 * package with no row throws unless its commit creates the row
 * (`createPackage`). Spread the result into a stub repository,
 * after its own package methods, so these win. Build one per test: it is the
 * database, so two stores in one test share it.
 */

import { PackageVersionError } from "../errors";
import type {
   LastCompile,
   NewVersion,
   PackageListRecord,
   PackageRecord,
   PromoteRule,
   ReadOutcome,
   Version,
} from "../storage/DatabaseInterface";

export function inMemoryVersionRegistry(): Record<string, unknown> {
   const packages = new Map<string, PackageRecord>();
   const versions = new Map<string, Version>();
   let nextId = 0;

   const packageKey = (environmentId: string, name: string) =>
      `${environmentId}\u0000${name}`;
   const versionKey = (
      environmentId: string,
      packageName: string,
      versionId: string,
   ) => `${environmentId}\u0000${packageName}\u0000${versionId}`;
   const versionsOf = (environmentId: string, packageName: string) =>
      [...versions.values()].filter(
         (v) =>
            v.environmentId === environmentId && v.packageName === packageName,
      );
   const notFound = (packageName: string, versionId: string) =>
      new PackageVersionError(
         "VERSION_NOT_FOUND",
         `Package ${packageName} has no version ${versionId}.`,
      );
   const readLatest = (environmentId: string, packageName: string) => {
      const row = packages.get(packageKey(environmentId, packageName));
      if (!row) {
         throw new Error(
            `Package ${packageName} has no registry row; record the package before its versions.`,
         );
      }
      return row.latestVersion ?? null;
   };
   const movePointer = (
      environmentId: string,
      packageName: string,
      previous: string | null,
      next: string,
   ) => {
      const now = new Date();
      const row = packages.get(packageKey(environmentId, packageName))!;
      row.latestVersion = next;
      row.updatedAt = now;
      row.revision += 1;
      const promoted = versions.get(
         versionKey(environmentId, packageName, next),
      );
      if (promoted) promoted.promotedAt = now;
      if (previous !== null) {
         const demoted = versions.get(
            versionKey(environmentId, packageName, previous),
         );
         if (demoted) demoted.demotedAt = now;
      }
   };
   const findPackageById = (id: string) =>
      [...packages.entries()].find(([, row]) => row.id === id);

   const compiles = new Map<string, LastCompile>();
   const unread = new Map<string, Date>();
   const isResult = (
      compile: LastCompile | ReadOutcome,
   ): compile is LastCompile =>
      compile.result === "succeeded" || compile.result === "failed";
   const failed = new Map<string, PackageListRecord>();
   const recordFailed = (
      environmentId: string,
      name: string,
      compile: LastCompile | ReadOutcome,
      location: string | null,
   ) => {
      const key = packageKey(environmentId, name);
      if (packages.has(key)) {
         if (versionsOf(environmentId, name).length > 0) return;
         if (isResult(compile)) {
            compiles.set(key, compile);
            unread.delete(key);
         } else unread.set(key, compile.finishedAt);
         return;
      }
      const none = {
         description: null,
         location: null,
         lastCompile: null,
         lastReadFailureAt: null,
      };
      const outcome = isResult(compile)
         ? { lastCompile: compile }
         : {
              lastCompile: failed.get(key)?.package.lastCompile ?? null,
              lastReadFailureAt: compile.finishedAt,
           };
      failed.set(key, {
         name,
         versioned: false,
         latestVersion: null,
         package: { ...none, location, ...outcome },
         latest: none,
         neverPublished: true,
      });
   };

   return {
      listPackageEntries: async (
         environmentId: string,
      ): Promise<PackageListRecord[]> => [
         ...[...packages.values()]
            .filter((row) => row.environmentId === environmentId)
            .map((row) => {
               const latest = versions.get(
                  versionKey(environmentId, row.name, row.latestVersion ?? ""),
               );
               return {
                  name: row.name,
                  versioned: versionsOf(environmentId, row.name).length > 0,
                  latestVersion: row.latestVersion ?? null,
                  package: {
                     description: row.description ?? null,
                     location: null,
                     lastCompile:
                        compiles.get(packageKey(environmentId, row.name)) ??
                        null,
                     lastReadFailureAt:
                        unread.get(packageKey(environmentId, row.name)) ?? null,
                  },
                  latest: {
                     description: latest?.description ?? null,
                     location: latest?.sourceLocation ?? null,
                     lastCompile: null,
                     lastReadFailureAt: null,
                  },
                  neverPublished: false,
               };
            }),
         ...[...failed.entries()]
            .filter(
               ([key]) =>
                  key.startsWith(packageKey(environmentId, "")) &&
                  !packages.has(key),
            )
            .map(([, record]) => record),
      ],
      recordVersionCompile: async () => {},
      recordPackageCompile: async (
         environmentId: string,
         name: string,
         compile: LastCompile | ReadOutcome,
         facts: { location?: string; description?: string } = {},
      ) => {
         const key = packageKey(environmentId, name);
         if (packages.has(key) && isResult(compile)) {
            compiles.set(key, compile);
            unread.delete(key);
         } else if (packages.has(key)) {
            unread.set(key, compile.finishedAt);
         } else if (!isResult(compile) || compile.result === "failed") {
            recordFailed(environmentId, name, compile, facts.location ?? null);
         } else {
            const now = new Date();
            packages.set(key, {
               id: `pkg-${++nextId}`,
               environmentId,
               name,
               ...(facts.description ? { description: facts.description } : {}),
               latestVersion: null,
               createdAt: now,
               updatedAt: now,
               revision: 1,
            });
            compiles.set(key, compile);
         }
      },
      recordFailedFirstPublish: async (
         environmentId: string,
         name: string,
         compile: LastCompile | ReadOutcome,
         location: string | null,
      ) => recordFailed(environmentId, name, compile, location),
      deleteFailedFirstPublish: async (environmentId: string, name: string) => {
         failed.delete(packageKey(environmentId, name));
      },
      getPackageByName: async (environmentId: string, name: string) => {
         const row = packages.get(packageKey(environmentId, name));
         return row ? { ...row } : null;
      },
      createPackage: async (
         data: Omit<
            PackageRecord,
            "id" | "createdAt" | "updatedAt" | "revision"
         >,
      ) => {
         const key = packageKey(data.environmentId, data.name);
         if (packages.has(key)) {
            throw new Error(
               `UNIQUE constraint failed: package ${data.name} already exists`,
            );
         }
         const now = new Date();
         const row: PackageRecord = {
            ...data,
            id: `pkg-${++nextId}`,
            latestVersion: null,
            createdAt: now,
            updatedAt: now,
            revision: 1,
         };
         packages.set(key, row);
         return { ...row };
      },
      updatePackage: async (id: string, updates: Partial<PackageRecord>) => {
         const found = findPackageById(id);
         if (!found) throw new Error(`Package ${id} not found`);
         const [, row] = found;
         // `latest` moves only through the version calls.
         const { latestVersion: _ignored, ...rest } = updates;
         Object.assign(row, rest, {
            updatedAt: new Date(),
            revision: row.revision + 1,
         });
         return { ...row };
      },
      setPackageDescription: async (
         environmentId: string,
         name: string,
         description: string | null,
      ) => {
         const row = packages.get(packageKey(environmentId, name));
         if (!row) return false;
         Object.assign(row, {
            description,
            updatedAt: new Date(),
            revision: row.revision + 1,
         });
         return true;
      },
      deletePackage: async (id: string) => {
         const found = findPackageById(id);
         if (!found) return [];
         const [key, row] = found;
         packages.delete(key);
         const deleted: string[] = [];
         for (const v of versionsOf(row.environmentId, row.name)) {
            versions.delete(
               versionKey(v.environmentId, v.packageName, v.versionId),
            );
            deleted.push(v.versionId);
         }
         return deleted;
      },

      listVersions: async (environmentId: string, packageName: string) =>
         versionsOf(environmentId, packageName).map((v) => ({ ...v })),
      hasVersions: async (environmentId: string, packageName: string) =>
         versionsOf(environmentId, packageName).length > 0,
      listVersionsByEnvironment: async (environmentId: string) =>
         [...versions.values()]
            .filter((v) => v.environmentId === environmentId)
            .map((v) => ({ ...v })),
      getVersion: async (
         environmentId: string,
         packageName: string,
         versionId: string,
      ) => {
         const row = versions.get(
            versionKey(environmentId, packageName, versionId),
         );
         return row ? { ...row } : null;
      },
      commitPublish: async (
         version: NewVersion,
         promote: PromoteRule,
         options: {
            createPackage?: boolean;
            packageDescription?: string | null;
         } = {},
      ) => {
         const { environmentId, packageName, versionId } = version;
         const key = versionKey(environmentId, packageName, versionId);
         if (versions.has(key)) {
            throw new PackageVersionError(
               "VERSION_CONFLICT",
               `Version ${versionId} of package ${packageName} is already published.`,
            );
         }
         const pkgKey = packageKey(environmentId, packageName);
         if (options.createPackage && !packages.has(pkgKey)) {
            const now = new Date();
            packages.set(pkgKey, {
               id: `pkg-${++nextId}`,
               environmentId,
               name: packageName,
               latestVersion: null,
               createdAt: now,
               updatedAt: now,
               revision: 1,
            });
         }
         const described = packages.get(pkgKey);
         if (described && options.packageDescription !== undefined) {
            Object.assign(described, {
               description: options.packageDescription,
               updatedAt: new Date(),
               revision: described.revision + 1,
            });
         }
         const current = readLatest(environmentId, packageName);
         const promoted = current !== versionId && promote(current);
         const now = new Date();
         versions.set(key, {
            ...version,
            hostOwned: version.hostOwned === true,
            owner: version.hostOwned === true ? "host:legacy" : "standalone",
            archived: false,
            archivedAt: null,
            promotedAt: null,
            demotedAt: null,
            gitRef: version.gitRef ?? null,
            createdAt: now,
            updatedAt: now,
            revision: 1,
            // The package's highest plus one, as the repository numbers.
            seq:
               Math.max(
                  0,
                  ...[...versions.values()]
                     .filter(
                        (v) =>
                           v.environmentId === environmentId &&
                           v.packageName === packageName,
                     )
                     .map((v) => v.seq ?? 0),
               ) + 1,
            origin: "publish",
            parentVersion: null,
            pinned: false,
         });
         if (promoted) {
            movePointer(environmentId, packageName, current, versionId);
         }
         return { version: { ...versions.get(key)! }, promoted };
      },
      setLatestVersion: async (
         environmentId: string,
         packageName: string,
         versionId: string,
         onlyIf?: PromoteRule,
      ) => {
         const target = versions.get(
            versionKey(environmentId, packageName, versionId),
         );
         if (!target) throw notFound(packageName, versionId);
         if (target.archived) {
            throw new PackageVersionError(
               "VERSION_ARCHIVED",
               `Version ${versionId} of package ${packageName} is archived; unarchive it before making it latest.`,
            );
         }
         const current = readLatest(environmentId, packageName);
         if (current === versionId) return false;
         if (onlyIf && !onlyIf(current)) return false;
         movePointer(environmentId, packageName, current, versionId);
         return true;
      },
      setVersionArchived: async (
         environmentId: string,
         packageName: string,
         versionId: string,
         archived: boolean,
      ) => {
         const target = versions.get(
            versionKey(environmentId, packageName, versionId),
         );
         if (!target) throw notFound(packageName, versionId);
         if (target.archived === archived) return { ...target };
         if (archived) {
            if (readLatest(environmentId, packageName) === versionId) {
               throw new PackageVersionError(
                  "VERSION_IS_LATEST",
                  `Version ${versionId} is the latest version of package ${packageName}; make another version latest before archiving it.`,
               );
            }
            const active = versionsOf(environmentId, packageName).filter(
               (v) => !v.archived,
            );
            if (active.length <= 1) {
               throw new PackageVersionError(
                  "VERSION_IS_LAST_ACTIVE",
                  `Version ${versionId} is the last version of package ${packageName} in service; delete the package to take it out of service.`,
               );
            }
         }
         const now = new Date();
         target.archived = archived;
         target.archivedAt = archived ? now : null;
         target.updatedAt = now;
         target.revision += 1;
         return { ...target };
      },
      setVersionManifestPath: async (
         environmentId: string,
         packageName: string,
         versionId: string,
         manifestPath: string | null,
      ) => {
         const target = versions.get(
            versionKey(environmentId, packageName, versionId),
         );
         if (!target) throw notFound(packageName, versionId);
         target.manifestPath = manifestPath;
         target.updatedAt = new Date();
         target.revision += 1;
         return { ...target };
      },
      setVersionFiles: async (
         environmentId: string,
         packageName: string,
         versionId: string,
         fileManifest: string,
      ) => {
         const row = versions.get(
            versionKey(environmentId, packageName, versionId),
         );
         if (row && !row.fileManifest) row.fileManifest = fileManifest;
      },
      setVersionRestoreStatus: async (
         environmentId: string,
         packageName: string,
         versionId: string,
         status: "hash_mismatch" | null,
      ) => {
         const row = versions.get(
            versionKey(environmentId, packageName, versionId),
         );
         if (row) row.restoreStatus = status;
      },
      markVersionHostOwned: async (
         environmentId: string,
         packageName: string,
         versionId: string,
      ) => {
         const target = versions.get(
            versionKey(environmentId, packageName, versionId),
         );
         if (target) {
            target.hostOwned = true;
            if (!target.owner?.startsWith("host:"))
               target.owner = "host:legacy";
         }
      },
      deleteVersion: async (
         environmentId: string,
         packageName: string,
         versionId: string,
      ) => {
         const key = versionKey(environmentId, packageName, versionId);
         const target = versions.get(key);
         if (!target) throw notFound(packageName, versionId);
         const all = versionsOf(environmentId, packageName);
         const wasLast = all.length <= 1;
         if (!wasLast && readLatest(environmentId, packageName) === versionId) {
            throw new PackageVersionError(
               "VERSION_IS_LATEST",
               `Version ${versionId} is the latest version of package ${packageName}; make another version latest before deleting it.`,
            );
         }
         versions.delete(key);
         return { version: { ...target }, wasLast };
      },
      deletePackageIfNoVersions: async (
         environmentId: string,
         packageName: string,
         _within?: unknown,
      ) => {
         if (versionsOf(environmentId, packageName).length > 0) return false;
         packages.delete(packageKey(environmentId, packageName));
         return true;
      },

      // A version's load re-reads its serve bindings from the materialization
      // records; a failed read unloads it again. Nothing here has built.
      listMaterializations: async () => [],
   };
}
