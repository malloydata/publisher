// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   PackageNotFoundError,
   PackageVersionError,
   refuseVersionDelete,
} from "../../errors";
import {
   PublishedContract,
   NewVersion,
   OWES_DROPS_KEY,
   PromoteRule,
   Version,
   VersionBindWrite,
   VersionOrigin,
   VersionRestoreStatus,
} from "../DatabaseInterface";
import type { CatalogDriver, CatalogQueries } from "../catalog_driver";
import { revisionOf } from "../revision";
import { newId } from "./rows";
import { retiredManifestPath } from "./PackageRepository";
import {
   compileColumns,
   forgetFailedFirstPublish,
} from "./PackageListRepository";
import { pruneOrphanTargets } from "./MaterializationTargetRepository";
import {
   guardedRow,
   guardRow,
   keepWholeContract,
   putCaptureRequests,
   nameContract,
} from "./VersionContractRepository";

type Row = Record<string, unknown>;

/**
 * The tables keyed by a version besides `versions`: each row goes in the
 * transaction that deletes its version, its package or its environment.
 */
export const VERSION_TABLES = [
   "version_contracts",
   "version_input_checks",
   "version_bindings",
] as const;

/** Whether a `versions.owner` code names a host (decodeOwner's reading). */
function isHostOwnerCode(code: string | null): boolean {
   return code !== null && code !== "" && code !== "standalone";
}

const KEY = "environment_id = ? AND package_name = ? AND version_id = ?";

/**
 * A run one version owns under `scope: version` (see isVersionOwnedRun),
 * as SQL over a `materializations` row.
 */
const VERSION_OWNED_RUN =
   "version IS NOT NULL AND coalesce(scope, '') = 'version'";

/**
 * A version-owned auto-run: the runs whose tables a version's reclaim drops
 * when it is archived or deleted.
 */
const OWED_RECLAIM_RUN = `${VERSION_OWNED_RUN} AND coalesce(mode, '') = 'auto'`;

/**
 * A version's run still going. No delete of a version or a package removes
 * its record: the run writes its outcome there, and it holds its build slot
 * until it settles. A caller's orchestrated run outlives a delete of its
 * version (the caller owns it), and a version's own auto-run is stopped by
 * that delete and settles shortly after.
 */
const RUNNING_VERSION_RUN =
   "version IS NOT NULL AND status IN ('PENDING', 'MANIFEST_ROWS_READY')";

/**
 * The run records a publish of a version id clears (see commitPublish), as a
 * WHERE clause over `environment_id`, `package_name` and `version`. A run
 * that still owes a table's drop ({@link OWES_DROPS_KEY}) is kept.
 */
const CLEARED_BY_PUBLISH = `environment_id = ? AND package_name = ? AND version = ? AND ${VERSION_OWNED_RUN} AND NOT (${RUNNING_VERSION_RUN}) AND coalesce(metadata->>'${OWES_DROPS_KEY}', '') <> 'true'`;

/**
 * The `versions` registry: one row per published version, plus the package's
 * `latest` pointer on `packages.latest_version`.
 *
 * Every write that reads state to decide what to write (publish with
 * promotion, moving `latest`, archiving) runs as ONE transaction on the
 * registry connection. The transaction holds that connection for its whole
 * length, so the read and the write cannot be split by another caller, and a
 * failure leaves nothing half-written.
 */
export class VersionRepository {
   constructor(private db: CatalogDriver) {}

   async list(environmentId: string, packageName: string): Promise<Version[]> {
      const rows = await this.db.all<Row>(
         "SELECT * FROM versions WHERE environment_id = ? AND package_name = ? ORDER BY created_at",
         [environmentId, packageName],
      );
      return rows.map(mapRow);
   }

   async listByEnvironment(environmentId: string): Promise<Version[]> {
      const rows = await this.db.all<Row>(
         "SELECT * FROM versions WHERE environment_id = ? ORDER BY package_name, created_at",
         [environmentId],
      );
      return rows.map(mapRow);
   }

   /** Whether the package has any version: one indexed probe, not a listing. */
   async hasAny(environmentId: string, packageName: string): Promise<boolean> {
      const row = await this.db.get<{ one: number }>(
         "SELECT 1 AS one FROM versions WHERE environment_id = ? AND package_name = ? LIMIT 1",
         [environmentId, packageName],
      );
      return row !== null;
   }

   async get(
      environmentId: string,
      packageName: string,
      versionId: string,
   ): Promise<Version | null> {
      const row = await this.db.get<Row>(
         `SELECT * FROM versions WHERE ${KEY}`,
         [environmentId, packageName, versionId],
      );
      return row ? mapRow(row) : null;
   }

   /** Whether commitPublish of `versionId` would delete any run record. */
   async hasRunRecordsClearedByPublish(
      environmentId: string,
      packageName: string,
      versionId: string,
   ): Promise<boolean> {
      const row = await this.db.get<{ one: number }>(
         `SELECT 1 AS one FROM materializations WHERE ${CLEARED_BY_PUBLISH} LIMIT 1`,
         [environmentId, packageName, versionId],
      );
      return row !== null;
   }

   async commitPublish(
      version: NewVersion,
      promote: PromoteRule,
      options: {
         createPackage?: boolean;
         packageDescription?: string | null;
      } & PublishedContract = {},
   ): Promise<{ version: Version; promoted: boolean }> {
      const { environmentId, packageName, versionId } = version;
      return this.db.transaction(async (tx) => {
         const now = new Date().toISOString();
         let packageInserted = false;
         if (options.createPackage) {
            // A package's first version: its row is written with it, never
            // before it, so no crash leaves a package with no version.
            const retired = await retiredManifestPath(tx);
            const inserted = await tx.all<{ id: string }>(
               `INSERT INTO packages (id, environment_id, name, description${retired.column}, created_at, updated_at)
                SELECT ?, ?, ?, NULL${retired.value}, ?, ?
                WHERE NOT EXISTS (SELECT 1 FROM packages WHERE environment_id = ? AND name = ?)
                RETURNING id`,
               [
                  newId(),
                  environmentId,
                  packageName,
                  now,
                  now,
                  environmentId,
                  packageName,
               ],
            );
            packageInserted = inserted.length > 0;
         }
         const current = await readLatest(tx, environmentId, packageName);
         const promoted = current !== versionId && promote(current);
         let row: Row | null;
         try {
            row = await tx.get<Row>(
               // seq: the package's highest plus one (docs/publisher-v1.md,
               // Publish), in this transaction, under the package's lock.
               `INSERT INTO versions (version_id, environment_id, package_name, dir_name, content_hash, source_location, manifest_path, host_owned, owner, archive_status, archived_at, promoted_at, demoted_at, description, git_ref, created_at, updated_at, seq, origin, parent_version, pinned, files, last_compile_result, last_compile_at, last_compile_error)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'unarchive', NULL, ?, NULL, ?, ?, ?, ?,
                        (SELECT coalesce(max(seq), 0) + 1 FROM versions WHERE environment_id = ? AND package_name = ?),
                        'publish', NULL, false, ?, CAST(? AS VARCHAR), CAST(? AS TIMESTAMP), CAST(? AS VARCHAR))
                RETURNING *`,
               [
                  versionId,
                  environmentId,
                  packageName,
                  version.dirName,
                  version.contentHash,
                  version.sourceLocation,
                  version.manifestPath,
                  version.hostOwned === true,
                  // Written beside `host_owned`, which the release before
                  // reads (SD-HO-K9 says when it stops).
                  version.hostOwned === true ? "host:legacy" : "standalone",
                  promoted ? now : null,
                  version.description,
                  version.gitRef ?? null,
                  now,
                  now,
                  environmentId,
                  packageName,
                  version.fileManifest ?? null,
                  ...(version.lastCompile
                     ? compileColumns(version.lastCompile)
                     : [null, null, null]),
               ],
            );
         } catch (err) {
            if (this.db.isUniqueViolation(err)) {
               throw new PackageVersionError(
                  "VERSION_CONFLICT",
                  `Version ${versionId} of package ${packageName} is already published.`,
               );
            }
            throw err;
         }
         // A version id deleted and published again starts with none of the
         // old one's own settled runs: their records go (what they owed was
         // reclaimed before this publish loaded, see reclaimOwedBy), so the
         // new version never binds them, and no reclaim of the deleted
         // version runs against the new one. A run still going keeps its
         // record (RUNNING_VERSION_RUN), and so does one naming only a table
         // that reclaim could not drop (OWES_DROPS_KEY), marked superseded:
         // the version's next reclaim tries it again.
         await tx.run(
            `DELETE FROM materializations WHERE ${CLEARED_BY_PUBLISH}`,
            [environmentId, packageName, versionId],
         );
         await pruneOrphanTargets(tx, environmentId);
         await keepPublished(
            tx,
            [environmentId, packageName, versionId],
            version.contentHash,
            options,
         );
         // One write of the package's row, so its revision moves once per
         // publish, and not at all for a row this publish inserted. The new
         // version's promoted_at went in with its INSERT.
         const assignments: string[] = [];
         const params: unknown[] = [];
         if (options.packageDescription !== undefined) {
            assignments.push("description = ?");
            params.push(options.packageDescription);
         }
         if (promoted) {
            assignments.push("latest_version = ?");
            params.push(versionId);
         }
         if (assignments.length > 0) {
            if (!packageInserted) {
               assignments.push("revision = coalesce(revision, 1) + 1");
            }
            await tx.run(
               `UPDATE packages SET ${assignments.join(", ")}, updated_at = ? WHERE environment_id = ? AND name = ?`,
               [...params, now, environmentId, packageName],
            );
         }
         if (promoted && current !== null) {
            await stampDemoted(tx, environmentId, packageName, current, now);
         }
         await forgetFailedFirstPublish(tx, environmentId, packageName);
         return { version: mapRow(row!), promoted };
      });
   }

   async setLatest(
      environmentId: string,
      packageName: string,
      versionId: string,
      onlyIf?: PromoteRule,
   ): Promise<boolean> {
      return this.db.transaction(async (tx) => {
         const target = await tx.get<Row>(
            `SELECT archive_status FROM versions WHERE ${KEY}`,
            [environmentId, packageName, versionId],
         );
         if (!target) throw versionNotFound(packageName, versionId);
         if (target.archive_status === "archive") {
            throw new PackageVersionError(
               "VERSION_ARCHIVED",
               `Version ${versionId} of package ${packageName} is archived; unarchive it before making it latest.`,
            );
         }
         const current = await readLatest(tx, environmentId, packageName);
         if (current === versionId) return false;
         if (onlyIf && !onlyIf(current)) return false;
         await movePointer(
            tx,
            environmentId,
            packageName,
            current,
            versionId,
            new Date().toISOString(),
         );
         return true;
      });
   }

   async setArchived(
      environmentId: string,
      packageName: string,
      versionId: string,
      archived: boolean,
   ): Promise<Version> {
      return this.db.transaction(async (tx) => {
         const target = await tx.get<Row>(
            `SELECT * FROM versions WHERE ${KEY}`,
            [environmentId, packageName, versionId],
         );
         if (!target) throw versionNotFound(packageName, versionId);
         if ((target.archive_status === "archive") === archived) {
            return mapRow(target);
         }
         if (archived) {
            const current = await readLatest(tx, environmentId, packageName);
            if (current === versionId) {
               throw new PackageVersionError(
                  "VERSION_IS_LATEST",
                  `Version ${versionId} is the latest version of package ${packageName}; make another version latest before archiving it.`,
               );
            }
            const active = await tx.get<{ n: number | bigint }>(
               "SELECT count(*) AS n FROM versions WHERE environment_id = ? AND package_name = ? AND archive_status = 'unarchive'",
               [environmentId, packageName],
            );
            if (Number(active?.n ?? 0) <= 1) {
               throw new PackageVersionError(
                  "VERSION_IS_LAST_ACTIVE",
                  `Version ${versionId} is the last version of package ${packageName} in service; delete the package to take it out of service.`,
               );
            }
         }
         const now = new Date().toISOString();
         const row = await tx.get<Row>(
            `UPDATE versions SET revision = coalesce(revision, 1) + 1, archive_status = ?, archived_at = ?, updated_at = ? WHERE ${KEY} RETURNING *`,
            [
               archived ? "archive" : "unarchive",
               archived ? now : null,
               now,
               environmentId,
               packageName,
               versionId,
            ],
         );
         return mapRow(row!);
      });
   }

   /**
    * Delete one version's row, in one transaction with the checks that guard
    * it: while other versions remain, neither the package's `latest`
    * (VERSION_IS_LATEST) nor its last version in service while archived ones
    * remain (VERSION_IS_LAST_ACTIVE). `wasLast` says it was the package's
    * only version; the package itself goes separately
    * (deletePackageIfNoVersions), once no publish of it is in flight, unless
    * `removePackageIfLast` is given: then a last version's delete also deletes
    * the package's rows, and runs `within`, in this same transaction, so a
    * crash leaves the version and its package both or neither, never a package
    * row with no versions.
    */
   async delete(
      environmentId: string,
      packageName: string,
      versionId: string,
      removePackageIfLast?: {
         within?: (tx: CatalogQueries) => Promise<void>;
         allowed?: () => boolean;
      },
   ): Promise<{
      version: Version;
      wasLast: boolean;
      packageRemoved?: boolean;
   }> {
      return this.db.transaction(async (tx) => {
         const target = await tx.get<Row>(
            `SELECT * FROM versions WHERE ${KEY}`,
            [environmentId, packageName, versionId],
         );
         if (!target) throw versionNotFound(packageName, versionId);
         const counts = await tx.get<{
            total: number | bigint;
            active: number | bigint;
         }>(
            "SELECT count(*) AS total, count(*) FILTER (WHERE archive_status = 'unarchive') AS active FROM versions WHERE environment_id = ? AND package_name = ?",
            [environmentId, packageName],
         );
         const wasLast = Number(counts?.total ?? 0) <= 1;
         if (!wasLast) {
            refuseVersionDelete(
               packageName,
               versionId,
               target.archive_status === "unarchive",
               await readLatest(tx, environmentId, packageName),
               Number(counts?.active ?? 0),
            );
         }
         await tx.run(`DELETE FROM versions WHERE ${KEY}`, [
            environmentId,
            packageName,
            versionId,
         ]);
         // What is keyed by it goes in the same commit.
         for (const table of VERSION_TABLES) {
            await tx.run(`DELETE FROM ${table} WHERE ${KEY}`, [
               environmentId,
               packageName,
               versionId,
            ]);
         }
         // `allowed` is asked last, after the version's row is gone and with
         // no statement between it and the package's: a publish that started
         // meanwhile keeps the package.
         if (
            wasLast &&
            removePackageIfLast &&
            (removePackageIfLast.allowed?.() ?? true)
         ) {
            await deletePackageRows(tx, environmentId, packageName);
            await removePackageIfLast.within?.(tx);
            return { version: mapRow(target), wasLast, packageRemoved: true };
         }
         return { version: mapRow(target), wasLast };
      });
   }

   /**
    * Delete a package left with no versions, as deleting the package does:
    * its row, its ledger and its runs, so no package is left with no version.
    * Kept: the runs of its deleted versions that own tables under
    * `scope: version` (auto-runs), which those versions' reclaim drops and
    * then deletes, and any run of a version still going
    * (RUNNING_VERSION_RUN). False, and nothing deleted, when it has a
    * version again. `within` runs on the same transaction, after the deletes.
    */
   async deletePackageIfNoVersions(
      environmentId: string,
      packageName: string,
      within?: (tx: CatalogQueries) => Promise<void>,
   ): Promise<boolean> {
      return this.db.transaction(async (tx) => {
         const byPackage = "WHERE environment_id = ? AND package_name = ?";
         const left = await tx.get<{ n: number | bigint }>(
            `SELECT count(*) AS n FROM versions ${byPackage}`,
            [environmentId, packageName],
         );
         if (Number(left?.n ?? 0) > 0) return false;
         await deletePackageRows(tx, environmentId, packageName);
         // In the same commit: what the caller keyed by this package
         // (retrieval's rows) goes with the row, or stays with it.
         await within?.(tx);
         return true;
      });
   }

   /**
    * Delete a package: its row, its versions, its ledger and its runs. Kept,
    * as deletePackageIfNoVersions keeps them: its versions' own auto-runs,
    * which their reclaim drops and then deletes, and any run still going. The
    * ledger is forgotten by the package tag on each boundary, which names
    * whoever last advanced it, so a table shared across versions keeps its
    * boundary if another version wrote it last (at most one seed). One
    * transaction, so a publish of a further version, which does not take the
    * package lock a package delete holds, commits either before it (and its
    * version goes too) or after it (and is refused with a 404: the package has
    * no row). A crash leaves all of it or none. Returns the version ids it
    * deleted: what the transaction saw, a version that committed just before
    * it included. `within` runs on the same transaction, after the deletes.
    */
   async deletePackage(
      id: string,
      within?: (tx: CatalogQueries) => Promise<void>,
   ): Promise<string[]> {
      return this.db.transaction(async (tx) => {
         const pkg = await tx.get<{ environment_id: string; name: string }>(
            "SELECT environment_id, name FROM packages WHERE id = ?",
            [id],
         );
         if (!pkg) return [];
         const byPackage = "WHERE environment_id = ? AND package_name = ?";
         const key = [pkg.environment_id, pkg.name];
         // What is keyed by its versions goes in the same commit.
         for (const table of VERSION_TABLES) {
            await tx.run(`DELETE FROM ${table} ${byPackage}`, key);
         }
         await tx.run(
            `DELETE FROM materializations ${byPackage} AND NOT (${OWED_RECLAIM_RUN}) AND NOT (${RUNNING_VERSION_RUN})`,
            key,
         );
         await pruneOrphanTargets(tx, pkg.environment_id);
         const deleted = await tx.all<{ version_id: string }>(
            `DELETE FROM versions ${byPackage} RETURNING version_id`,
            key,
         );
         await tx.run("DELETE FROM packages WHERE id = ?", [id]);
         await forgetFailedFirstPublish(tx, pkg.environment_id, pkg.name);
         // Last, in the same commit: what the caller keyed by this package
         // (retrieval's rows) goes with the row, or stays with it.
         await within?.(tx);
         return deleted.map((r) => r.version_id);
      });
   }

   async setManifestPath(
      environmentId: string,
      packageName: string,
      versionId: string,
      manifestPath: string | null,
   ): Promise<Version> {
      // The owner is left as it is: only a bind that bound marks a host's
      // (markHostOwned). `host_owned` is still written for the release
      // before, which reads it (#2852): a row the backfill never reached
      // takes the owner's reading.
      const row = await this.db.get<Row>(
         `UPDATE versions SET revision = coalesce(revision, 1) + 1, manifest_path = ?, host_owned = coalesce(host_owned, owner LIKE 'host:%'), updated_at = ? WHERE ${KEY} RETURNING *`,
         [
            manifestPath,
            new Date().toISOString(),
            environmentId,
            packageName,
            versionId,
         ],
      );
      if (!row) throw versionNotFound(packageName, versionId);
      return mapRow(row);
   }

   /**
    * What a host binds the version to, in one transaction. Undefined, and nothing
    * written, unless it is in service with `contentHash`.
    */
   async bindVersion(
      environmentId: string,
      packageName: string,
      versionId: string,
      contentHash: string,
      {
         manifestPath,
         hostOwned,
         packageDescription,
         isLatestIfNone,
         ...contract
      }: VersionBindWrite,
   ): Promise<{ version: Version; promoted: boolean } | undefined> {
      const key = [environmentId, packageName, versionId] as [
         string,
         string,
         string,
      ];
      return this.db.transaction(async (tx) => {
         const now = new Date().toISOString();
         const promoted =
            isLatestIfNone === true &&
            (await readLatest(tx, environmentId, packageName)) === null;
         const row = await tx.get<Row>(
            `UPDATE versions SET revision = coalesce(revision, 1) + 1, promoted_at = coalesce(?, promoted_at), manifest_path = ?, host_owned = ? OR coalesce(host_owned, owner LIKE 'host:%'), owner = CASE WHEN ? AND coalesce(owner, '') NOT LIKE 'host:%' THEN 'host:legacy' ELSE owner END, updated_at = ? WHERE ${KEY} AND content_hash = ? AND archive_status IS DISTINCT FROM 'archive' RETURNING *`,
            [
               promoted ? now : null,
               manifestPath,
               hostOwned,
               hostOwned,
               now,
               ...key,
               contentHash,
            ],
         );
         if (!row) return undefined;
         await keepPublished(tx, key, contentHash, contract);
         await setOfPackage(
            tx,
            environmentId,
            packageName,
            {
               ...(packageDescription !== undefined && {
                  description: packageDescription,
               }),
               ...(promoted && { latest_version: versionId }),
            },
            now,
         );
         return { version: mapRow(row), promoted };
      });
   }

   /**
    * Record the file manifest of a version that has none: a version
    * published before it was kept, its files written to disk again. Never
    * replaces one.
    */
   async setFiles(
      environmentId: string,
      packageName: string,
      versionId: string,
      fileManifest: string,
   ): Promise<void> {
      await this.db.run(
         `UPDATE versions SET revision = coalesce(revision, 1) + 1, files = ?, updated_at = ? WHERE ${KEY} AND files IS NULL`,
         [
            fileManifest,
            new Date().toISOString(),
            environmentId,
            packageName,
            versionId,
         ],
      );
   }

   async setRestoreStatus(
      environmentId: string,
      packageName: string,
      versionId: string,
      status: VersionRestoreStatus | null,
   ): Promise<void> {
      await this.db.run(
         `UPDATE versions SET revision = coalesce(revision, 1) + 1, restore_status = ?, updated_at = ? WHERE ${KEY} AND restore_status IS DISTINCT FROM ?`,
         [
            status,
            new Date().toISOString(),
            environmentId,
            packageName,
            versionId,
            status,
         ],
      );
   }

   async markHostOwned(
      environmentId: string,
      packageName: string,
      versionId: string,
   ): Promise<void> {
      await this.db.run(
         // A v0 adopt: `host:legacy`, unless a host already owns it.
         `UPDATE versions SET revision = coalesce(revision, 1) + 1, host_owned = TRUE, owner = CASE WHEN owner LIKE 'host:%' THEN owner ELSE 'host:legacy' END, updated_at = ? WHERE ${KEY} AND (host_owned IS NOT TRUE OR owner IS NULL OR owner NOT LIKE 'host:%')`,
         [new Date().toISOString(), environmentId, packageName, versionId],
      );
   }

   async deleteByEnvironmentId(environmentId: string): Promise<void> {
      await this.db.run("DELETE FROM versions WHERE environment_id = ?", [
         environmentId,
      ]);
   }
}

/** What a publish or a host's bind knows of the version's contract, on its transaction. */
async function keepPublished(
   tx: CatalogQueries,
   key: [environmentId: string, packageName: string, versionId: string],
   contentHash: string,
   options: PublishedContract,
): Promise<void> {
   const now = new Date().toISOString();
   // A later capture does not change the one that the version has. This is none: the
   // version starts from it.
   if (options.wholeContract !== undefined) {
      await tx.run(
         `UPDATE version_contracts SET contract = NULL, contract_location = NULL, contract_file = NULL, contract_hash = NULL WHERE ${KEY}`,
         key,
      );
   }
   // Where the version's host keeps its contract, with the row: a
   // capture left for other content is forgotten with it.
   if (options.contractLocation !== undefined) {
      const guarded = await guardedRow(tx, key);
      await tx.run(
         `INSERT INTO version_contracts (environment_id, package_name, version_id, content_hash, contract_location, updated_at)
          VALUES (?, ?, ?, ?, ?, CAST(? AS TIMESTAMP))
          ON CONFLICT (environment_id, package_name, version_id) DO UPDATE SET
             contract = CASE WHEN version_contracts.content_hash IS NOT DISTINCT FROM excluded.content_hash THEN version_contracts.contract END,
             content_hash = excluded.content_hash,
             contract_location = excluded.contract_location,
             updated_at = excluded.updated_at`,
         [...key, contentHash, options.contractLocation, now],
      );
      if (guarded) await guardRow(tx, key);
   }
   // The contract the publish's load captured, with the row: a crash
   // or a failed write after the commit would otherwise leave the
   // version with none, and its next load would capture the warehouse
   // as it is then as its baseline.
   if (options.capturedContract !== undefined) {
      const captured = options.capturedContract;
      await tx.run(
         `INSERT INTO version_contracts (environment_id, package_name, version_id, content_hash, contract, updated_at)
          VALUES (?, ?, ?, ?, ?, CAST(? AS TIMESTAMP))
          ON CONFLICT (environment_id, package_name, version_id) DO UPDATE SET
             contract_location = CASE WHEN version_contracts.content_hash IS NOT DISTINCT FROM excluded.content_hash THEN version_contracts.contract_location END,
             content_hash = excluded.content_hash,
             contract = excluded.contract,
             updated_at = excluded.updated_at`,
         [...key, contentHash, captured.contract, now],
      );
   }
   if (options.namedContract !== undefined) {
      await nameContract(tx, key, contentHash, options.namedContract);
   }
   if (options.wholeContract !== undefined) {
      await keepWholeContract(tx, key, contentHash, options.wholeContract);
   }
   if (options.captureRequests !== undefined) {
      await putCaptureRequests(tx, key, contentHash, options.captureRequests);
   }
}

/**
 * The package's `latest`, read inside a transaction. A version is recorded
 * against an existing package row, so a missing one means the package was
 * deleted while this write waited (a further version's publish does not hold
 * the package lock a delete takes). Throwing rolls the transaction back rather
 * than leaving a version no package owns, and answers 404 as the package is
 * gone, not a 500.
 */
async function readLatest(
   tx: CatalogQueries,
   environmentId: string,
   packageName: string,
): Promise<string | null> {
   const pkg = await tx.get<{ latest_version: string | null }>(
      "SELECT latest_version FROM packages WHERE environment_id = ? AND name = ?",
      [environmentId, packageName],
   );
   if (!pkg) {
      throw new PackageNotFoundError(
         `Package ${packageName} has no registry row: it was deleted while this version was being written. Publish it again.`,
      );
   }
   return pkg.latest_version ?? null;
}

/** Sets `columns` of the package's row in one write; none writes nothing. */
async function setOfPackage(
   tx: CatalogQueries,
   environmentId: string,
   packageName: string,
   columns: { description?: string; latest_version?: string },
   now: string,
): Promise<void> {
   const names = Object.keys(columns);
   if (names.length === 0) return;
   await tx.run(
      `UPDATE packages SET revision = coalesce(revision, 1) + 1, ${names.map((name) => `${name} = ?`).join(", ")}, updated_at = ? WHERE environment_id = ? AND name = ?`,
      [...Object.values(columns), now, environmentId, packageName],
   );
}

/** Point `latest` at `next`, stamping when each side changed. */
async function movePointer(
   tx: CatalogQueries,
   environmentId: string,
   packageName: string,
   previous: string | null,
   next: string,
   now: string,
): Promise<void> {
   await tx.run(
      "UPDATE packages SET revision = coalesce(revision, 1) + 1, latest_version = ?, updated_at = ? WHERE environment_id = ? AND name = ?",
      [next, now, environmentId, packageName],
   );
   await tx.run(
      `UPDATE versions SET revision = coalesce(revision, 1) + 1, promoted_at = ?, updated_at = ? WHERE ${KEY}`,
      [now, now, environmentId, packageName, next],
   );
   if (previous !== null) {
      await stampDemoted(tx, environmentId, packageName, previous, now);
   }
}

async function stampDemoted(
   tx: CatalogQueries,
   environmentId: string,
   packageName: string,
   versionId: string,
   now: string,
): Promise<void> {
   await tx.run(
      `UPDATE versions SET revision = coalesce(revision, 1) + 1, demoted_at = ?, updated_at = ? WHERE ${KEY}`,
      [now, now, environmentId, packageName, versionId],
   );
}

function versionNotFound(packageName: string, versionId: string) {
   return new PackageVersionError(
      "VERSION_NOT_FOUND",
      `Package ${packageName} has no version ${versionId}.`,
   );
}

function mapRow(row: Row): Version {
   const text = (value: unknown): string | null =>
      value === null || value === undefined ? null : String(value);
   const date = (value: unknown): Date | null =>
      value === null || value === undefined ? null : new Date(value as string);
   return {
      versionId: row.version_id as string,
      environmentId: row.environment_id as string,
      packageName: row.package_name as string,
      dirName: row.dir_name as string,
      contentHash: row.content_hash as string,
      sourceLocation: text(row.source_location),
      manifestPath: text(row.manifest_path),
      // Read from the owner alone (#2852): `host_owned` is still written,
      // for the release before, but no longer read. Migration owner_and_run_columns settled
      // every row a release before 0.27.0 left without an owner, or with a
      // mark its owner did not say. Any code but `standalone` (or none) is a
      // host's, as decodeOwner in service/versions/version_owner reads it.
      hostOwned: isHostOwnerCode(text(row.owner)),
      owner: text(row.owner),
      fileManifest: text(row.files),
      restoreStatus: text(row.restore_status) as VersionRestoreStatus | null,
      // The column holds `archive` or `unarchive`.
      archived: row.archive_status === "archive",
      archivedAt: date(row.archived_at),
      promotedAt: date(row.promoted_at),
      demotedAt: date(row.demoted_at),
      description: text(row.description),
      gitRef: text(row.git_ref),
      createdAt: new Date(row.created_at as string),
      updatedAt: new Date(row.updated_at as string),
      revision: revisionOf(row),
      seq: row.seq === null || row.seq === undefined ? null : Number(row.seq),
      // A row the release before inserted has none: a publish.
      origin: (text(row.origin) ?? "publish") as VersionOrigin,
      parentVersion: text(row.parent_version),
      pinned: row.pinned === true,
   };
}

/**
 * A package with no versions left: its ledger, its runs (but its deleted
 * versions' own auto-runs and any run still going) and its row.
 */
async function deletePackageRows(
   tx: CatalogQueries,
   environmentId: string,
   packageName: string,
): Promise<void> {
   const byPackage = "WHERE environment_id = ? AND package_name = ?";
   for (const table of VERSION_TABLES) {
      await tx.run(`DELETE FROM ${table} ${byPackage}`, [
         environmentId,
         packageName,
      ]);
   }
   await tx.run(
      `DELETE FROM materializations ${byPackage} AND NOT (${OWED_RECLAIM_RUN}) AND NOT (${RUNNING_VERSION_RUN})`,
      [environmentId, packageName],
   );
   await pruneOrphanTargets(tx, environmentId);
   await tx.run("DELETE FROM packages WHERE environment_id = ? AND name = ?", [
      environmentId,
      packageName,
   ]);
   await forgetFailedFirstPublish(tx, environmentId, packageName);
}
