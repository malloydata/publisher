// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { PackageRecord } from "../DatabaseInterface";
import type { CatalogDriver, CatalogQueries } from "../catalog_driver";
import type { RevisionedWrite } from "../revision";
import { newId, Row, rowRevision, rowTimestamps, updateRow } from "./rows";

export class PackageRepository {
   constructor(private db: CatalogDriver) {}

   async listPackages(environmentId: string): Promise<PackageRecord[]> {
      const rows = await this.db.all<Row>(
         "SELECT * FROM packages WHERE environment_id = ? ORDER BY name",
         [environmentId],
      );
      return rows.map(mapToPackage);
   }

   async getPackageById(id: string): Promise<PackageRecord | null> {
      const row = await this.db.get<Row>(
         "SELECT * FROM packages WHERE id = ?",
         [id],
      );
      return row ? mapToPackage(row) : null;
   }

   async getPackageByName(
      environmentId: string,
      name: string,
   ): Promise<PackageRecord | null> {
      const row = await this.db.get<Row>(
         "SELECT * FROM packages WHERE environment_id = ? AND name = ?",
         [environmentId, name],
      );
      return row ? mapToPackage(row) : null;
   }

   async createPackage(
      pkg: Omit<PackageRecord, "id" | "createdAt" | "updatedAt" | "revision">,
   ): Promise<PackageRecord> {
      const id = newId();
      const now = new Date();

      const retired = await retiredManifestPath(this.db);
      await this.db.run(
         `INSERT INTO packages (id, environment_id, name, description${retired.column}, created_at, updated_at)
      VALUES (?, ?, ?, ?${retired.value}, ?, ?)`,
         [
            id,
            pkg.environmentId,
            pkg.name,
            pkg.description || null,
            now.toISOString(),
            now.toISOString(),
         ],
      );

      return {
         id,
         ...pkg,
         // Not written above: only the version calls move the pointer.
         latestVersion: null,
         createdAt: now,
         revision: 1,
         updatedAt: now,
      };
   }

   async updatePackage(
      id: string,
      updates: Partial<PackageRecord>,
      options: RevisionedWrite = {},
   ): Promise<PackageRecord> {
      const existing = await this.getPackageById(id);
      if (!existing) {
         throw new Error(`Package with id ${id} not found`);
      }

      await updateRow(
         this.db,
         "packages",
         id,
         {
            name: updates.name,
            description: updates.description,
         },
         [],
         options,
      );

      return this.getPackageById(id) as Promise<PackageRecord>;
   }

   async ensurePackage(environmentId: string, name: string): Promise<void> {
      const now = new Date().toISOString();
      const retired = await retiredManifestPath(this.db);
      await this.db.run(
         `INSERT INTO packages (id, environment_id, name, description${retired.column}, created_at, updated_at)
          SELECT ?, ?, ?, NULL${retired.value}, ?, ?
          WHERE NOT EXISTS (SELECT 1 FROM packages WHERE environment_id = ? AND name = ?)`,
         [newId(), environmentId, name, now, now, environmentId, name],
      );
   }

   async deletePackage(id: string): Promise<void> {
      await this.db.run("DELETE FROM packages WHERE id = ?", [id]);
   }

   async setPackageDescription(
      environmentId: string,
      name: string,
      description: string | null,
   ): Promise<boolean> {
      const row = await this.db.get<{ id: string }>(
         "UPDATE packages SET revision = coalesce(revision, 1) + 1, description = ?, updated_at = ? WHERE environment_id = ? AND name = ? RETURNING id",
         [description, new Date().toISOString(), environmentId, name],
      );
      return row !== null;
   }

   async deletePackagesByEnvironmentId(id: string): Promise<void> {
      await this.db.run("DELETE FROM packages WHERE environment_id = ?", [id]);
   }
}

/**
 * What an INSERT into `packages` gives the retired `manifest_path`
 * (RETIRED_COLUMNS, #2851), spliced after `description`. Nothing reads it,
 * but it is NOT NULL with no default: while the store has it an INSERT must
 * write it (`''`, its only value), and once a later release has dropped it
 * (a rollback to this one) an INSERT must not name it. `metadata`, nullable,
 * is simply never named.
 */
export async function retiredManifestPath(
   q: CatalogQueries,
): Promise<{ column: string; value: string }> {
   const present = await q.get<{ one: number }>(
      `SELECT 1 AS one FROM information_schema.columns
       WHERE table_catalog = current_database() AND table_schema = current_schema()
         AND table_name = 'packages' AND column_name = 'manifest_path'`,
   );
   return present
      ? { column: ", manifest_path", value: ", ''" }
      : { column: "", value: "" };
}

function mapToPackage(row: Row): PackageRecord {
   return {
      id: row.id as string,
      environmentId: row.environment_id as string,
      name: row.name as string,
      description: row.description as string | undefined,
      ...rowTimestamps(row),
      ...rowRevision(row),
      latestVersion: (row.latest_version as string | null) ?? null,
   };
}
