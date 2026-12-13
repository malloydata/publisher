// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { PackageRecord } from "../DatabaseInterface";
import type { CatalogDriver } from "../catalog_driver";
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

      await this.db.run(
         `INSERT INTO packages (id, environment_id, name, description, manifest_path, metadata, created_at, updated_at)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
         [
            id,
            pkg.environmentId,
            pkg.name,
            pkg.description || null,
            pkg.manifestPath,
            pkg.metadata ? JSON.stringify(pkg.metadata) : null,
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
            manifest_path: updates.manifestPath,
            metadata:
               updates.metadata !== undefined
                  ? JSON.stringify(updates.metadata)
                  : undefined,
         },
         [],
         options,
      );

      return this.getPackageById(id) as Promise<PackageRecord>;
   }

   async ensurePackage(environmentId: string, name: string): Promise<void> {
      const now = new Date().toISOString();
      await this.db.run(
         `INSERT INTO packages (id, environment_id, name, description, manifest_path, metadata, created_at, updated_at)
          SELECT ?, ?, ?, NULL, '', '{}', ?, ?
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

function mapToPackage(row: Row): PackageRecord {
   return {
      id: row.id as string,
      environmentId: row.environment_id as string,
      name: row.name as string,
      description: row.description as string | undefined,
      manifestPath: row.manifest_path as string,
      metadata: row.metadata ? JSON.parse(row.metadata as string) : undefined,
      ...rowTimestamps(row),
      ...rowRevision(row),
      latestVersion: (row.latest_version as string | null) ?? null,
   };
}
