// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { StorageDestination } from "../DatabaseInterface";
import type { CatalogDriver } from "../catalog_driver";
import {
   deleteEnvironmentSecrets,
   deleteSecret,
   writeSettings,
} from "../secrets";
import { openConfigLeniently, sealConfig } from "../secret_cipher";
import { newId, Row, rowRevision, rowTimestamps, storedJson } from "./rows";

/**
 * Persists an environment's storage destinations so they survive a restart, as
 * connections do.
 *
 * Smaller than {@link ConnectionRepository} on purpose: an environment replaces
 * its whole destination list, so an upsert keyed on `(environment_id, name)` and
 * a delete suffice. No `getById`, because no caller holds a destination id.
 */
export class StorageDestinationRepository {
   constructor(private db: CatalogDriver) {}

   async list(environmentId: string): Promise<StorageDestination[]> {
      const rows = await this.db.all<Row>(
         "SELECT * FROM storage_destinations WHERE environment_id = ? ORDER BY name",
         [environmentId],
      );
      return rows.map(mapToDestination);
   }

   async getByName(
      environmentId: string,
      name: string,
   ): Promise<StorageDestination | null> {
      const row = await this.db.get<Row>(
         "SELECT * FROM storage_destinations WHERE environment_id = ? AND name = ?",
         [environmentId, name],
      );
      return row ? mapToDestination(row) : null;
   }

   /**
    * Writes a destination, replacing any row with that name in the environment.
    * Keyed on name, not id, because config and the API address destinations by
    * name; the id is an internal handle.
    */
   async upsert(
      destination: Omit<
         StorageDestination,
         "id" | "createdAt" | "updatedAt" | "revision"
      >,
   ): Promise<StorageDestination> {
      const existing = await this.getByName(
         destination.environmentId,
         destination.name,
      );
      const now = new Date();
      const configFor = (rowId: string) =>
         JSON.stringify(
            sealConfig(destination.config, {
               table: "storage_destinations",
               rowId,
            }),
         );

      if (existing) {
         await this.db.transaction(async (tx) => {
            await tx.run(
               `UPDATE storage_destinations
                SET revision = coalesce(revision, 1) + 1, type = ?, config = ?, updated_at = ?
              WHERE id = ?`,
               [
                  destination.type,
                  configFor(existing.id),
                  now.toISOString(),
                  existing.id,
               ],
            );
            await writeSettings(
               tx,
               "storage_destinations",
               existing.id,
               destination.config,
               now.toISOString(),
            );
         });
         return {
            ...existing,
            ...destination,
            updatedAt: now,
            revision: existing.revision + 1,
         };
      }

      const id = newId();
      await this.db.transaction(async (tx) => {
         await tx.run(
            `INSERT INTO storage_destinations
             (id, environment_id, name, type, config, created_at, updated_at)
          VALUES (?, ?, ?, ?, ?, ?, ?)`,
            [
               id,
               destination.environmentId,
               destination.name,
               destination.type,
               configFor(id),
               now.toISOString(),
               now.toISOString(),
            ],
         );
         await writeSettings(
            tx,
            "storage_destinations",
            id,
            destination.config,
            now.toISOString(),
         );
      });
      return {
         id,
         ...destination,
         createdAt: now,
         updatedAt: now,
         revision: 1,
      };
   }

   async deleteById(id: string): Promise<void> {
      await this.db.transaction(async (tx) => {
         await deleteSecret(tx, "storage_destinations", id);
         await tx.run("DELETE FROM storage_destinations WHERE id = ?", [id]);
      });
   }

   /** One transaction, so a prune that fails part-way removes none of its rows. */
   async deleteByIds(ids: string[]): Promise<void> {
      if (ids.length === 0) return;
      await this.db.transaction(async (tx) => {
         for (const id of ids) {
            await deleteSecret(tx, "storage_destinations", id);
            await tx.run("DELETE FROM storage_destinations WHERE id = ?", [id]);
         }
      });
   }

   async deleteByEnvironmentId(environmentId: string): Promise<void> {
      await this.db.transaction(async (tx) => {
         await deleteEnvironmentSecrets(
            tx,
            "storage_destinations",
            environmentId,
         );
         await tx.run(
            "DELETE FROM storage_destinations WHERE environment_id = ?",
            [environmentId],
         );
      });
   }
}

function mapToDestination(row: Row): StorageDestination {
   return {
      id: row.id as string,
      environmentId: row.environment_id as string,
      name: row.name as string,
      type: row.type as string,
      // Leniently, as a connection is read: only this destination fails.
      config: openConfigLeniently(
         storedJson(row.config),
         { table: "storage_destinations", rowId: row.id as string },
         `storage destination ${row.name as string}`,
      ).config,
      ...rowTimestamps(row),
      ...rowRevision(row),
   };
}
