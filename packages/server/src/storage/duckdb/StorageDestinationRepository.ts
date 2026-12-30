// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   DestinationPlaceOf,
   DestinationSchema,
   SchemaKey,
   StorageDestination,
} from "../DatabaseInterface";
import type { CatalogDriver, CatalogQueries } from "../catalog_driver";
import {
   deleteEnvironmentSecrets,
   deleteSecret,
   type EntryRow,
   readEntries,
   refuseLostSecrets,
   writeSettings,
} from "../secrets";
import { newId, Row, rowRevision, rowTimestamps } from "./rows";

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
      return this.db.transaction((tx) =>
         destinationsOf(
            tx,
            "SELECT * FROM storage_destinations WHERE environment_id = ? ORDER BY name",
            [environmentId],
         ),
      );
   }

   async getByName(
      environmentId: string,
      name: string,
   ): Promise<StorageDestination | null> {
      const [found] = await this.db.transaction((tx) =>
         destinationsOf(
            tx,
            "SELECT * FROM storage_destinations WHERE environment_id = ? AND name = ?",
            [environmentId, name],
         ),
      );
      return found ?? null;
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

      if (existing) {
         await this.db.transaction(async (tx) => {
            await refuseLostSecrets(
               tx,
               "storage_destinations",
               existing.id,
               existing.name,
               destination.config,
            );
            await tx.run(
               `UPDATE storage_destinations
                SET revision = coalesce(revision, 1) + 1, type = ?, updated_at = ?
              WHERE id = ?`,
               [destination.type, now.toISOString(), existing.id],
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
          VALUES (?, ?, ?, ?, '{}', ?, ?)`,
            [
               id,
               destination.environmentId,
               destination.name,
               destination.type,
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

/** Whether a destination building at `place` may build into the schema `key`: one whose catalog is unknown may, by schema name alone. */
export function mayBuildInto(
   place: DestinationSchema,
   key: SchemaKey,
): boolean {
   return (
      place.schemaName === key.schemaName.toLowerCase() &&
      (place.catalog === undefined || place.catalog === key.catalog)
   );
}

/** Where every stored destination builds, one whose secret cannot be read included. */
export async function storedDestinationPlaces(
   q: CatalogQueries,
   placeOf: DestinationPlaceOf,
): Promise<DestinationSchema[]> {
   const rows = await q.all<EntryRow>(
      "SELECT id, type, settings, secret_ref FROM storage_destinations",
   );
   const { entries } = await readEntries(q, "storage_destinations", rows);
   return rows.flatMap((row) => placeOf(entries.get(row.id)!) ?? []);
}

/** The destinations `sql` selects, each entry read from its settings and secret. */
async function destinationsOf(
   q: CatalogQueries,
   sql: string,
   params: unknown[],
): Promise<StorageDestination[]> {
   const rows = await q.all<Row>(sql, params);
   const { entries } = await readEntries(
      q,
      "storage_destinations",
      rows as unknown as EntryRow[],
   );
   return rows.map((row) => ({
      id: row.id as string,
      environmentId: row.environment_id as string,
      name: row.name as string,
      type: row.type as string,
      // The entry with its name and type, the row's own columns, as it was
      // written (a partial update merges over it); `resource` and
      // `withheldFields`, which only the API answers with, are not kept.
      config: {
         name: row.name as string,
         type: row.type as string,
         ...entries.get(row.id as string)!,
      },
      ...rowTimestamps(row),
      ...rowRevision(row),
   }));
}
