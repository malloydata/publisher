// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { isDeepStrictEqual } from "node:util";
import type { SyncInput, SyncRecord } from "../DatabaseInterface";
import type { CatalogDriver, CatalogQueries } from "../catalog_driver";
import { Row, rowRevision, rowTimestamps } from "./rows";

// An environment's delete removes its syncs in its own cascade (EnvironmentRepository).
export class SyncRepository {
   constructor(private db: CatalogDriver) {}

   async list(environmentId: string): Promise<SyncRecord[]> {
      const rows = await this.db.all<Row>(
         "SELECT * FROM syncs WHERE environment_id = ? ORDER BY name",
         [environmentId],
      );
      return rows.map(mapToSync);
   }

   async get(environmentId: string, name: string): Promise<SyncRecord | null> {
      const row = await this.db.get<Row>(
         "SELECT * FROM syncs WHERE environment_id = ? AND name = ?",
         [environmentId, name],
      );
      return row ? mapToSync(row) : null;
   }

   /** Reads, decides and writes in one transaction, so a concurrent push is never merged over a stale read; answers what it wrote, or undefined when the environment has no row. */
   async update(
      environment: string,
      decide: (current: SyncRecord[]) => SyncInput[],
   ): Promise<SyncRecord[] | undefined> {
      return this.db.transaction(async (tx) => {
         const env = await tx.get<Row>(
            "SELECT id FROM environments WHERE name = ?",
            [environment],
         );
         if (!env) return undefined;
         const environmentId = env.id as string;
         const listed = async () =>
            (
               await tx.all<Row>(
                  "SELECT * FROM syncs WHERE environment_id = ? ORDER BY name",
                  [environmentId],
               )
            ).map(mapToSync);
         const stored = await listed();
         const wrote = await this.write(
            tx,
            environmentId,
            stored,
            decide(stored),
         );
         return wrote ? listed() : stored;
      });
   }

   /** Two statements however many syncs: one delete of what is no longer listed, one upsert of what changed. Whether it wrote anything. */
   private async write(
      tx: CatalogQueries,
      environmentId: string,
      stored: SyncRecord[],
      next: SyncInput[],
   ): Promise<boolean> {
      const kept = new Set(next.map((sync) => sync.name));
      const dropped = stored.filter((sync) => !kept.has(sync.name));
      if (dropped.length > 0) {
         await tx.run(
            `DELETE FROM syncs WHERE environment_id = ? AND name IN (${dropped.map(() => "?").join(", ")})`,
            [environmentId, ...dropped.map((sync) => sync.name)],
         );
      }
      const byName = new Map(stored.map((sync) => [sync.name, sync]));
      const writes = next.filter((sync) => {
         const before = byName.get(sync.name);
         return (
            !before ||
            before.source !== sync.source ||
            before.package !== sync.package ||
            !isDeepStrictEqual(before.settings, sync.settings) ||
            !isDeepStrictEqual(before.secrets, sync.secrets)
         );
      });
      if (writes.length === 0) return dropped.length > 0;
      const now = new Date().toISOString();
      await tx.run(
         `INSERT INTO syncs
             (environment_id, name, source, package_name, settings, secrets, created_at, updated_at)
          VALUES ${writes.map(() => "(?, ?, ?, ?, ?, ?, ?, ?)").join(", ")}
          ON CONFLICT (environment_id, name) DO UPDATE SET
             revision = syncs.revision + 1,
             source = excluded.source,
             package_name = excluded.package_name,
             settings = excluded.settings,
             secrets = excluded.secrets,
             updated_at = excluded.updated_at`,
         writes.flatMap((sync) => [
            environmentId,
            sync.name,
            sync.source,
            sync.package,
            JSON.stringify(sync.settings),
            JSON.stringify(sync.secrets),
            now,
            now,
         ]),
      );
      return true;
   }
}

function mapToSync(row: Row): SyncRecord {
   return {
      environmentId: row.environment_id as string,
      name: row.name as string,
      source: row.source as string,
      package: row.package_name as string,
      settings: JSON.parse(row.settings as string),
      secrets: JSON.parse(row.secrets as string),
      ...rowTimestamps(row),
      ...rowRevision(row),
   };
}
