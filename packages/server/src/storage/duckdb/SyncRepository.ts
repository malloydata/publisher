// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { isDeepStrictEqual } from "node:util";
import type { SyncInput, SyncRecord } from "../DatabaseInterface";
import type { CatalogDriver, CatalogQueries } from "../catalog_driver";
import {
   deleteSecrets,
   readSecrets,
   secretRef,
   syncRowId,
   writeSecrets,
} from "../secrets";
import { Row, rowRevision, rowTimestamps } from "./rows";

const SELECT_SYNCS = "SELECT * FROM syncs WHERE environment_id = ?";

/** The syncs these rows hold, with the secrets their `secret_ref`s name. */
async function syncsOf(q: CatalogQueries, rows: Row[]): Promise<SyncRecord[]> {
   const secrets = await readSecrets(
      q,
      rows.flatMap((row) => (row.secret_ref ? [row.secret_ref as string] : [])),
   );
   return rows.map((row) => mapToSync(row, secrets));
}

// An environment's delete removes its syncs in its own cascade (EnvironmentRepository).
export class SyncRepository {
   constructor(private db: CatalogDriver) {}

   // The rows and their secrets in one transaction, so a write between the two statements is never half read.
   async list(environmentId: string): Promise<SyncRecord[]> {
      return this.db.transaction(async (tx) =>
         syncsOf(
            tx,
            await tx.all<Row>(`${SELECT_SYNCS} ORDER BY name`, [environmentId]),
         ),
      );
   }

   /** The names alone: no secret is read, so an unreadable one does not fail it. */
   async listNames(environmentId: string): Promise<string[]> {
      const rows = await this.db.all<{ name: string }>(
         "SELECT name FROM syncs WHERE environment_id = ? ORDER BY name",
         [environmentId],
      );
      return rows.map((row) => row.name);
   }

   async get(environmentId: string, name: string): Promise<SyncRecord | null> {
      return this.db.transaction(async (tx) => {
         const row = await tx.get<Row>(`${SELECT_SYNCS} AND name = ?`, [
            environmentId,
            name,
         ]);
         return row ? (await syncsOf(tx, [row]))[0] : null;
      });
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
         return replaceSyncs(tx, env.id as string, decide);
      });
   }
}

/**
 * The environment's syncs as `decide` makes them from what `tx` reads, written
 * on `tx` (an environment change's transaction, or `update`'s): answers the
 * list as written.
 */
export async function replaceSyncs(
   tx: CatalogQueries,
   environmentId: string,
   decide: (current: SyncRecord[]) => SyncInput[],
): Promise<SyncRecord[]> {
   const listed = async () =>
      syncsOf(
         tx,
         await tx.all<Row>(`${SELECT_SYNCS} ORDER BY name`, [environmentId]),
      );
   const stored = await listed();
   const wrote = await write(tx, environmentId, stored, decide(stored));
   return wrote ? listed() : stored;
}

/** The same statements however many syncs: a delete of what is no longer listed (and of its secrets), an upsert of what changed (and of its secrets). Whether it wrote anything. */
async function write(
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
      await deleteSecrets(
         tx,
         "syncs",
         dropped.map((sync) => syncRowId(environmentId, sync.name)),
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
   const owned = writes.map((sync) => ({
      id: syncRowId(environmentId, sync.name),
      secrets: Object.keys(sync.secrets).length > 0 ? sync.secrets : null,
   }));
   await writeSecrets(tx, "syncs", owned, now);
   await tx.run(
      `INSERT INTO syncs
          (environment_id, name, source, package_name, settings, secret_ref, created_at, updated_at)
       VALUES ${writes.map(() => "(?, ?, ?, ?, ?, ?, ?, ?)").join(", ")}
       ON CONFLICT (environment_id, name) DO UPDATE SET
          revision = syncs.revision + 1,
          source = excluded.source,
          package_name = excluded.package_name,
          settings = excluded.settings,
          secret_ref = excluded.secret_ref,
          updated_at = excluded.updated_at`,
      writes.flatMap((sync, i) => [
         environmentId,
         sync.name,
         sync.source,
         sync.package,
         JSON.stringify(sync.settings),
         owned[i].secrets === null ? null : secretRef("syncs", owned[i].id),
         now,
         now,
      ]),
   );
   return true;
}

function mapToSync(
   row: Row,
   secrets: ReadonlyMap<string, Record<string, unknown>>,
): SyncRecord {
   return {
      environmentId: row.environment_id as string,
      name: row.name as string,
      source: row.source as string,
      package: row.package_name as string,
      settings: JSON.parse(row.settings as string),
      secrets: (secrets.get(row.secret_ref as string) ?? {}) as Record<
         string,
         string
      >,
      ...rowTimestamps(row),
      ...rowRevision(row),
   };
}
