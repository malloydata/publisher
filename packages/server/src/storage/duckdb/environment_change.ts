// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { CatalogDriver, CatalogQueries } from "../catalog_driver";
import type { EnvironmentChange, NamedSettings } from "../DatabaseInterface";
import { deleteSecret, writeSettings } from "../secrets";
import { newId } from "./rows";
import { replaceSyncs } from "./SyncRepository";

/**
 * Write what an environment request changed, and nothing else, in one
 * transaction: its description when the readme changed, each list it carried
 * (connections, storage destinations) as the list's desired state, and its
 * syncs as `updateSyncs` writes them.
 * A row whose settings are unchanged is left as it is; one no longer listed
 * is deleted; a new name is inserted. A name is never deleted and inserted
 * again, which DuckDB would refuse as a duplicate key in one transaction.
 */
export async function applyEnvironmentChange(
   db: CatalogDriver,
   environmentId: string,
   change: EnvironmentChange,
): Promise<void> {
   if (
      change.description === undefined &&
      change.connections === undefined &&
      change.storageDestinations === undefined &&
      change.syncs === undefined
   ) {
      return;
   }
   await db.transaction(async (tx) => {
      const now = new Date().toISOString();
      if (change.description !== undefined) {
         await tx.run(
            // Only a description that differs (no README and an empty one
            // are the same), so an unchanged readme does not move the
            // revision.
            "UPDATE environments SET description = ?, revision = coalesce(revision, 1) + 1, updated_at = ? WHERE id = ? AND coalesce(description, '') <> coalesce(?, '')",
            [change.description, now, environmentId, change.description],
         );
      }
      if (change.connections !== undefined) {
         await replaceList(
            tx,
            "connections",
            environmentId,
            change.connections,
            now,
            change.prune?.connections ?? true,
         );
      }
      if (change.storageDestinations !== undefined) {
         await replaceList(
            tx,
            "storage_destinations",
            environmentId,
            change.storageDestinations,
            now,
            change.prune?.storageDestinations ?? true,
         );
      }
      if (change.syncs !== undefined) {
         await replaceSyncs(tx, environmentId, change.syncs);
      }
   });
}

async function replaceList(
   tx: CatalogQueries,
   table: "connections" | "storage_destinations",
   environmentId: string,
   next: readonly NamedSettings[],
   now: string,
   prune: boolean,
): Promise<void> {
   const rows = await tx.all<{
      id: string;
      name: string;
      type: string;
      config: unknown;
   }>(`SELECT id, name, type, config FROM ${table} WHERE environment_id = ?`, [
      environmentId,
   ]);
   const wanted = new Set(next.map((item) => item.name));
   for (const row of prune ? rows : []) {
      if (!wanted.has(row.name)) {
         await deleteSecret(tx, table, row.id);
         await tx.run(`DELETE FROM ${table} WHERE id = ?`, [row.id]);
      }
   }
   const byName = new Map(rows.map((row) => [row.name, row]));
   for (const item of next) {
      const config = JSON.stringify(item.config);
      const row = byName.get(item.name);
      if (!row) {
         const id = newId();
         await tx.run(
            `INSERT INTO ${table} (id, environment_id, name, type, config, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)`,
            [id, environmentId, item.name, item.type, config, now, now],
         );
         await writeSettings(tx, table, id, item.config, now);
      } else if (
         row.type !== item.type ||
         canonical(stored(row.config)) !== canonical(item.config)
      ) {
         await tx.run(
            `UPDATE ${table} SET type = ?, config = ?, revision = coalesce(revision, 1) + 1, updated_at = ? WHERE id = ?`,
            [item.type, config, now, row.id],
         );
         await writeSettings(tx, table, row.id, item.config, now);
      }
   }
}

/** A stored JSON column's value. */
function stored(value: unknown): unknown {
   return typeof value === "string" ? JSON.parse(value) : value;
}

/**
 * A value's JSON with every object's keys sorted: equal for the same settings
 * however a request ordered them, so a resend moves no revision. An array's
 * order is kept, since it can mean something.
 */
function canonical(value: unknown): string {
   const sorted = (v: unknown): unknown =>
      Array.isArray(v)
         ? v.map(sorted)
         : v && typeof v === "object"
           ? Object.fromEntries(
                Object.keys(v as Record<string, unknown>)
                   .sort()
                   .map((k) => [k, sorted((v as Record<string, unknown>)[k])]),
             )
           : v;
   return JSON.stringify(sorted(value));
}
