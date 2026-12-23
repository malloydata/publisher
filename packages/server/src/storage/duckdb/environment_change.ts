// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { CatalogDriver, CatalogQueries } from "../catalog_driver";
import type { EnvironmentChange, NamedSettings } from "../DatabaseInterface";
import { deleteSecret, writeSettings } from "../secrets";
import { openConfigLeniently, sealConfig } from "../secret_cipher";
import { newId, storedJson } from "./rows";
import { replaceSyncs } from "./SyncRepository";
import { canonicalJson } from "../../service/address/digest";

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
      // Sealed for the row it lands in: its own id, which a rename keeps.
      const configFor = (rowId: string) =>
         JSON.stringify(sealConfig(item.config, { table, rowId }));
      const row = byName.get(item.name);
      if (!row) {
         const id = newId();
         const config = configFor(id);
         await tx.run(
            `INSERT INTO ${table} (id, environment_id, name, type, config, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)`,
            [id, environmentId, item.name, item.type, config, now, now],
         );
         await writeSettings(tx, table, id, item.config, now);
      } else if (
         row.type !== item.type ||
         !sameConfig(table, row, item.config)
      ) {
         const config = configFor(row.id);
         await tx.run(
            `UPDATE ${table} SET type = ?, config = ?, revision = coalesce(revision, 1) + 1, updated_at = ? WHERE id = ?`,
            [item.type, config, now, row.id],
         );
         await writeSettings(tx, table, row.id, item.config, now);
      }
   }
}

/**
 * Whether a stored config, its secrets opened, is `next`. A secret no key
 * opens is compared as its envelope, as a read answers it: an environment
 * writes every entry it holds, and one it only carried through leaves the row,
 * and the only copy of its secret, alone. One that sends a new secret differs.
 */
function sameConfig(
   table: string,
   row: { id: string; config: unknown },
   next: Record<string, unknown>,
): boolean {
   const { config, unreadable } = openConfigLeniently(
      storedJson(row.config),
      { table, rowId: row.id },
      "a stored entry",
   );
   return unreadable.length > 0
      ? canonicalJson(asSent(config)) === canonicalJson(asSent(next))
      : canonicalJson(config) === canonicalJson(next);
}

/**
 * An entry without what the server adds to it as it loads. Writing one of
 * these beside a secret no key opens would be refused, not saved.
 */
function asSent(config: Record<string, unknown>): Record<string, unknown> {
   const {
      name: _name,
      type: _type,
      resource: _resource,
      attributes: _attributes,
      withheldFields: _withheldFields,
      ...sent
   } = config;
   return sent;
}
