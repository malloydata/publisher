// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { CatalogDriver, CatalogQueries } from "../catalog_driver";
import type { EnvironmentChange, NamedSettings } from "../DatabaseInterface";
import {
   deleteSecret,
   joinSettings,
   readEntries,
   refuseLostSecrets,
   splitSettings,
   storedEntry,
   writeSettings,
} from "../secrets";
import { configDiffers } from "../entry_copies";
import { sealConfig } from "../secret_cipher";
import { unreadableSecretField } from "../sealed_values";
import { newId } from "./rows";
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
            change.sent ?? false,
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
            change.sent ?? false,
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
   sent: boolean,
): Promise<void> {
   const wantedNames = new Set(next.map((item) => item.name));
   const rows = await tx.all<{
      id: string;
      name: string;
      type: string;
      settings: unknown;
      secret_ref: unknown;
      config: unknown;
   }>(
      `SELECT id, name, type, settings, secret_ref, config FROM ${table} WHERE environment_id = ?`,
      [environmentId],
   );
   // What each kept row stores, read as every reader reads it: its settings
   // and secret, never `config`, which is written for the release before. A
   // row that cannot be read (its secret is gone) is left out, so it alone is
   // rewritten, which is how a resend repairs it.
   const kept = await readEntries(
      tx,
      table,
      rows.filter((row) => wantedNames.has(row.name)),
      { skipUnreadable: true },
   );
   for (const row of prune ? rows : []) {
      if (!wantedNames.has(row.name)) {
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
         !kept.has(row.id) ||
         !sameEntry(kept.get(row.id)!, joinedOf(item.config))
      ) {
         // A row that cannot be read may still hold a sealed secret in config.
         refuseLostSecrets(
            item.name,
            kept.get(row.id) ?? storedEntry(row.config) ?? {},
            item.config,
         );
         const config = configFor(row.id);
         await tx.run(
            `UPDATE ${table} SET type = ?, config = ?, revision = coalesce(revision, 1) + 1, updated_at = ? WHERE id = ?`,
            [item.type, config, now, row.id],
         );
         await writeSettings(tx, table, row.id, item.config, now);
      } else if (sent && configDiffers(table, row, kept.get(row.id)!)) {
         // Sent as it is in use, which is a choice between the row's two
         // copies: `config` takes it too, and the entry itself is unchanged.
         await tx.run(`UPDATE ${table} SET config = ? WHERE id = ?`, [
            configFor(row.id),
            row.id,
         ]);
      }
   }
}

/** An entry as the store keeps it, and reads it back. */
function joinedOf(config: Record<string, unknown>): Record<string, unknown> {
   const { settings, secrets } = splitSettings(config);
   return joinSettings(settings, secrets);
}

/**
 * Whether two entries, as the store keeps them, are one. Keys sorted: a
 * resend that orders them another way moves no revision. An environment
 * writes every entry it holds, so one whose secret no key opens, carried
 * through unchanged, is left alone with the only copy of its secret; its
 * `attributes`, which the server adds as it loads, are not a change, since
 * writing them beside that secret would be refused.
 */
function sameEntry(
   stored: Record<string, unknown>,
   next: Record<string, unknown>,
): boolean {
   if (unreadableSecretField(stored) === undefined) {
      return canonicalJson(stored) === canonicalJson(next);
   }
   const { attributes: _stored, ...before } = stored;
   const { attributes: _next, ...after } = next;
   return canonicalJson(before) === canonicalJson(after);
}
