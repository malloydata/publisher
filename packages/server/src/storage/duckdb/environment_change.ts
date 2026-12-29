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
import { configDiffers, settledConfig } from "../entry_copies";
import { sealConfig } from "../secret_cipher";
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

/**
 * Refuse what {@link applyEnvironmentChange} would refuse of the lists `change`
 * carries, and write nothing. `environmentId` is null for an environment with
 * no row.
 */
export async function refuseEnvironmentChange(
   q: CatalogQueries,
   environmentId: string | null,
   change: Pick<EnvironmentChange, "connections" | "storageDestinations">,
): Promise<void> {
   if (change.connections !== undefined) {
      await planList(q, "connections", environmentId, change.connections);
   }
   if (change.storageDestinations !== undefined) {
      await planList(
         q,
         "storage_destinations",
         environmentId,
         change.storageDestinations,
      );
   }
}

/** One entry a list write inserts or updates, its `config` as the row will hold it. */
interface PlannedEntry {
   item: NamedSettings;
   id: string;
   isNew: boolean;
   config: string;
}

/** A row a list write leaves as it is: what it stores, and the entry sent for it, which says the same. */
interface UnchangedEntry {
   item: NamedSettings;
   row: { id: string; config: unknown };
   inUse: Record<string, unknown>;
}

/** What a list write changes, after every refusal it makes: the stored rows, the entries to write, and those that stay. Writes nothing. */
async function planList(
   q: CatalogQueries,
   table: "connections" | "storage_destinations",
   environmentId: string | null,
   next: readonly NamedSettings[],
): Promise<{
   rows: readonly { id: string; name: string }[];
   entries: PlannedEntry[];
   unchanged: UnchangedEntry[];
}> {
   const wantedNames = new Set(next.map((item) => item.name));
   const rows = await q.all<{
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
      q,
      table,
      rows.filter((row) => wantedNames.has(row.name)),
      { skipUnreadable: true },
   );
   const byName = new Map(rows.map((row) => [row.name, row]));
   const entries: PlannedEntry[] = [];
   const unchanged: UnchangedEntry[] = [];
   for (const item of next) {
      const row = byName.get(item.name);
      const inUse = row && kept.get(row.id);
      if (
         row &&
         row.type === item.type &&
         inUse &&
         sameEntry(inUse, joinedOf(item.config))
      ) {
         unchanged.push({ item, row, inUse });
         continue;
      }
      if (row) {
         // A row that cannot be read may still hold a sealed secret in config.
         refuseLostSecrets(
            item.name,
            inUse ?? storedEntry(row.config) ?? {},
            item.config,
         );
      }
      const id = row?.id ?? newId();
      entries.push({
         item,
         id,
         isNew: row === undefined,
         config: configFor(table, id, item),
      });
   }
   return { rows, entries, unchanged };
}

/** An entry's `config`, sealed for the row it lands in: its own id, which a rename keeps. */
function configFor(
   table: "connections" | "storage_destinations",
   rowId: string,
   item: NamedSettings,
): string {
   return JSON.stringify(sealConfig(item.config, { table, rowId }));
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
   const { rows, entries, unchanged } = await planList(
      tx,
      table,
      environmentId,
      next,
   );
   const wantedNames = new Set(next.map((item) => item.name));
   for (const row of prune ? rows : []) {
      if (!wantedNames.has(row.name)) {
         await deleteSecret(tx, table, row.id);
         await tx.run(`DELETE FROM ${table} WHERE id = ?`, [row.id]);
      }
   }
   for (const { item, id, isNew, config } of entries) {
      if (isNew) {
         await tx.run(
            `INSERT INTO ${table} (id, environment_id, name, type, config, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)`,
            [id, environmentId, item.name, item.type, config, now, now],
         );
      } else {
         await tx.run(
            `UPDATE ${table} SET type = ?, config = ?, revision = coalesce(revision, 1) + 1, updated_at = ? WHERE id = ?`,
            [item.type, config, now, id],
         );
      }
      await writeSettings(tx, table, id, item.config, now);
   }
   for (const { item, row, inUse } of sent ? unchanged : []) {
      if (configDiffers(table, row, inUse)) {
         // Sent as it is in use, which is a choice between the row's two
         // copies: the other one goes, and the entry itself is unchanged.
         await tx.run(`UPDATE ${table} SET config = ? WHERE id = ?`, [
            await settledConfig(
               tx,
               table,
               row.id,
               configFor(table, row.id, item),
            ),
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
 * writes every entry it holds, with the `attributes` the server adds as it
 * loads, which are not a change: a write would be refused where no key opens
 * the entry's secret, and would store an encrypted one as plaintext.
 */
function sameEntry(
   stored: Record<string, unknown>,
   next: Record<string, unknown>,
): boolean {
   const { attributes: _stored, ...before } = stored;
   const { attributes: _next, ...after } = next;
   return canonicalJson(before) === canonicalJson(after);
}
