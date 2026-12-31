// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { logger } from "../../logger";
import type { CatalogDriver, CatalogQueries } from "../catalog_driver";
import type { EnvironmentChange, NamedSettings } from "../DatabaseInterface";
import {
   deleteSecret,
   type EntryRow,
   joinSettings,
   openEntry,
   readEntries,
   refuseLostSecrets,
   splitSettings,
   writeSettings,
} from "../secrets";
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

/** One entry a list write inserts or updates. */
interface PlannedEntry {
   item: NamedSettings;
   id: string;
   isNew: boolean;
   /** What the write logs of a row it replaces unsettled. */
   notice?: string;
}

/** What a list write changes, after every refusal it makes: the stored rows, and the entries to write. Writes nothing, and leaves each notice to the write. */
async function planList(
   q: CatalogQueries,
   table: "connections" | "storage_destinations",
   environmentId: string | null,
   next: readonly NamedSettings[],
): Promise<{
   rows: readonly { id: string; name: string }[];
   entries: PlannedEntry[];
}> {
   const wantedNames = new Set(next.map((item) => item.name));
   const rows = await q.all<EntryRow & { name: string }>(
      `SELECT id, name, type, settings, secret_ref FROM ${table} WHERE environment_id = ?`,
      [environmentId],
   );
   // What each kept row stores, as every reader reads it. An entry the store
   // cannot read whole is marked, so it alone is rewritten when it is sent.
   const { entries: kept } = await readEntries(
      q,
      table,
      rows.filter((row) => wantedNames.has(row.name)),
   );
   const byName = new Map(rows.map((row) => [row.name, row]));
   const entries: PlannedEntry[] = [];
   for (const item of next) {
      const row = byName.get(item.name);
      if (!row) {
         const id = newId();
         openEntry(table, id, item.config);
         entries.push({ item, id, isNew: true });
      } else if (
         row.type !== item.type ||
         !sameEntry(kept.get(row.id)!, joinedOf(item.config))
      ) {
         const notice = await refuseLostSecrets(
            q,
            table,
            row.id,
            item.name,
            item.config,
         );
         openEntry(table, row.id, item.config);
         entries.push({ item, id: row.id, isNew: false, notice });
      }
   }
   return { rows, entries };
}

async function replaceList(
   tx: CatalogQueries,
   table: "connections" | "storage_destinations",
   environmentId: string,
   next: readonly NamedSettings[],
   now: string,
   prune: boolean,
): Promise<void> {
   const { rows, entries } = await planList(tx, table, environmentId, next);
   const wantedNames = new Set(next.map((item) => item.name));
   for (const row of prune ? rows : []) {
      if (!wantedNames.has(row.name)) {
         await deleteSecret(tx, table, row.id);
         await tx.run(`DELETE FROM ${table} WHERE id = ?`, [row.id]);
      }
   }
   for (const { item, id, isNew, notice } of entries) {
      if (isNew) {
         await tx.run(
            `INSERT INTO ${table} (id, environment_id, name, type, config, created_at, updated_at) VALUES (?, ?, ?, ?, '{}', ?, ?)`,
            [id, environmentId, item.name, item.type, now, now],
         );
      } else {
         if (notice) logger.warn(notice);
         await tx.run(
            `UPDATE ${table} SET type = ?, revision = coalesce(revision, 1) + 1, updated_at = ? WHERE id = ?`,
            [item.type, now, id],
         );
      }
      await writeSettings(tx, table, id, item.config, now);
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
 * the entry's secret.
 */
function sameEntry(
   stored: Record<string, unknown>,
   next: Record<string, unknown>,
): boolean {
   const { attributes: _stored, ...before } = stored;
   const { attributes: _next, ...after } = next;
   return canonicalJson(before) === canonicalJson(after);
}
