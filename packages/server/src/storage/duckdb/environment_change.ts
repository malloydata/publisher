// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { CatalogDriver, CatalogQueries } from "../catalog_driver";
import type {
   CatalogHash,
   DestinationPlaceOf,
   EnvironmentChange,
   NamedSettings,
   OwnedDestination,
} from "../DatabaseInterface";
import {
   deleteSecret,
   type EntryRow,
   joinSettings,
   readEntries,
   refuseLostSecrets,
   splitSettings,
   writeSettings,
} from "../secrets";
import { newId } from "./rows";
import { replaceCredentials } from "./CredentialRepository";
import { mayBuildInto } from "./StorageDestinationRepository";
import { replaceSyncs } from "./SyncRepository";
import { BadRequestError } from "../../errors";
import { canonicalJson } from "../../service/address/digest";

/**
 * Write what an environment request changed, and nothing else, in one
 * transaction: its description when the readme changed, each list it carried
 * (connections, storage destinations) as the list's desired state, and its
 * syncs and credentials as `updateSyncs` and `updateCredentials` write them.
 * A row whose settings are unchanged is left as it is; one no longer listed
 * is deleted; a new name is inserted. A name is never deleted and inserted
 * again, which DuckDB would refuse as a duplicate key in one transaction.
 *
 * A storage destination {@link ownedDestinations} finds refuses the change. A
 * `configured` change saves it, and answers it.
 */
export async function applyEnvironmentChange(
   db: CatalogDriver,
   environmentId: string,
   change: EnvironmentChange,
   placeOf: DestinationPlaceOf,
): Promise<{ owned: OwnedDestination[]; credentials: string[] }> {
   if (
      change.description === undefined &&
      change.connections === undefined &&
      change.storageDestinations === undefined &&
      change.syncs === undefined &&
      change.credentials === undefined
   ) {
      return { owned: [], credentials: [] };
   }
   return db.transaction(async (tx) => {
      let owned: OwnedDestination[] = [];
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
         if (change.configured) {
            owned = await ownedDestinations(
               tx,
               change.storageDestinations,
               placeOf,
            );
         } else {
            await refuseOwnedDestinations(
               tx,
               change.storageDestinations,
               placeOf,
            );
         }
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
      const credentials = change.credentials
         ? await replaceCredentials(tx, environmentId, change.credentials)
         : [];
      return { owned, credentials };
   });
}

/**
 * Refuses a storage destination {@link ownedDestinations} finds. Read in the
 * transaction that writes it (SchemaClaimRepository.claim).
 */
async function refuseOwnedDestinations(
   q: CatalogQueries,
   next: readonly NamedSettings[],
   placeOf: DestinationPlaceOf,
): Promise<void> {
   const [refused] = await ownedDestinations(q, next, placeOf);
   if (refused) {
      throw new BadRequestError(
         `Storage destination "${refused.name}" ${refused.reason}`,
      );
   }
}

/** See ResourceRepository.listOwnedDestinations. */
export async function ownedDestinations(
   q: CatalogQueries,
   next: readonly NamedSettings[],
   placeOf: DestinationPlaceOf,
): Promise<OwnedDestination[]> {
   if (next.length === 0) return [];
   const claims = (
      await q.all<{ catalog: CatalogHash; schema_name: string }>(
         `SELECT c.catalog, c.schema_name FROM schema_claims c
            JOIN environments e ON e.id = c.environment_id`,
      )
   ).map((row) => ({ catalog: row.catalog, schemaName: row.schema_name }));
   if (claims.length === 0) return [];
   return next.flatMap(({ name, config }) => {
      const place = placeOf(config);
      return place && claims.some((claim) => mayBuildInto(place, claim))
         ? [
              {
                 name,
                 reason: `${place.catalog ? `builds into "${place.schemaName}", a schema a #(pipeline) owns: its tables would sit beside the pipeline's.` : `may build into "${place.schemaName}", a schema a #(pipeline) owns: its settings do not tell its catalog, or cannot be read.`} Set ducklakeConnection.destinationSchema to a schema of its own (create the schema first with PUT /catalogs/{catalog}/schemas/{schema}).`,
              },
           ]
         : [];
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
   const wantedNames = new Set(next.map((item) => item.name));
   const rows = await tx.all<EntryRow & { name: string }>(
      `SELECT id, name, type, settings, secret_ref FROM ${table} WHERE environment_id = ?`,
      [environmentId],
   );
   // What each kept row stores, as every reader reads it. An entry the store
   // cannot read whole is marked, so it alone is rewritten when it is sent.
   const { entries: kept } = await readEntries(
      tx,
      table,
      rows.filter((row) => wantedNames.has(row.name)),
   );
   for (const row of prune ? rows : []) {
      if (!wantedNames.has(row.name)) {
         await deleteSecret(tx, table, row.id);
         await tx.run(`DELETE FROM ${table} WHERE id = ?`, [row.id]);
      }
   }
   const byName = new Map(rows.map((row) => [row.name, row]));
   for (const item of next) {
      const row = byName.get(item.name);
      if (!row) {
         const id = newId();
         await tx.run(
            `INSERT INTO ${table} (id, environment_id, name, type, config, created_at, updated_at) VALUES (?, ?, ?, ?, '{}', ?, ?)`,
            [id, environmentId, item.name, item.type, now, now],
         );
         await writeSettings(tx, table, id, item.config, now);
      } else if (
         row.type !== item.type ||
         !sameEntry(kept.get(row.id)!, joinedOf(item.config))
      ) {
         await refuseLostSecrets(tx, table, row.id, item.name, item.config);
         await tx.run(
            `UPDATE ${table} SET type = ?, revision = coalesce(revision, 1) + 1, updated_at = ? WHERE id = ?`,
            [item.type, now, row.id],
         );
         await writeSettings(tx, table, row.id, item.config, now);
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
