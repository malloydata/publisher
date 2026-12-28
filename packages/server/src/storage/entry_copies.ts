// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The two copies a connection's or storage destination's row holds: the entry
 * in use (`settings` and the secret, secrets.ts) and `config`, which every
 * release up to this one also writes. One write sets both, so they differ
 * only when 0.26.1 or earlier, which knows `config` alone, wrote the entry
 * after a rollback. 0.32.0 reads `config` first, so an operator is told of an
 * entry it would change while both copies are still there.
 */

import { logger } from "../logger";
import { canonicalJson } from "../service/address/digest";
import type { CatalogDriver } from "./catalog_driver";
import { openConfig, SecretKeyError } from "./secret_cipher";
import { unreadableSecretField } from "./sealed_values";
import {
   joinSettings,
   readEntries,
   splitSettings,
   storedEntry,
} from "./secrets";

type CopiedTable = "connections" | "storage_destinations";

const KIND: Record<CopiedTable, string> = {
   connections: "Connection",
   storage_destinations: "Storage destination",
};

/**
 * Whether a row's `config` holds an entry that means another than `inUse`, as
 * `readEntries` answered it. False when there is nothing to compare: `config`
 * is `{}`, is no object or does not open with the keys set, or the entry in
 * use holds a secret that does not. Key order, what only the API answers with
 * and `attributes`, which a server derives from the type as it loads, are no
 * difference.
 */
export function configDiffers(
   table: CopiedTable,
   row: { id: string; config: unknown },
   inUse: Record<string, unknown>,
): boolean {
   const stored = storedEntry(row.config);
   if (stored === undefined || Object.keys(stored).length === 0) return false;
   if (unreadableSecretField(inUse) !== undefined) return false;
   let config: Record<string, unknown>;
   try {
      config = openConfig(
         stored,
         { table, rowId: row.id },
         `${table} row ${row.id}`,
      );
   } catch (error) {
      if (error instanceof SecretKeyError) return false;
      throw error;
   }
   return meaning(config) !== meaning(inUse);
}

/** What an entry says, as one text, in the form the store keeps it. */
function meaning(entry: Record<string, unknown>): string {
   const { settings, secrets } = splitSettings(entry);
   const { attributes: _derived, ...said } = joinSettings(settings, secrets);
   return canonicalJson(said);
}

/**
 * Log one warning for each connection and storage destination whose two
 * copies differ, at every start until the entry is sent again. Names the
 * environment and the entry, never a field or a value. Writes nothing.
 */
export async function warnOfDifferingEntries(db: CatalogDriver): Promise<void> {
   for (const table of ["connections", "storage_destinations"] as const) {
      const differing = await db.transaction(async (tx) => {
         const rows = await tx.all<{
            id: string;
            name: string;
            environment: string;
            config: unknown;
            settings: unknown;
            secret_ref: unknown;
         }>(
            `SELECT t.id, t.name, e.name AS environment, t.config, t.settings, t.secret_ref FROM ${table} t JOIN environments e ON e.id = t.environment_id ORDER BY e.name, t.name`,
         );
         const inUse = await readEntries(tx, table, rows, {
            skipUnreadable: true,
         });
         return rows.filter((row) => {
            const entry = inUse.get(row.id);
            return entry !== undefined && configDiffers(table, row, entry);
         });
      });
      for (const { environment, name } of differing) {
         logger.warn(
            `${KIND[table]} "${name}" in environment "${environment}" is stored as two copies that differ, which happens when 0.26.1 or earlier updated it after a rollback. This server uses the copy that 0.26.2 or later wrote, the one its API answers with. 0.32.0 will use the other copy: send this entry again if that is wrong`,
         );
      }
   }
}
