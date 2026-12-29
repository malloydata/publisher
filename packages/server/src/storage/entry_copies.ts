// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The two copies a connection's or storage destination's row holds: the entry
 * in use (`settings` and the secret, secrets.ts) and `config`, which every
 * release up to this one also writes. One write sets both, so they differ
 * only when 0.26.1 or earlier, which knows `config` alone, wrote the entry
 * after a rollback. 0.32.0 uses the other copy, unless a secret is missing
 * from it, so an operator is told of an entry it may change while both copies
 * are still there.
 */

import { logger } from "../logger";
import { canonicalJson } from "../service/address/digest";
import type { CatalogDriver, CatalogQueries } from "./catalog_driver";
import { openConfig, SecretKeyError } from "./secret_cipher";
import {
   looksSealed,
   namedSecretFields,
   unreadableSecretField,
} from "./sealed_values";
import { readEntries, secretRef, splitSettings, storedEntry } from "./secrets";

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
 * difference. Nor is a `config` that holds none of the entry's secrets: it
 * is a copy the secrets were taken out of, not another entry.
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
   const [copy, entry] = [meaning(config), meaning(inUse)];
   return (
      copy.settings !== entry.settings ||
      (copy.secrets !== undefined && copy.secrets !== entry.secrets)
   );
}

/** What an entry says, as text, in the form the store keeps it; no `secrets` when it holds none. */
function meaning(entry: Record<string, unknown>): {
   settings: string;
   secrets?: string;
} {
   const { settings, secrets } = splitSettings(entry);
   const { attributes: _derived, ...said } = settings;
   return {
      settings: canonicalJson(said),
      ...(namedSecretFields(secrets) === undefined
         ? {}
         : { secrets: canonicalJson(secrets) }),
   };
}

/**
 * The `config` that ends a difference in favor of the entry in use, which
 * stays as it is: the entry itself, or `{}`, no second copy, while its secret
 * is encrypted, so that the secret is not written beside it as plaintext.
 */
export async function settledConfig(
   q: CatalogQueries,
   table: CopiedTable,
   id: string,
   entry: string,
): Promise<string> {
   const secret = await q.get<{ ciphertext: string }>(
      "SELECT ciphertext FROM secrets WHERE ref = ?",
      [secretRef(table, id)],
   );
   return looksSealed(secret?.ciphertext) ? "{}" : entry;
}

/** A stored name as a log line shows it: quoted, on one line, with no control character. */
function shown(name: string): string {
   return JSON.stringify(name).replace(
      /[\u007f-\u009f\u2028\u2029]/g,
      (c) => `\\u${c.charCodeAt(0).toString(16).padStart(4, "0")}`,
   );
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
            `${KIND[table]} ${shown(name)} in environment ${shown(environment)} is stored as two copies that differ, which happens when 0.26.1 or earlier updated it after a rollback. This server uses the copy that 0.26.2 or later wrote, the one its API answers with. 0.32.0 may use the other copy: send this entry again if that is wrong`,
         );
      }
   }
}
