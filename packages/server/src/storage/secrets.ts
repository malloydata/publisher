// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { isSecretFieldName } from "../redaction";
import type { CatalogQueries } from "./catalog_driver";

/** A table whose rows carry settings and a secret: docs/publisher-v1.md. */
export type SettingsTable = "connections" | "storage_destinations";

// The entry's own columns, and what only the API answers with.
const NOT_SETTINGS = new Set(["name", "type", "resource", "withheldFields"]);

/**
 * A connection or destination entry as the store splits it: its
 * storage-owned settings, with no secret inside, and its secrets (every value
 * under a secret's name, at the same path), or null when it has none.
 */
export function splitSettings(config: Record<string, unknown>): {
   settings: Record<string, unknown>;
   secrets: Record<string, unknown> | null;
} {
   const settings: Record<string, unknown> = { schemaVersion: 1 };
   const secrets: Record<string, unknown> = {};
   for (const [key, value] of Object.entries(config)) {
      if (!NOT_SETTINGS.has(key)) place(key, value, settings, secrets);
   }
   return {
      settings,
      secrets: Object.keys(secrets).length > 0 ? secrets : null,
   };
}

function place(
   key: string,
   value: unknown,
   settings: Record<string, unknown>,
   secrets: Record<string, unknown>,
): void {
   if (isSecretFieldName(key)) {
      secrets[key] = value;
   } else if (value && typeof value === "object" && !Array.isArray(value)) {
      const nestedSettings: Record<string, unknown> = {};
      const nestedSecrets: Record<string, unknown> = {};
      for (const [k, v] of Object.entries(value)) {
         place(k, v, nestedSettings, nestedSecrets);
      }
      settings[key] = nestedSettings;
      if (Object.keys(nestedSecrets).length > 0) secrets[key] = nestedSecrets;
   } else {
      settings[key] = value;
   }
}

/** The secret a row owns: derived from the row, so a delete can find it. */
export function secretRef(table: SettingsTable, id: string): string {
   return `${table}/${id}`;
}

/**
 * Write a row's settings and secret from the entry its `config` holds, on
 * `q` (the transaction that wrote the row). A row with no secret owns none.
 */
export async function writeSettings(
   q: CatalogQueries,
   table: SettingsTable,
   id: string,
   config: Record<string, unknown>,
   now: string,
): Promise<void> {
   const { settings, secrets } = splitSettings(config);
   const ref = secretRef(table, id);
   if (secrets === null) {
      await q.run("DELETE FROM secrets WHERE ref = ?", [ref]);
   } else {
      const text = JSON.stringify(secrets);
      const updated = await q.all(
         "UPDATE secrets SET ciphertext = ?, updated_at = ? WHERE ref = ? RETURNING ref",
         [text, now, ref],
      );
      if (updated.length === 0) {
         await q.run(
            "INSERT INTO secrets (ref, ciphertext, key_id, created_at, updated_at) VALUES (?, ?, NULL, ?, ?)",
            [ref, text, now, now],
         );
      }
   }
   await q.run(
      `UPDATE ${table} SET settings = ?, secret_ref = ? WHERE id = ?`,
      [JSON.stringify(settings), secrets === null ? null : ref, id],
   );
}

/** Delete the secret of one row, on the transaction that deletes it. */
export async function deleteSecret(
   q: CatalogQueries,
   table: SettingsTable,
   id: string,
): Promise<void> {
   await q.run("DELETE FROM secrets WHERE ref = ?", [secretRef(table, id)]);
}

/** Delete the secrets of every row an environment holds in `table`. */
export async function deleteEnvironmentSecrets(
   q: CatalogQueries,
   table: SettingsTable,
   environmentId: string,
): Promise<void> {
   await q.run(
      `DELETE FROM secrets WHERE ref IN (SELECT ? || id FROM ${table} WHERE environment_id = ?)`,
      [`${table}/`, environmentId],
   );
}
