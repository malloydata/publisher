// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { isSecretFieldName } from "../redaction";
import type { CatalogDriver, CatalogQueries } from "./catalog_driver";
import {
   configSecretState,
   envelopeKeyId,
   type Keyring,
   keyring,
   openConfig,
   openConfigLeniently,
   openSecretRow,
   parseSecretJson,
   SecretKeyError,
   sealConfig,
   sealSecretRow,
   sealsOnWrite,
} from "./secret_cipher";
import { looksSealed, unreadableSecretField } from "./sealed_values";
import { storedJson } from "./duckdb/rows";
import { logger } from "../logger";

/** A table whose rows carry settings and a secret: docs/publisher-v1.md. */
type SettingsTable = "connections" | "storage_destinations" | "syncs";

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
      return;
   }
   const { kept, secret } = split(value);
   settings[key] = kept;
   if (secret !== undefined) secrets[key] = secret;
}

/**
 * A value's settings and its secrets: an object's fields placed one by one,
 * an array's elements at their indices in both (an element with no secret is
 * null among the secrets), anything else kept whole.
 */
function split(value: unknown): { kept: unknown; secret?: unknown } {
   if (Array.isArray(value)) {
      const parts = value.map(split);
      return parts.some((p) => p.secret !== undefined)
         ? {
              kept: parts.map((p) => p.kept),
              secret: parts.map((p) => p.secret ?? null),
           }
         : { kept: parts.map((p) => p.kept) };
   }
   if (value && typeof value === "object") {
      const kept: Record<string, unknown> = {};
      const secret: Record<string, unknown> = {};
      for (const [k, v] of Object.entries(value)) place(k, v, kept, secret);
      return Object.keys(secret).length > 0 ? { kept, secret } : { kept };
   }
   return { kept: value };
}

/** A sync has no id column: its secret is derived from its environment's id and its name. */
export function syncRowId(environmentId: string, name: string): string {
   return `${environmentId}/${name}`;
}

/** The SQL that gives a row's id as its secret's ref derives it. */
const ROW_ID_SQL: Record<SettingsTable, string> = {
   connections: "id",
   storage_destinations: "id",
   syncs: "environment_id || '/' || name",
};

/** The secret a row owns: derived from the row, so a delete can find it. */
export function secretRef(table: SettingsTable, id: string): string {
   return `${refPrefix(table)}${id}`;
}

/** The tables whose rows own secrets, each under its own ref prefix. */
const SETTINGS_TABLES: readonly SettingsTable[] = [
   "connections",
   "storage_destinations",
   "syncs",
];

/** The prefix of every secret ref a row of `table` owns. */
function refPrefix(table: SettingsTable): string {
   return `${table}/`;
}

/**
 * Write the secrets of rows of `table`, on `q` (the transaction that writes
 * the rows): one statement for those that have some, one for those that have
 * none, which own no secret.
 */
export async function writeSecrets(
   q: CatalogQueries,
   table: SettingsTable,
   entries: readonly { id: string; secrets: Record<string, unknown> | null }[],
   now: string,
): Promise<void> {
   await deleteSecrets(
      q,
      table,
      entries.filter((e) => e.secrets === null).map((e) => e.id),
   );
   const set = entries.filter((e) => e.secrets !== null);
   if (set.length === 0) return;
   await q.run(
      `INSERT INTO secrets (ref, ciphertext, key_id, created_at, updated_at)
       VALUES ${set.map(() => "(?, ?, ?, ?, ?)").join(", ")}
       ON CONFLICT (ref) DO UPDATE SET
          ciphertext = excluded.ciphertext,
          key_id = excluded.key_id,
          updated_at = excluded.updated_at`,
      set.flatMap((e) => {
         // Sealed under store.secretsKey once this release seals (key_id
         // names it), plaintext with key_id NULL otherwise.
         const ref = secretRef(table, e.id);
         const sealed = sealSecretRow(JSON.stringify(e.secrets), ref);
         return [ref, sealed.ciphertext, sealed.keyId, now, now];
      }),
   );
}

/** What {@link readSecrets} read: each opened secret by ref, and the refs no key opens. */
export interface SecretsRead {
   found: Map<string, Record<string, unknown>>;
   unreadable: Set<string>;
}

/**
 * The secrets the rows `refs` name, by ref, on `q`: the one place a stored
 * secret is read, and so where it is decrypted. `key_id` is NULL while
 * nothing is encrypted; a sealed one is opened with the key its envelope
 * names (secret_cipher.ts). A row no key opens is listed in `unreadable`,
 * never read as text, so only its own entry goes without it: the rest of the
 * environment still reads, and its writer can keep the row (SyncRepository).
 * Named in the log, never quoted.
 */
export async function readSecrets(
   q: CatalogQueries,
   refs: readonly string[],
): Promise<SecretsRead> {
   const read: SecretsRead = { found: new Map(), unreadable: new Set() };
   if (refs.length === 0) return read;
   const rows = await q.all<{
      ref: string;
      ciphertext: string;
      key_id: string | null;
   }>(
      `SELECT ref, ciphertext, key_id FROM secrets WHERE ref IN (${refs.map(() => "?").join(", ")})`,
      [...refs],
   );
   for (const row of rows) {
      try {
         read.found.set(
            row.ref,
            parseSecretJson(openSecretRow(row), row.ref) as Record<
               string,
               unknown
            >,
         );
      } catch (error) {
         if (!(error instanceof SecretKeyError)) throw error;
         read.unreadable.add(row.ref);
         logger.error(error.message, { ref: row.ref });
      }
   }
   return read;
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
   // An envelope-shaped input is opened, as sealConfig opened it for the
   // config column, so the secrets row holds the same value.
   const { settings, secrets } = splitSettings(
      openConfig(config, { table, rowId: id }, "the entry written"),
   );
   const ref = secretRef(table, id);
   await writeSecrets(q, table, [{ id, secrets }], now);
   const owned = await q.all(
      `UPDATE ${table} SET settings = ?, secret_ref = ? WHERE id = ? RETURNING id`,
      [JSON.stringify(settings), secrets === null ? null : ref, id],
   );
   if (owned.length === 0) {
      // Its row went (a delete committed after the caller looked it up):
      // throwing rolls back the secret written above with the rest.
      throw new Error(`${table} row ${id} not found`);
   }
}

/**
 * Delete every secret of a connection, destination or sync whose row is gone,
 * and first the syncs of an environment that is. The release before, after a
 * rollback, deletes such a row without its secret, and an environment without
 * its syncs; run at every open, this removes what such a delete left.
 */
export async function sweepOrphanSecrets(q: CatalogQueries): Promise<void> {
   await q.run(
      "DELETE FROM syncs WHERE environment_id NOT IN (SELECT id FROM environments)",
   );
   // Only refs under the prefixes this release owns: a secret of a kind a
   // later release adds is left alone after a rollback to this one. `left`
   // rather than LIKE, in which the `_` of a table name is a wildcard.
   for (const table of SETTINGS_TABLES) {
      const prefix = refPrefix(table);
      await q.run(
         `DELETE FROM secrets WHERE left(ref, ?) = ? AND ref NOT IN (SELECT ? || ${ROW_ID_SQL[table]} FROM ${table})`,
         [prefix.length, prefix, prefix],
      );
   }
}

/** Delete the secret of one row, on the transaction that deletes it. */
export async function deleteSecret(
   q: CatalogQueries,
   table: SettingsTable,
   id: string,
): Promise<void> {
   await deleteSecrets(q, table, [id]);
}

/** Delete the secrets of these rows, in one statement. */
export async function deleteSecrets(
   q: CatalogQueries,
   table: SettingsTable,
   ids: readonly string[],
): Promise<void> {
   if (ids.length === 0) return;
   const marks = ids.map(() => "?").join(", ");
   await q.run(
      `DELETE FROM secrets WHERE ref IN (${marks})`,
      ids.map((id) => secretRef(table, id)),
   );
}

/** Delete the secrets of every row an environment holds in `table`. */
export async function deleteEnvironmentSecrets(
   q: CatalogQueries,
   table: SettingsTable,
   environmentId: string,
): Promise<void> {
   await q.run(
      `DELETE FROM secrets WHERE ref IN (SELECT ? || ${ROW_ID_SQL[table]} FROM ${table} WHERE environment_id = ?)`,
      [refPrefix(table), environmentId],
   );
}

/** What {@link resealSecrets} did, for the boot's log lines. Counts and names only: never a value. */
export interface ResealOutcome {
   /** Rows rewritten under the current key, or back to plaintext. */
   resealed: number;
   /** Rows still holding a plaintext secret (counted only with no key set). */
   plaintext: number;
   /**
    * Rows holding a sealed secret no key set opens, by table and name (a
    * `secrets` row by its ref), each with the field that does not open.
    */
   unreadable: string[];
}

/**
 * Bring every stored secret to the form this release writes, at boot. While
 * it seals ({@link sealsOnWrite}) with `store.secretsKey` set: seal what is
 * plaintext or sealed under another key (rotation). Otherwise, with any key
 * set (`store.secretsKey` or `store.secretsKeyPrevious`): open every sealed
 * value back to plaintext, so the store opens on the release before this
 * one. With no key: change nothing, and count the plaintext. One
 * transaction. A row a key cannot open is left as it is and named.
 */
export async function resealSecrets(
   db: CatalogDriver,
   ring: Keyring = keyring(),
): Promise<ResealOutcome> {
   const outcome: ResealOutcome = { resealed: 0, plaintext: 0, unreadable: [] };
   const target = sealsOnWrite() ? (ring.current?.id ?? null) : null;
   const active = ring.byId.size > 0;
   await db.transaction(async (tx) => {
      for (const table of ["connections", "storage_destinations"] as const) {
         const rows = await tx.all<{
            id: string;
            name: string;
            config: unknown;
         }>(`SELECT id, name, config FROM ${table}`);
         for (const row of rows) {
            const config = storedJson(row.config);
            const state = configSecretState(config);
            const stale =
               state.damaged > 0 ||
               (target === null
                  ? state.keyIds.size > 0
                  : state.plaintext > 0 ||
                    [...state.keyIds].some((id) => id !== target));
            const binding = { table, rowId: row.id };
            const what = `${table}/${row.name}`;
            if (!active) {
               if (state.plaintext > 0) outcome.plaintext += 1;
               const field = unreadableSecretField(config);
               if (field !== undefined) {
                  outcome.unreadable.push(`${what} (${field})`);
               }
               continue;
            }
            if (!stale) continue;
            const opened = openConfigLeniently(config, binding, what, ring);
            if (opened.unreadable.length > 0) {
               outcome.unreadable.push(
                  `${what} (${opened.unreadable.map((u) => u.field).join(", ")})`,
               );
               continue;
            }
            await tx.run(`UPDATE ${table} SET config = ? WHERE id = ?`, [
               JSON.stringify(sealConfig(opened.config, binding, ring)),
               row.id,
            ]);
            outcome.resealed += 1;
         }
      }
      const rows = await tx.all<{
         ref: string;
         ciphertext: string;
         key_id: string | null;
      }>("SELECT ref, ciphertext, key_id FROM secrets");
      for (const row of rows) {
         // The envelope, not the column, says what the row holds: a release
         // that does not seal can write plaintext over a sealed row.
         const sealedUnder = envelopeKeyId(row.ciphertext) ?? null;
         // A damaged one names no key, and is not plaintext either.
         const damaged = sealedUnder === null && looksSealed(row.ciphertext);
         if (!active) {
            if (sealedUnder === null && !damaged) outcome.plaintext += 1;
            else outcome.unreadable.push(row.ref);
            continue;
         }
         if (!damaged && row.key_id === target && sealedUnder === target) {
            continue;
         }
         let sealed: { ciphertext: string; keyId: string | null };
         try {
            sealed = sealSecretRow(openSecretRow(row, ring), row.ref, ring);
         } catch {
            outcome.unreadable.push(row.ref);
            continue;
         }
         await tx.run(
            "UPDATE secrets SET ciphertext = ?, key_id = ? WHERE ref = ?",
            [sealed.ciphertext, sealed.keyId, row.ref],
         );
         outcome.resealed += 1;
      }
   });
   return outcome;
}
