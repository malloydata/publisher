// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { logger } from "../logger";
import { isSecretFieldName } from "../redaction";
import type { CatalogQueries } from "./catalog_driver";
import {
   type Keyring,
   keyring,
   openConfig,
   openSecretRow,
   parseSecretJson,
   SecretKeyError,
   sealSecretRow,
} from "./secret_cipher";
import {
   markFields,
   namedSecretFields,
   UNREADABLE_MISSING,
   UNREADABLE_UNNAMED,
   unreadableSecretField,
   unsentUnreadableFields,
} from "./sealed_values";
import { STORE_MARK_ENVIRONMENT } from "./store_mark";

/**
 * The key of a row's `settings` that names the fields its secret holds, each
 * `true` at its path and never a value: a secret is sealed whole, so without
 * its key nothing else says which fields it held. Kept by {@link writeSettings}
 * and, for a row an earlier release wrote, by the settle (settle_secrets.ts).
 */
export const FIELDS = "secretFields";

/** A table whose rows carry settings and a secret: docs/publisher-v1.md. */
type SettingsTable = EntryTable | "syncs" | "credentials";

/** One whose rows also have a `config`, the whole entry as 0.26.1 and earlier read it. */
export type EntryTable = "connections" | "storage_destinations";

const KIND: Record<EntryTable, string> = {
   connections: "Connection",
   storage_destinations: "Storage destination",
};

/** An entry as a log line names it: each name quoted, on one line, with no control character. */
export function entryLabel(
   table: EntryTable,
   name: string,
   environment: string,
): string {
   const shown = (text: string) =>
      JSON.stringify(text).replace(
         /[\u007f-\u009f\u2028\u2029]/g,
         (c) => `\\u${c.charCodeAt(0).toString(16).padStart(4, "0")}`,
      );
   return `${KIND[table]} ${shown(name)} in environment ${shown(environment)}`;
}

// The entry's own columns, what only the API answers with, and the store's own
// key, which a request does not set.
const NOT_SETTINGS = new Set([
   "name",
   "type",
   "resource",
   "withheldFields",
   FIELDS,
]);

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

/**
 * The entry `splitSettings` split, put back together: the settings with each
 * secret at its path, without `schemaVersion`. The entry's own columns (name,
 * type) are the row's; `resource` and `withheldFields`, which only the API
 * answers with, are not stored.
 */
export function joinSettings(
   settings: Record<string, unknown>,
   secrets: Record<string, unknown> | null,
): Record<string, unknown> {
   const { schemaVersion: _version, [FIELDS]: _fields, ...entry } = settings;
   return secrets === null
      ? entry
      : (join(entry, secrets) as Record<string, unknown>);
}

/** `kept` with `secret` laid over it: the inverse of `split`. */
function join(kept: unknown, secret: unknown): unknown {
   if (Array.isArray(secret)) {
      const elements = Array.isArray(kept) ? kept : [];
      return elements.map((element, i) =>
         secret[i] === null || secret[i] === undefined
            ? element
            : join(element, secret[i]),
      );
   }
   if (secret && typeof secret === "object") {
      const into =
         kept && typeof kept === "object" && !Array.isArray(kept)
            ? { ...(kept as Record<string, unknown>) }
            : {};
      for (const [k, v] of Object.entries(secret)) {
         // A secret-named field is a secret whole; anything else holds some.
         into[k] = isSecretFieldName(k) ? v : join(into[k], v);
      }
      return into;
   }
   return secret;
}

/** A stored JSON column's value, parsed when the driver hands it back as text. */
function jsonColumn(value: unknown): unknown {
   return typeof value === "string" ? JSON.parse(value) : value;
}

/** A connection's or destination's row, as an entry is read from it. */
export interface EntryRow {
   id: string;
   type: string;
   settings: unknown;
   secret_ref: unknown;
}

/** What {@link readEntries} read. */
interface EntriesRead {
   /** Each row's entry, by row id. */
   entries: Map<string, Record<string, unknown>>;
   /**
    * The rows whose settings, or whose secret, the store does not hold. No key
    * mends one: it is sent again.
    */
   missing: Set<string>;
}

/**
 * The entries these rows of `table` store, by row id, read from their
 * `settings` and the secrets their `secret_ref`s name, on `q`: the one way a
 * connection's or destination's entry is read (docs/publisher-v1.md, step 3).
 * `config` is read only by the settle at a start (settle_secrets.ts). An entry
 * that cannot be read whole is answered with a mark at each secret's field
 * ({@link unreadableSecrets}), so only that entry is refused, when it is used:
 * one whose secret no key opens, whose `secret_ref` is another row's, or that
 * is {@link EntriesRead.missing}.
 */
export async function readEntries(
   q: CatalogQueries,
   table: EntryTable,
   rows: readonly EntryRow[],
): Promise<EntriesRead> {
   const secrets = await readOwnSecrets(q, table, rows);
   const read: EntriesRead = { entries: new Map(), missing: new Set() };
   for (const row of rows) {
      const settings = storedEntry(row.settings);
      const secret = row.secret_ref ? (secrets.get(row.id) ?? null) : null;
      const missing =
         settings === undefined || (row.secret_ref && secret === null);
      if (missing) read.missing.add(row.id);
      read.entries.set(
         row.id,
         joinSettings(
            settings ?? {},
            missing || secret === "unreadable"
               ? unreadableSecrets(
                    row.type,
                    settings ?? {},
                    missing ? UNREADABLE_MISSING : UNREADABLE_UNNAMED,
                 )
               : secret,
         ),
      );
   }
   return read;
}

/**
 * What stands for the secrets of a row that cannot be read: a mark at each
 * field its settings name ({@link FIELDS}). When they name none, each part of
 * the entry that connects to something is marked as a whole, with `unnamed`.
 */
function unreadableSecrets(
   type: string,
   settings: Record<string, unknown>,
   unnamed: string,
): Record<string, unknown> {
   const named = markFields(settings[FIELDS]);
   if (named !== undefined) return named as Record<string, unknown>;
   const parts = Object.entries(settings)
      .filter(
         ([key, value]) =>
            key.endsWith("Connection") &&
            value !== null &&
            typeof value === "object",
      )
      .map(([key]) => key);
   return Object.fromEntries(
      (parts.length > 0 ? parts : [`${type}Connection`]).map((key) => [
         key,
         { secrets: unnamed },
      ]),
   );
}

/**
 * Refuse a write of `next` over row `id` of `table` that would lose a secret
 * no key opens: the store holds the only copy, so each must be replaced by
 * name. Names fields, never a value. A row whose settings or secret is gone
 * has only what its `config` still holds to lose.
 *
 * A write that goes on over a row no start could settle removes what the row
 * still held, which can be the only copy of a secret, so it logs the entry.
 */
export async function refuseLostSecrets(
   q: CatalogQueries,
   table: EntryTable,
   id: string,
   entryName: string,
   next: Record<string, unknown>,
): Promise<void> {
   const row = await q.get<EntryRow & { config: unknown; environment: string }>(
      `SELECT t.id, t.type, t.settings, t.secret_ref, t.config, coalesce(e.name, t.environment_id) AS environment
       FROM ${table} t LEFT JOIN environments e ON e.id = t.environment_id WHERE t.id = ?`,
      [id],
   );
   if (!row) return;
   const { entries, missing } = await readEntries(q, table, [row]);
   const stored = missing.has(id)
      ? (storedEntry(row.config) ?? {})
      : entries.get(id);
   const lost = unsentUnreadableFields(stored, next);
   if (lost.length === 0) {
      const settled =
         unreadableSecretField(entries.get(id)) === undefined &&
         Object.keys(storedEntry(row.config) ?? { unread: true }).length === 0;
      if (!settled) {
         logger.warn(
            `${entryLabel(table, entryName, row.environment)} is replaced by an update. Its row could not be settled at the start, and what it still held, secrets included, is removed`,
         );
      }
      return;
   }
   throw new SecretKeyError(
      `"${entryName}" holds stored secrets this server cannot decrypt with store.secretsKey (PUBLISHER_STORE_SECRETS_KEY) or store.secretsKeyPrevious (PUBLISHER_STORE_SECRETS_KEY_PREVIOUS), and this update would lose them: it must also send ${lost.join(", ")}. The stored entry was not changed. Set the key they were encrypted with, send every one (null for one no longer needed), or delete the entry and create it again.`,
   );
}

/** A stored `config` as an entry, or undefined when it is not a JSON object. */
export function storedEntry(
   value: unknown,
): Record<string, unknown> | undefined {
   let parsed: unknown;
   try {
      parsed = jsonColumn(value);
   } catch {
      return undefined;
   }
   return parsed !== null &&
      typeof parsed === "object" &&
      !Array.isArray(parsed)
      ? (parsed as Record<string, unknown>)
      : undefined;
}

/** A row's settings, naming the fields of its secret, if it has one, and no others. */
export function withFields(
   settings: Record<string, unknown>,
   secrets: Record<string, unknown> | null,
): Record<string, unknown> {
   const { [FIELDS]: _sent, ...rest } = settings;
   const fields = namedSecretFields(secrets);
   return fields === undefined ? rest : { ...rest, [FIELDS]: fields };
}

/** A sync has no id column: its secret is derived from its environment's id and its name. */
export function syncRowId(environmentId: string, name: string): string {
   return `${environmentId}/${name}`;
}

/** As a sync's: a credential has no id column either. */
export function credentialRowId(environmentId: string, name: string): string {
   return `${environmentId}/${name}`;
}

/** The SQL that gives a row's id as its secret's ref derives it. */
const ROW_ID_SQL: Record<SettingsTable, string> = {
   connections: "id",
   storage_destinations: "id",
   syncs: "environment_id || '/' || name",
   credentials: "environment_id || '/' || name",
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
   "credentials",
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
   ring: Keyring = keyring(),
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
         // Sealed under store.secretsKey (key_id names it), plaintext with
         // key_id NULL when none is set.
         const ref = secretRef(table, e.id);
         const sealed = sealSecretRow(JSON.stringify(e.secrets), ref, ring);
         return [ref, sealed.ciphertext, sealed.keyId, now, now];
      }),
   );
}

/**
 * {@link readSecrets} of rows of `table`, each only through its own ref. An
 * envelope is bound to its ref, not to the row that names it, so a row whose
 * `secret_ref` was pointed at another's would otherwise read that one's secret
 * and could send it to its own host. Every writer sets the row's own ref, so
 * any other is unreadable, and never read. Answers by row id: the secret,
 * `"unreadable"`, or nothing for a row that names none or one that is gone.
 */
export async function readOwnSecrets(
   q: CatalogQueries,
   table: SettingsTable,
   rows: readonly { id: string; secret_ref: unknown }[],
): Promise<Map<string, Record<string, unknown> | "unreadable">> {
   const named = rows.filter((row) => row.secret_ref);
   const isOwn = (row: { id: string; secret_ref: unknown }) =>
      row.secret_ref === secretRef(table, row.id);
   const { found, unreadable } = await readSecrets(
      q,
      named.filter(isOwn).map((row) => row.secret_ref as string),
   );
   const read = new Map<string, Record<string, unknown> | "unreadable">();
   for (const row of named) {
      if (isOwn(row)) {
         const ref = row.secret_ref as string;
         const secret = unreadable.has(ref) ? "unreadable" : found.get(ref);
         if (secret !== undefined) read.set(row.id, secret);
         continue;
      }
      read.set(row.id, "unreadable");
      logger.error(
         "A stored row names a secret that is not its own, which is not read; send the row's secrets again",
         { table, id: row.id, ref: row.secret_ref },
      );
   }
   return read;
}

/** What {@link readSecrets} read: each opened secret by ref, and the refs no key opens. */
interface SecretsRead {
   found: Map<string, Record<string, unknown>>;
   unreadable: Set<string>;
}

/**
 * The secrets the rows `refs` name, by ref, on `q`: the one place a stored
 * secret is read, and so where it is decrypted. `key_id` is NULL while
 * nothing is encrypted; a sealed one is opened with the key its envelope
 * names (secret_cipher.ts). A row no key opens is listed in `unreadable`,
 * never read as text, so only its own entry goes without it: the rest of the
 * environment still reads, and its writer can keep the row (SyncRepository,
 * CredentialRepository).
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
 * Write an entry over its row, on `q` (the transaction that wrote the row):
 * its settings and its secret, and `{}` as its `config`, so the store holds
 * the entry once. A row with no secret owns none.
 */
export async function writeSettings(
   q: CatalogQueries,
   table: EntryTable,
   id: string,
   entry: Record<string, unknown>,
   now: string,
   ring: Keyring = keyring(),
): Promise<void> {
   // An envelope-shaped input is opened, so none is ever sealed twice.
   const { settings, secrets } = splitSettings(
      openConfig(entry, { table, rowId: id }, "the entry written", ring),
   );
   const ref = secretRef(table, id);
   await writeSecrets(q, table, [{ id, secrets }], now, ring);
   const owned = await q.all(
      `UPDATE ${table} SET settings = ?, secret_ref = ?, config = '{}' WHERE id = ? RETURNING id`,
      [
         JSON.stringify(withFields(settings, secrets)),
         secrets === null ? null : ref,
         id,
      ],
   );
   if (owned.length === 0) {
      // Its row went (a delete committed after the caller looked it up):
      // throwing rolls back the secret written above with the rest.
      throw new Error(`${table} row ${id} not found`);
   }
}

/**
 * Delete every secret of a connection, destination, sync or credential whose
 * row is gone, and first the syncs and credentials of an environment that is.
 * The release before, after a rollback, deletes an environment without its
 * credentials; run at every open, this removes what such a delete left. The
 * store's mark is a sync of no environment, and stays: never take that
 * exception into a 0.30.x patch, nor out of a later release (store_mark.ts).
 */
export async function sweepOrphanSecrets(q: CatalogQueries): Promise<void> {
   await q.run(
      "DELETE FROM syncs WHERE environment_id <> ? AND environment_id NOT IN (SELECT id FROM environments)",
      [STORE_MARK_ENVIRONMENT],
   );
   await q.run(
      "DELETE FROM credentials WHERE environment_id NOT IN (SELECT id FROM environments)",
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
