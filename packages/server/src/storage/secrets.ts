// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { logger } from "../logger";
import { isSecretFieldName } from "../redaction";
import { canonicalJson } from "../service/address/digest";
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
} from "./secret_cipher";
import {
   looksSealed,
   markFields,
   namedSecretFields,
   UNREADABLE_UNNAMED,
   unreadableSecretField,
   unsentUnreadableFields,
} from "./sealed_values";
import { storedJson } from "./duckdb/rows";
import { STORE_MARK_ENVIRONMENT } from "./store_mark";

/**
 * The key of a row's `settings` that names the fields its secret holds, each
 * `true` at its path and never a value: a secret is sealed whole, so without
 * its key nothing else says which fields it held. Kept by {@link writeSettings}
 * and, for a row a release before this one wrote, {@link nameSecretFields}.
 */
const FIELDS = "secretFields";

/** A table whose rows carry settings and a secret: docs/publisher-v1.md. */
type SettingsTable = "connections" | "storage_destinations" | "syncs";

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

/** A row whose entry cannot be read: it has no settings, or its secret is gone. Names the row, never a value. */
class UnreadableEntryError extends Error {
   constructor(message: string) {
      super(message);
      this.name = "UnreadableEntryError";
   }
}

/**
 * The entries these rows of `table` store, by row id, read from their
 * `settings` and the secrets their `secret_ref`s name, on `q`: the one way a
 * connection's or destination's entry is read (docs/publisher-v1.md, step 3,
 * the contract step's read half). `config` is still written, for the release
 * before, and never read. A row with no settings, or whose secret
 * is gone, is refused with an UnreadableEntryError rather than read without
 * it, or, with `skipUnreadable`, left out of the answer. One whose secret no
 * key opens, or whose `secret_ref` is another row's, is answered with a mark at each secret's field
 * ({@link unreadableSecrets}), so only that entry is refused, when it is used,
 * and a write must replace every one ({@link refuseLostSecrets}).
 */
export async function readEntries(
   q: CatalogQueries,
   table: SettingsTable,
   rows: readonly {
      id: string;
      settings: unknown;
      secret_ref: unknown;
   }[],
   options: { skipUnreadable?: boolean } = {},
): Promise<Map<string, Record<string, unknown>>> {
   const secrets = await readOwnSecrets(q, table, rows);
   const entries = new Map<string, Record<string, unknown>>();
   for (const row of rows) {
      let problem: string | undefined;
      let secret: Record<string, unknown> | null = null;
      if (row.settings === null || row.settings === undefined) {
         problem = `${table} row ${row.id} has no settings: its stored config could not be split`;
      } else if (row.secret_ref) {
         const read = secrets.get(row.id) ?? null;
         secret =
            read === "unreadable"
               ? unreadableSecrets(
                    jsonColumn(row.settings) as Record<string, unknown>,
                 )
               : read;
         if (secret === null) {
            problem = `${table} row ${row.id} names secret ${row.secret_ref as string}, which the store does not hold`;
         }
      }
      if (problem !== undefined) {
         if (options.skipUnreadable) continue;
         throw new UnreadableEntryError(problem);
      }
      entries.set(
         row.id,
         joinSettings(
            jsonColumn(row.settings) as Record<string, unknown>,
            secret,
         ),
      );
   }
   return entries;
}

/**
 * What stands for the secrets of a row whose `secrets` row no key opens: a
 * mark at each field its settings name ({@link FIELDS}). When they name none,
 * each part of the entry that connects to something is marked as a whole.
 */
function unreadableSecrets(
   settings: Record<string, unknown>,
): Record<string, unknown> {
   const named = markFields(settings[FIELDS]);
   if (named !== undefined) return named as Record<string, unknown>;
   const unnamed = { secrets: UNREADABLE_UNNAMED };
   const parts = Object.entries(settings).filter(
      ([key, value]) =>
         key.endsWith("Connection") &&
         value !== null &&
         typeof value === "object",
   );
   return parts.length > 0
      ? Object.fromEntries(parts.map(([key]) => [key, unnamed]))
      : unnamed;
}

/**
 * Refuse a write of `next` over `stored`, an entry as {@link readEntries}
 * answered it, that would lose a secret no key opens: the store holds the only
 * copy, so each must be replaced by name. Names fields, never a value.
 */
export function refuseLostSecrets(
   entryName: string,
   stored: Record<string, unknown>,
   next: Record<string, unknown>,
): void {
   const lost = unsentUnreadableFields(stored, next);
   if (lost.length === 0) return;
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

/** The tables whose rows carry a `config` the expand step may not have split. */
const CONFIG_TABLES = ["connections", "storage_destinations"] as const;

/**
 * Write the settings and secret of every connection and destination row that
 * has none, from its `config`, in one transaction: a row written before the
 * expand step (migration 0028), which `readEntries` would otherwise refuse.
 * Run at every open, before anything reads a row; a store with no such row
 * reads one count per table and writes nothing. Answers how many it wrote.
 */
export async function rebuildMissingSettings(
   db: CatalogDriver,
): Promise<number> {
   return db.transaction(async (tx) => {
      const now = new Date().toISOString();
      let rebuilt = 0;
      for (const table of CONFIG_TABLES) {
         const rows = await tx.all<{ id: string; config: unknown }>(
            `SELECT id, config FROM ${table} WHERE settings IS NULL`,
         );
         for (const row of rows) {
            const config = storedEntry(row.config);
            if (config === undefined) {
               // Left without settings, so reading it fails only its own
               // environment's load, as reading its config did; never a value.
               logger.warn(
                  "A stored connection or destination has a config that is not an object; it cannot be read until it is sent again",
                  { table, id: row.id },
               );
               continue;
            }
            try {
               // An encrypted `config` keeps its secret encrypted.
               const ring = keyring();
               const seals = configSecretState(config).keyIds.size > 0;
               await writeSettings(tx, table, row.id, config, now, {
                  ...ring,
                  seals: ring.seals || seals,
               });
            } catch (error) {
               if (!(error instanceof SecretKeyError)) throw error;
               // Thrown before anything is written. Left as it is, so the
               // open that has the key splits it.
               logger.warn(
                  "A stored connection or destination holds an encrypted secret no key opens; it cannot be read until the key is set or it is sent again",
                  { table, id: row.id },
               );
               continue;
            }
            rebuilt++;
         }
      }
      return rebuilt;
   });
}

/**
 * Bring the names of the secret's fields ({@link FIELDS}) in the settings of
 * every connection and destination row to what its secret holds: the release
 * before writes none, and keeps a `secretFields` a request sent as if it were
 * a setting. Run at every open, while the secret can be read: once a later
 * release seals it and its key is lost, nothing can tell. A row whose secret
 * does not open is left as it is. No revision moves.
 */
export async function nameSecretFields(db: CatalogDriver): Promise<void> {
   await db.transaction(async (tx) => {
      for (const table of CONFIG_TABLES) {
         const rows = await tx.all<{
            id: string;
            settings: unknown;
            secret_ref: string;
         }>(
            `SELECT id, settings, secret_ref FROM ${table} WHERE settings IS NOT NULL AND secret_ref IS NOT NULL`,
         );
         const read = await readOwnSecrets(tx, table, rows);
         for (const row of rows) {
            const settings = storedEntry(row.settings);
            const secrets = read.get(row.id);
            if (
               settings === undefined ||
               secrets === undefined ||
               secrets === "unreadable"
            ) {
               continue;
            }
            const named = withFields(settings, secrets);
            if (canonicalJson(named) === canonicalJson(settings)) continue;
            await tx.run(`UPDATE ${table} SET settings = ? WHERE id = ?`, [
               JSON.stringify(named),
               row.id,
            ]);
         }
      }
   });
}

/** A row's settings, naming the fields of its secret, if it has one, and no others. */
function withFields(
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
         // Sealed under store.secretsKey once this release seals (key_id
         // names it), plaintext with key_id NULL otherwise.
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
   ring: Keyring = keyring(),
): Promise<void> {
   // An envelope-shaped input is opened, as sealConfig opened it for the
   // config column, so the secrets row holds the same value.
   const { settings, secrets } = splitSettings(
      openConfig(config, { table, rowId: id }, "the entry written", ring),
   );
   const ref = secretRef(table, id);
   await writeSecrets(q, table, [{ id, secrets }], now, ring);
   const owned = await q.all(
      `UPDATE ${table} SET settings = ?, secret_ref = ? WHERE id = ? RETURNING id`,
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
 * Delete every secret of a connection, destination or sync whose row is gone,
 * and first the syncs of an environment that is. The release before, after a
 * rollback, deletes such a row without its secret, and an environment without
 * its syncs; run at every open, this removes what such a delete left. The
 * store's mark is a sync of no environment, and stays: never take that
 * exception into a 0.30.x patch, nor out of a later release (store_mark.ts).
 */
export async function sweepOrphanSecrets(q: CatalogQueries): Promise<void> {
   await q.run(
      "DELETE FROM syncs WHERE environment_id <> ? AND environment_id NOT IN (SELECT id FROM environments)",
      [STORE_MARK_ENVIRONMENT],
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
interface ResealOutcome {
   /** Rows rewritten under the current key, or back to plaintext. */
   resealed: number;
   /** Rows still holding a plaintext secret (counted only with no key set). */
   plaintext: number;
   /**
    * Rows holding a sealed secret no key set opens, by table and name (a
    * `secrets` row by its ref), each with the field that does not open.
    */
   unreadable: string[];
   /**
    * Rows this pass left sealed under `store.secretsKeyPrevious`, which must
    * stay set while there are any.
    */
   underPrevious: number;
}

/**
 * Bring every stored secret to the form the keys set ask for, at boot, in one
 * transaction:
 *
 * - `store.secretsKey` set, in a release that seals ({@link Keyring.seals}):
 *   seal what is plaintext or sealed under another key (rotation).
 * - `store.secretsKey` set, in one that does not: change nothing. What a
 *   release that seals wrote stays sealed, and is read with its key.
 * - `store.secretsKeyPrevious` alone, which is how sealing is turned off: open
 *   every sealed value back to plaintext.
 * - No key: change nothing, and count the plaintext.
 *
 * A row no key opens is left as it is and named.
 */
export async function resealSecrets(
   db: CatalogDriver,
   ring: Keyring = keyring(),
): Promise<ResealOutcome> {
   const outcome: ResealOutcome = {
      resealed: 0,
      plaintext: 0,
      unreadable: [],
      underPrevious: 0,
   };
   const keeps = ring.current !== undefined && !ring.seals;
   const isPrevious = (id: string) =>
      id !== ring.current?.id && ring.byId.has(id);
   const target = ring.seals ? (ring.current?.id ?? null) : null;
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
            if (keeps) {
               if ([...state.keyIds].some(isPrevious)) {
                  outcome.underPrevious += 1;
               }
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
         if (keeps) {
            if (sealedUnder !== null && isPrevious(sealedUnder)) {
               outcome.underPrevious += 1;
            }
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
