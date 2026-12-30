// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What each start does to the store's secrets, after the migrations and before
 * anything reads an entry:
 *
 * - **Store each connection and storage destination once.** Its row can hold
 *   two copies: the entry in use (`settings`, and its secret in `secrets`) and
 *   `config`, the whole entry, which every release before 0.32.0 also wrote.
 *   They differ only when 0.26.1 or earlier, which knows `config` alone, wrote
 *   the entry after a rollback. One copy is used whole and `config` becomes
 *   `{}`. The two are never joined: a host of one beside a password of the
 *   other could send that password to another host.
 * - **Bring every secret to the form the keys set ask for** ({@link resealSecrets}).
 *
 * An entry to change is settled in a transaction of its own, so a start that is
 * killed leaves whole entries, and the next one goes on.
 */

import { errorCodeOf } from "../error_code";
import { logger } from "../logger";
import { canonicalJson } from "../service/address/digest";
import type { CatalogDriver, CatalogQueries } from "./catalog_driver";
import { startWaitsOut } from "./postgres/PostgresCatalogDriver";
import {
   envelopeKeyId,
   KEY_SETTING,
   type Keyring,
   keyring,
   openConfig,
   openSecretRow,
   PREVIOUS_KEY_SETTING,
   SecretKeyError,
   sealSecretRow,
} from "./secret_cipher";
import {
   looksSealed,
   mapSecretValues,
   markFields,
   namedSecretFields,
   unsentUnreadableFields,
} from "./sealed_values";
import {
   type EntryRow,
   type EntryTable,
   entryLabel,
   FIELDS,
   joinSettings,
   readOwnSecrets,
   secretRef,
   splitSettings,
   storedEntry,
   withFields,
   writeSettings,
} from "./secrets";
import { unusableStoreReason } from "./unusable_store";

type Entry = Record<string, unknown>;

/**
 * `store.secretsKey` is set, and a secret could not be stored encrypted under
 * it. The start fails: the store would hold plaintext its operator was told is
 * encrypted. The store is sound, so it is never set aside
 * (`unusable_store.ts`). Names the failure's code, never its text, which can
 * quote what was being written; `cause` is held to the same ({@link withoutText}).
 */
class StoreSecretsNotSealedError extends Error {
   readonly code = "PUBLISHER_STORE_SECRETS_NOT_SEALED";
   constructor(cause: unknown) {
      super(
         `PUBLISHER_STORE_SECRETS_NOT_SEALED: ${KEY_SETTING} is set, and the stored secrets could not all be encrypted under it (${errorCodeOf(cause)}). What was encrypted stays so. Mend the cause, then start again. See docs/local-state.md#secrets-at-rest`,
         { cause: withoutText(cause) },
      );
      this.name = "StoreSecretsNotSealedError";
   }
}

/**
 * `error` as a log may show it: its class, its code and where it was thrown.
 * The logger prints a cause's message and every field of it, and a driver's
 * can quote the row it was writing.
 */
function withoutText(error: unknown): Error {
   const code = errorCodeOf(error);
   const shown = new Error(code);
   const { name, message, stack } =
      error instanceof Error
         ? error
         : { name: "Error", message: "", stack: "" };
   const frames = (stack ?? "")
      .replaceAll(message || "\n", "\n")
      .split("\n")
      .filter((line) => /^\s+at \S.*:\d+(:\d+)?\)?$/.test(line));
   shown.stack = [`${name}: ${code}`, ...frames].join("\n");
   return Object.assign(shown, { name, code });
}

/** Settle every entry, then the secrets' form, and warn of what an operator must know. */
export async function settleSecrets(db: CatalogDriver): Promise<void> {
   const ring = keyring();
   try {
      await settleEntries(db);
      report(await resealSecrets(db, ring), ring);
   } catch (error) {
      // With no key nothing is to be encrypted, a damaged file is reported as
      // what it is, and an outage says nothing of the secrets: the start waits.
      if (!ring.current || unusableStoreReason(error) || startWaitsOut(error)) {
         throw error;
      }
      throw new StoreSecretsNotSealedError(error);
   }
}

/** What became of one row. */
type Outcome =
   | { settled: true; differed?: "settings" | "config"; replaced?: boolean }
   | { settled: false; why: "unreadable" | "missing"; plaintext: boolean };

/** A row before it is settled. */
type UnsettledRow = EntryRow & {
   name: string;
   environment: string;
   config: unknown;
};

/** What to do with a row: nothing, use `entry` whole in place of it, or keep it with these `settings` and no `config`. */
interface Decision {
   outcome: Outcome;
   entry?: Entry;
   settings?: Entry;
}

/** The secret of each row that names one, as {@link readOwnSecrets} answers. */
type OwnSecrets = Awaited<ReturnType<typeof readOwnSecrets>>;

/** All rows are read at once, so a start over settled entries costs one read of each table and no write. */
async function settleEntries(db: CatalogDriver): Promise<void> {
   for (const table of ["connections", "storage_destinations"] as const) {
      const rows = await db.all<UnsettledRow>(
         `${selectRows(table)} ORDER BY environment, t.name`,
      );
      const secrets = await readOwnSecrets(db, table, rows);
      for (const row of rows) {
         const entry = entryLabel(table, row.name, row.environment);
         const { outcome, ...change } = decide(table, row, secrets);
         if (change.entry === undefined && change.settings === undefined) {
            reportEntry(entry, outcome);
            continue;
         }
         // Said before the commit: a start that stops after it finds the row
         // settled, and could no longer say which copy went.
         await db.transaction(async (tx) => {
            const settled = await settleEntry(tx, db.dialect, table, row.id);
            if (settled) reportEntry(entry, settled);
         });
      }
   }
}

/** Read `table`'s rows as `t`, each with its environment's name. */
function selectRows(table: EntryTable): string {
   return `SELECT t.id, t.name, t.type, t.settings, t.secret_ref, t.config, coalesce(e.name, t.environment_id) AS environment
           FROM ${table} t LEFT JOIN environments e ON e.id = t.environment_id`;
}

/** Warn of what became of `entry`, when an operator must know. */
function reportEntry(entry: string, outcome: Outcome): void {
   if (!outcome.settled) {
      logger.warn(
         `${entry} could not be read from the store, and its row is left as it is: ${
            outcome.why === "unreadable"
               ? `no configured key opens its secret. Set ${KEY_SETTING} or ${PREVIOUS_KEY_SETTING} to the key it was encrypted with, or send this entry again with every secret`
               : "its settings or its secret are missing, which no key mends. Send this entry again with every secret"
         }${outcome.plaintext ? ". Until then its `config` column holds a secret as plaintext" : ""}`,
         { code: "store_entry_not_settled" },
      );
   } else if (outcome.differed) {
      logger.warn(
         `${entry} was stored as two copies that differed. This server uses the one in its \`${outcome.differed}\` column, whole, and removed the other. If that is wrong, send this entry again with its secrets`,
         { code: "store_entry_copies_differed" },
      );
   } else if (outcome.replaced) {
      logger.info(
         `${entry} had no settings in the store. This server uses the entry in its \`config\` column, whole, and removed the secret stored apart from it`,
      );
   }
}

/**
 * Settle one row in the transaction `tx`, from what it holds now, not from
 * what an earlier read found. Undefined when the row is gone.
 */
async function settleEntry(
   tx: CatalogQueries,
   dialect: CatalogDriver["dialect"],
   table: EntryTable,
   id: string,
): Promise<Outcome | undefined> {
   // DuckDB has no row locks: there a transaction runs alone.
   const lock = dialect === "postgres" ? " FOR UPDATE OF t" : "";
   const row = await tx.get<UnsettledRow>(
      `${selectRows(table)} WHERE t.id = ?${lock}`,
      [id],
   );
   if (!row) return undefined;
   const secrets = await readOwnSecrets(tx, table, [row]);
   const { outcome, entry, settings } = decide(table, row, secrets);
   if (entry !== undefined) {
      if (storedEntry(row.settings) !== undefined) {
         // The entry changes, so its revision moves, as at any write of it.
         await tx.run(
            `UPDATE ${table} SET revision = coalesce(revision, 1) + 1 WHERE id = ?`,
            [id],
         );
      } else if (outcome.settled) {
         const held = await tx.get("SELECT ref FROM secrets WHERE ref = ?", [
            secretRef(table, id),
         ]);
         outcome.replaced = held !== null && held !== undefined;
      }
      await writeSettings(tx, table, id, entry, new Date().toISOString());
   } else if (settings !== undefined) {
      await tx.run(
         `UPDATE ${table} SET settings = ?, config = '{}' WHERE id = ?`,
         [JSON.stringify(settings), id],
      );
   }
   return outcome;
}

/**
 * What to do with one row, by the first case that fits (docs/local-state.md,
 * "One copy of each entry").
 */
function decide(
   table: EntryTable,
   row: UnsettledRow,
   secrets: OwnSecrets,
): Decision {
   const settings = storedEntry(row.settings);
   const opened = openedConfig(table, row);
   const locked = opened === "unreadable";
   // Undefined when it is no entry, or holds a secret no key opens.
   const config = locked ? undefined : opened;
   const isEmpty = config !== undefined && Object.keys(config).length === 0;
   const other = isEmpty ? undefined : config;

   const takeConfig = (entry: Entry): Decision => ({
      outcome: { settled: true, differed: "config" },
      entry,
   });
   const notSettled = (why: "unreadable" | "missing"): Decision => ({
      outcome: { settled: false, why, plaintext: holdsPlaintext(row.config) },
   });

   if (settings === undefined) {
      return other === undefined
         ? notSettled(locked ? "unreadable" : "missing")
         : { outcome: { settled: true }, entry: other };
   }
   const secret = row.secret_ref ? secrets.get(row.id) : null;
   if (secret === "unreadable") return notSettled("unreadable");
   if (secret === undefined || (secret === null && row.secret_ref)) {
      const fields = settings[FIELDS];
      const hasTheSecret = (entry: Entry | undefined): entry is Entry =>
         entry !== undefined &&
         // An older release named none: then any secret will do.
         Boolean(
            markFields(fields) === undefined
               ? namedSecretFields(withoutBlanks(splitSettings(entry).secrets))
               : holdsFields(entry, settings, fields),
         );
      if (hasTheSecret(other)) return takeConfig(other);
      // Which fields it has can be told while they are encrypted.
      const encrypted = locked
         ? (mapSecretValues(storedEntry(row.config), () => true, true) as Entry)
         : undefined;
      return notSettled(hasTheSecret(encrypted) ? "unreadable" : "missing");
   }

   const differs =
      !isEmpty &&
      (other === undefined ||
         meaning(other) !== meaning(joinSettings(settings, secret)));
   if (
      differs &&
      other !== undefined &&
      holdsFields(other, settings, namedSecretFields(withoutBlanks(secret)))
   ) {
      return takeConfig(other);
   }
   // The names of the secret's fields as this release keeps them: once its key
   // is lost, nothing else can tell.
   const named = withFields(settings, secret);
   return {
      outcome: { settled: true, ...(differs ? { differed: "settings" } : {}) },
      ...(!isEmpty || canonicalJson(named) !== canonicalJson(settings)
         ? { settings: named }
         : {}),
   };
}

/** A row's `config` with its secrets opened, "unreadable" when no key opens one, or undefined when it is no object. */
function openedConfig(
   table: EntryTable,
   row: { id: string; config: unknown },
): Entry | "unreadable" | undefined {
   const stored = storedEntry(row.config);
   if (stored === undefined) return undefined;
   try {
      return openConfig(
         stored,
         { table, rowId: row.id },
         `${table} row ${row.id}`,
      );
   } catch (error) {
      if (error instanceof SecretKeyError) return "unreadable";
      throw error;
   }
}

/**
 * What an entry says, as text: in the form the store keeps it, without key
 * order, what only the API answers with, or the `attributes` a server derives
 * from the type as it loads.
 */
function meaning(entry: Entry): string {
   const { settings, secrets } = splitSettings(entry);
   const { attributes: _derived, ...said } = settings;
   return canonicalJson({ said, secrets });
}

/** Whether `config` gives a value at each of `fields`, the secret fields of the entry whose settings these are. */
function holdsFields(config: Entry, settings: Entry, fields: unknown): boolean {
   const marked = joinSettings(settings, (markFields(fields) ?? null) as Entry);
   return unsentUnreadableFields(marked, withoutBlanks(config)).length === 0;
}

/** `value` without its null and empty fields: under a secret's name, they hold no secret. */
function withoutBlanks(value: unknown): unknown {
   return JSON.parse(JSON.stringify(value), (_key, v: unknown) =>
      v === null || v === "" ? undefined : v,
   );
}

/**
 * Whether a stored `config`, an entry or not, holds a secret that is not
 * encrypted. Text that is no JSON is taken to: nothing says what is in it.
 */
function holdsPlaintext(config: unknown): boolean {
   let value = config;
   while (typeof value === "string") {
      try {
         value = JSON.parse(value);
      } catch {
         return value !== "" && !looksSealed(value);
      }
   }
   if (value === null || value === undefined) return false;
   let found = false;
   mapSecretValues(withoutBlanks(value), (secret) => {
      if (!looksSealed(secret)) found = true;
      return secret;
   });
   return found;
}

/** What {@link resealSecrets} did, for the start's log lines. Counts and refs only: never a value. */
interface ResealOutcome {
   /** Secrets rewritten under the current key, or back to plaintext. */
   resealed: number;
   /** Secrets left as plaintext, since no key to encrypt them is set. */
   plaintext: number;
   /** The refs of the secrets no key set opens. */
   unreadable: string[];
}

/**
 * Bring every row of `secrets` to the form the keys set ask for, in one
 * transaction:
 *
 * - `store.secretsKey` set: seal what is plaintext or sealed under another
 *   key (rotation).
 * - `store.secretsKeyPrevious` alone, which is how encryption is turned off:
 *   open every sealed one back to plaintext.
 * - No key: change nothing.
 *
 * One no key opens is left as it is and named.
 */
export async function resealSecrets(
   db: CatalogDriver,
   ring: Keyring = keyring(),
): Promise<ResealOutcome> {
   const target = ring.current?.id ?? null;
   return db.transaction(async (tx) => {
      const outcome: ResealOutcome = {
         resealed: 0,
         plaintext: 0,
         unreadable: [],
      };
      const rows = await tx.all<{
         ref: string;
         ciphertext: string;
         key_id: string | null;
      }>("SELECT ref, ciphertext, key_id FROM secrets ORDER BY ref");
      for (const row of rows) {
         let text: string;
         try {
            text = openSecretRow(row, ring);
         } catch (error) {
            if (!(error instanceof SecretKeyError)) throw error;
            outcome.unreadable.push(row.ref);
            continue;
         }
         if (target === null) outcome.plaintext += 1;
         // The envelope, not the column alone, says what the row holds: a
         // release before 0.32.0 can write plaintext over a sealed row.
         if (
            row.key_id === target &&
            (envelopeKeyId(row.ciphertext) ?? null) === target
         ) {
            continue;
         }
         const sealed = sealSecretRow(text, row.ref, ring);
         await tx.run(
            "UPDATE secrets SET ciphertext = ?, key_id = ? WHERE ref = ?",
            [sealed.ciphertext, sealed.keyId, row.ref],
         );
         outcome.resealed += 1;
      }
      return outcome;
   });
}

/** Say what the store holds: what was rewritten, plaintext left with no key set, and each secret no key opens. */
function report(outcome: ResealOutcome, ring: Keyring): void {
   const { resealed, plaintext, unreadable } = outcome;
   if (resealed > 0) {
      logger.info(
         ring.current
            ? `Encrypted ${resealed} stored secret entries under store.secretsKey (key id ${ring.current.id})`
            : `Decrypted ${resealed} stored secret entries to plaintext: store.secretsKey is unset and store.secretsKeyPrevious is set`,
      );
   }
   if (plaintext > 0) {
      logger.warn(
         `The store holds ${plaintext} secret entries as plaintext: set ${KEY_SETTING} to encrypt them at rest`,
         { code: "store_secrets_plaintext" },
      );
   }
   if (unreadable.length > 0) {
      logger.error(
         `${unreadable.length} stored secret entries cannot be decrypted with ${KEY_SETTING} or ${PREVIOUS_KEY_SETTING}; each connection, storage destination or credential named fails until its key is set, and the rest of its environment serves: ${unreadable.slice(0, 20).join(", ")}${unreadable.length > 20 ? ", …" : ""}`,
      );
   }
}
