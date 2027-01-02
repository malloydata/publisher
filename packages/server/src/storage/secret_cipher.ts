// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Encryption of the store's secrets at rest: each row of `secrets`, and, in a
 * store an earlier release wrote, every value under a secret's name in a
 * connection's or destination's `config`, which is opened but no longer
 * written. AES-256-GCM under `store.secretsKey`, in a versioned envelope
 * that names the key it was sealed under, so the key can rotate:
 *
 *    $pubsec$v1$<key id>$<iv>$<ciphertext>$<tag>
 *
 * (base64url parts; the key id is 16 hex digits derived from the key, so it
 * names the key without revealing it). The GCM additional data binds each
 * value to where it is stored: the envelope version, the key id, the table,
 * the row's id and the field's path in the row's config, one array element per
 * key or index, so a key that holds a dot is never another field. A value copied to
 * another row or field (by someone who can write the store but not read the
 * key) does not decrypt. Row ids are the store's own, which a rename keeps.
 * A stored value that does not parse as an envelope is plaintext and is read
 * as it is.
 *
 * Every write seals under `store.secretsKey` while one is set, and each start
 * seals what is not yet under it (settle_secrets.ts), or, with
 * `store.secretsKeyPrevious` alone, opens every value back to plaintext. The
 * releases from 0.31.3 on read what is sealed, so a rollback to one needs only
 * the key.
 */

import { createCipheriv, createDecipheriv, randomBytes } from "node:crypto";
import { BadRequestError } from "../errors";
import { digest, short } from "../service/address/digest";
import { settings } from "../settings";
import {
   type FieldPath,
   fieldText,
   looksSealed,
   mapSecretValues,
   UNREADABLE_SECRET,
} from "./sealed_values";

const VERSION = "v1";
const IV_BYTES = 12;
const TAG_BYTES = 16;

const ENVELOPE =
   /^\$pubsec\$v1\$([0-9a-f]{16})\$([A-Za-z0-9_-]{16})\$([A-Za-z0-9_-]*)\$([A-Za-z0-9_-]{22})$/;

export const KEY_SETTING = "store.secretsKey (PUBLISHER_STORE_SECRETS_KEY)";
export const PREVIOUS_KEY_SETTING =
   "store.secretsKeyPrevious (PUBLISHER_STORE_SECRETS_KEY_PREVIOUS)";

/** A key, and the id its envelopes carry. */
interface SecretKey {
   readonly id: string;
   readonly key: Buffer;
}

/** The keys in force: the one writes seal under, if any, and every one reads open with. */
export interface Keyring {
   readonly current: SecretKey | undefined;
   readonly byId: ReadonlyMap<string, SecretKey>;
}

/**
 * A stored secret this server cannot open; its message names the setting,
 * never the value. Reads catch it and fail only the entry; on a write (an
 * envelope sent that no key opens) it answers 400.
 */
export class SecretKeyError extends BadRequestError {
   constructor(message: string) {
      super(message);
      this.name = "SecretKeyError";
   }
}

/** 32 bytes from 64 hex digits or base64 (standard or url-safe); the settings' pattern admits only those. */
function decodeKey(raw: string): Buffer {
   const key = /^[0-9a-fA-F]{64}$/.test(raw)
      ? Buffer.from(raw, "hex")
      : Buffer.from(raw.replace(/-/g, "+").replace(/_/g, "/"), "base64");
   if (key.length !== 32) {
      // A server's configuration, not a request: never a 400.
      throw new Error(
         "A store secrets key must be 32 bytes, as 64 hex digits or base64",
      );
   }
   return key;
}

export function keyId(key: Buffer): string {
   return short(
      digest(["publisher-store-secrets-key-id", key.toString("hex")]),
      16,
   );
}

export function makeKeyring(
   currentRaw: string | undefined,
   previousRaw: string | undefined,
): Keyring {
   const toKey = (raw: string): SecretKey => {
      const key = decodeKey(raw);
      return { id: keyId(key), key };
   };
   const current = currentRaw ? toKey(currentRaw) : undefined;
   const previous = previousRaw ? toKey(previousRaw) : undefined;
   const byId = new Map<string, SecretKey>();
   if (previous) byId.set(previous.id, previous);
   if (current) byId.set(current.id, current);
   return { current, byId };
}

let cached: { current?: string; previous?: string; ring: Keyring } | undefined;

/** The keyring the settings in force give, built once per pair of values. */
export function keyring(): Keyring {
   const current = settings.get("store.secretsKey");
   const previous = settings.get("store.secretsKeyPrevious");
   if (
      cached === undefined ||
      cached.current !== current ||
      cached.previous !== previous
   ) {
      cached = { current, previous, ring: makeKeyring(current, previous) };
   }
   return cached.ring;
}

const b64 = (buf: Buffer) => buf.toString("base64url");

/** Where a sealed value is stored: what its additional data binds it to. */
interface SecretBinding {
   /** The store table: `connections`, `storage_destinations` or `secrets`. */
   readonly table: string;
   /** The row's id (a `secrets` row's ref), which a rename keeps. */
   readonly rowId: string;
   /** The value's path in the row's config; empty for a `secrets` row. */
   readonly field: FieldPath;
}

function aad(id: string, binding: SecretBinding): Buffer {
   // JSON, so no part's text can be read as a boundary between two others. A
   // release that seals writes this format and this one must open it after a
   // rollback, so secrets_at_rest.spec.ts pins it: a change is a new VERSION.
   return Buffer.from(
      JSON.stringify([
         `$pubsec$${VERSION}`,
         id,
         binding.table,
         binding.rowId,
         binding.field,
      ]),
      "utf8",
   );
}

/** Whether `stored` is an envelope, and under which key id. */
export function envelopeKeyId(stored: unknown): string | undefined {
   return typeof stored === "string" ? ENVELOPE.exec(stored)?.[1] : undefined;
}

/** Seal `plaintext` under `key`, for the place `binding` names. */
export function seal(
   plaintext: string,
   key: SecretKey,
   binding: SecretBinding,
): string {
   const iv = randomBytes(IV_BYTES);
   const cipher = createCipheriv("aes-256-gcm", key.key, iv, {
      authTagLength: TAG_BYTES,
   });
   cipher.setAAD(aad(key.id, binding));
   const body = Buffer.concat([
      cipher.update(plaintext, "utf8"),
      cipher.final(),
   ]);
   return `$pubsec$${VERSION}$${key.id}$${b64(iv)}$${b64(body)}$${b64(cipher.getAuthTag())}`;
}

/**
 * The plaintext of `stored`: an envelope opened with the key it names, for
 * the place `binding` names, or a value that is not one, as it is. `what`
 * names the row for an error, which never quotes the value.
 */
export function open(
   stored: string,
   ring: Keyring,
   binding: SecretBinding,
   what: string,
): string {
   const match = ENVELOPE.exec(stored);
   const field =
      binding.field.length > 0 ? ` (${fieldText(binding.field)})` : "";
   if (!match) {
      if (!looksSealed(stored)) return stored;
      // Either mark: the unnamed one starts with it.
      if (stored.startsWith(UNREADABLE_SECRET)) {
         throw new SecretKeyError(
            `The stored secret of ${what}${field} could not be decrypted with ${KEY_SETTING} or ${PREVIOUS_KEY_SETTING}, and the request sends no new one: set the key it was encrypted with, or send every secret the entry needs`,
         );
      }
      throw new SecretKeyError(
         `The secret of ${what}${field} is a damaged envelope, or one of a format this release does not read, and cannot be read with ${KEY_SETTING}`,
      );
   }
   const [, id, iv, body, tag] = match;
   const key = ring.byId.get(id);
   if (!key) {
      throw new SecretKeyError(
         ring.byId.size === 0
            ? `The secret of ${what}${field} is encrypted (key id ${id}), and no key is set: set ${KEY_SETTING}`
            : `The secret of ${what}${field} is encrypted under key id ${id}, which neither ${KEY_SETTING} nor ${PREVIOUS_KEY_SETTING} is`,
      );
   }
   try {
      const decipher = createDecipheriv(
         "aes-256-gcm",
         key.key,
         Buffer.from(iv, "base64url"),
         { authTagLength: TAG_BYTES },
      );
      decipher.setAAD(aad(id, binding));
      decipher.setAuthTag(Buffer.from(tag, "base64url"));
      return Buffer.concat([
         decipher.update(Buffer.from(body, "base64url")),
         decipher.final(),
      ]).toString("utf8");
   } catch {
      throw new SecretKeyError(
         `The secret of ${what}${field} could not be decrypted under key id ${id} (${KEY_SETTING} or ${PREVIOUS_KEY_SETTING}): the value is damaged, was sealed for another row or field, or the key is not the one it was sealed with`,
      );
   }
}

/** A row's place, for its config's values: each value's field is its path. */
interface RowBinding {
   readonly table: string;
   readonly rowId: string;
}

/** `config` as the store read it for the row `row`, each sealed value opened; throws on one that does not open. */
export function openConfig(
   config: Record<string, unknown>,
   row: RowBinding,
   what: string,
   ring: Keyring = keyring(),
): Record<string, unknown> {
   return mapSecretValues(
      config,
      (secret, field) =>
         looksSealed(secret)
            ? parseSecretJson(open(secret, ring, { ...row, field }, what), what)
            : secret,
      true,
   ) as Record<string, unknown>;
}

/**
 * A decrypted value's JSON. A parse error is rethrown as a SecretKeyError
 * without the parser's message, which can quote part of the value.
 */
export function parseSecretJson(text: string, what: string): unknown {
   try {
      return JSON.parse(text);
   } catch {
      throw new SecretKeyError(
         `The secret of ${what} is not valid JSON once decrypted`,
      );
   }
}

/** Where a `secrets` row's text is bound: its ref. */
const secretRowBinding = (ref: string): SecretBinding => ({
   table: "secrets",
   rowId: ref,
   field: [],
});

/**
 * A stored `secrets` row's text, and the id of the key it is sealed under:
 * sealed under the current key, or, with none set, the text and null.
 */
export function sealSecretRow(
   json: string,
   ref: string,
   ring: Keyring = keyring(),
): { ciphertext: string; keyId: string | null } {
   const key = ring.current;
   return key
      ? { ciphertext: seal(json, key, secretRowBinding(ref)), keyId: key.id }
      : { ciphertext: json, keyId: null };
}

/**
 * What a text calls a `secrets` row. Never its `ref`, which holds the id of
 * the entry: whoever logs the error names the row in a field of its own.
 */
const STORED_ROW = "a stored entry";

/** A stored `secrets` row's JSON text. */
export function openSecretRow(
   row: { ref: string; ciphertext: string; key_id: string | null },
   ring: Keyring = keyring(),
): string {
   // A key_id beside text that is not an envelope is plaintext a release
   // before 0.32.0 wrote over a sealed row (its upsert may keep
   // key_id): read as the plaintext it is. The envelope, not the column,
   // names the key.
   if (
      looksSealed(row.ciphertext) &&
      envelopeKeyId(row.ciphertext) === undefined
   ) {
      throw new SecretKeyError(
         `The secret of ${STORED_ROW} is a damaged envelope and cannot be read with ${KEY_SETTING}`,
      );
   }
   return open(row.ciphertext, ring, secretRowBinding(row.ref), STORED_ROW);
}
