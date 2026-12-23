// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Recognizing a sealed value in a config, with no key and no cipher: what a
 * reader outside the store needs to refuse a secret the store could not open.
 * Sealing and opening are secret_cipher.ts, which stays the store's own.
 */

import { isSecretFieldName } from "../redaction";

/** What every envelope starts with, of any version, damaged or not. */
const ENVELOPE_PREFIX = "$pubsec$";

/**
 * Whether a stored value is sealed, or claims to be: an envelope, a damaged
 * one, or a later version's. Never read as plaintext.
 */
export function looksSealed(value: unknown): value is string {
   return typeof value === "string" && value.startsWith(ENVELOPE_PREFIX);
}

/**
 * Every secret-named value in `config`, at any depth, with `fn` applied to it
 * and its path (`a.b[2].c`). With `everySealed` (the read side), also every
 * value that {@link looksSealed} under any name: a later release may seal a
 * field this one does not name a secret, and this release must still open
 * it, so a rollback to it reads what that one wrote.
 */
export function mapSecretValues(
   value: unknown,
   fn: (secret: unknown, path: string, named: boolean) => unknown,
   everySealed = false,
   path = "",
): unknown {
   if (everySealed && path !== "" && looksSealed(value)) {
      return fn(value, path, false);
   }
   if (Array.isArray(value)) {
      return value.map((v, i) =>
         mapSecretValues(v, fn, everySealed, `${path}[${i}]`),
      );
   }
   if (value && typeof value === "object") {
      const out: Record<string, unknown> = {};
      for (const [k, v] of Object.entries(value)) {
         const at = path ? `${path}.${k}` : k;
         out[k] =
            isSecretFieldName(k) && v !== null && v !== undefined
               ? fn(v, at, true)
               : mapSecretValues(v, fn, everySealed, at);
      }
      return out;
   }
   return value;
}

/**
 * The path of the first secret-named value in `config` that is still an
 * envelope, which the store leaves only where it could not open one, or
 * undefined. What a connection lookup refuses on.
 */
export function unreadableSecretField(config: unknown): string | undefined {
   let found: string | undefined;
   mapSecretValues(
      config,
      (secret, field) => {
         if (found === undefined && looksSealed(secret)) found = field;
         return secret;
      },
      true,
   );
   return found;
}

/**
 * `config` with every value that {@link looksSealed} left out. For building
 * what only describes an entry whose secret could not be opened (its type and
 * name), where parsing an envelope as the credential it stands for would
 * throw. Never for opening the entry: it has lost the secret.
 */
export function withoutSealedValues<T extends object>(config: T): T {
   return mapSecretValues(
      config,
      (secret) => (looksSealed(secret) ? undefined : secret),
      true,
   ) as T;
}
