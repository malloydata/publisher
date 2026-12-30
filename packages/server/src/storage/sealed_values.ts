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
 * What a read answers in place of a stored secret no key opens, at the
 * secret's own field: it {@link looksSealed}, so a lookup refuses the entry
 * that holds it, and opens under no key, so a write that sends it back is
 * refused. It says nothing of the secret, not even its ciphertext.
 */
export const UNREADABLE_SECRET = "$pubsec$unreadable";

/**
 * {@link UNREADABLE_SECRET} for an entry whose secret fields are not known
 * either: no update can be told to hold every one, so none is written.
 */
export const UNREADABLE_UNNAMED = "$pubsec$unreadable-unnamed";

/**
 * {@link UNREADABLE_UNNAMED} for an entry whose settings or secret the store
 * no longer holds: there is nothing to lose, so an update that sends its part
 * of the entry again is written ({@link withoutMissingMarks}).
 */
export const UNREADABLE_MISSING = "$pubsec$unreadable-missing";

/** Whether `value` marks a part of an entry whose secret fields are not known. */
export function marksUnnamed(value: unknown): boolean {
   return value === UNREADABLE_UNNAMED || value === UNREADABLE_MISSING;
}

/**
 * `stored` without the {@link UNREADABLE_MISSING} mark of each part `next`
 * sends, which an update would otherwise carry over what it sends.
 */
export function withoutMissingMarks<T extends Record<string, unknown>>(
   stored: T,
   next: Record<string, unknown>,
): T {
   return Object.fromEntries(
      Object.entries(stored).filter(
         ([key, value]) =>
            fieldOf(value, "secrets") !== UNREADABLE_MISSING ||
            fieldOf(next, key) === undefined,
      ),
   ) as T;
}

/**
 * Whether a stored value is sealed, or claims to be: an envelope, a damaged
 * one, or a later version's. Never read as plaintext.
 */
export function looksSealed(value: unknown): value is string {
   return typeof value === "string" && value.startsWith(ENVELOPE_PREFIX);
}

/**
 * Where a value sits in a config: the object keys and array indices down to
 * it. Never compared or bound as text: a key may hold a dot, so `a.b` can be
 * one key or two.
 */
export type FieldPath = readonly (string | number)[];

/** A path as a message shows it (`a.b[2].c`). For reading only. */
export function fieldText(path: FieldPath): string {
   return path
      .map((part, i) =>
         typeof part === "number" ? `[${part}]` : i === 0 ? part : `.${part}`,
      )
      .join("");
}

/**
 * Every secret-named value in `config`, at any depth, with `fn` applied to it
 * and its path. With `everySealed` (the read side), also every
 * value that {@link looksSealed} under any name: a later release may seal a
 * field this one does not name a secret, and this release must still open
 * it, so a rollback to it reads what that one wrote.
 */
export function mapSecretValues(
   value: unknown,
   fn: (secret: unknown, path: FieldPath, named: boolean) => unknown,
   everySealed = false,
   path: FieldPath = [],
): unknown {
   if (everySealed && path.length > 0 && looksSealed(value)) {
      return fn(value, path, false);
   }
   if (Array.isArray(value)) {
      return value.map((v, i) =>
         mapSecretValues(v, fn, everySealed, [...path, i]),
      );
   }
   if (value && typeof value === "object") {
      const out: Record<string, unknown> = {};
      for (const [k, v] of Object.entries(value)) {
         const at = [...path, k];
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
         if (found === undefined && looksSealed(secret)) {
            found = fieldText(field);
         }
         return secret;
      },
      true,
   );
   return found;
}

/**
 * Where `secrets`, a stored entry's secrets apart from its settings, holds
 * one: `true` at each field's path and no value, or undefined when none does.
 * Any plain value there is a secret, whatever its name. An array keeps its
 * places, a null for an element that holds none.
 */
export function namedSecretFields(secrets: unknown): unknown {
   return overlay(secrets, (value, named) =>
      value !== null &&
      value !== undefined &&
      (named || typeof value !== "object")
         ? true
         : undefined,
   );
}

/** {@link UNREADABLE_SECRET} at each field {@link namedSecretFields} named. */
export function markFields(fields: unknown): unknown {
   return overlay(fields, (value) =>
      value === true ? UNREADABLE_SECRET : undefined,
   );
}

/** `value` with only its fields `leaf` answers for, each replaced by the answer. */
function overlay(
   value: unknown,
   leaf: (value: unknown, named: boolean) => unknown,
   named = false,
): unknown {
   const own = leaf(value, named);
   if (own !== undefined || named) return own;
   if (Array.isArray(value)) {
      const parts = value.map((v) => overlay(v, leaf));
      return parts.some((p) => p !== undefined)
         ? parts.map((p) => p ?? null)
         : undefined;
   }
   if (value === null || typeof value !== "object") return undefined;
   const parts = Object.entries(value)
      .map(([k, v]) => [k, overlay(v, leaf, isSecretFieldName(k))] as const)
      .filter(([, v]) => v !== undefined);
   return parts.length > 0 ? Object.fromEntries(parts) : undefined;
}

/**
 * The fields of `stored` no key opens for which `next` gives no new value: a
 * write of `next` would lose them. A null is a value (the caller clears the
 * field); an absent or blank one is not, since a form leaves blank what it
 * cannot show. An array's entries are matched by name, as an update's are, so
 * a reordered one is not mistaken for another.
 */
export function unsentUnreadableFields(
   stored: unknown,
   next: unknown,
   path = "",
): string[] {
   if (looksSealed(stored)) {
      const sent =
         stored !== UNREADABLE_UNNAMED &&
         next !== undefined &&
         next !== "" &&
         !looksSealed(next);
      return sent ? [] : [path];
   }
   if (Array.isArray(stored)) {
      const entries: unknown[] = Array.isArray(next) ? next : [];
      return stored.flatMap((entry, i) => {
         const name = fieldOf(entry, "name");
         const match =
            name === undefined
               ? entries[i]
               : entries.find((e) => fieldOf(e, "name") === name);
         return unsentUnreadableFields(entry, match, `${path}[${i}]`);
      });
   }
   if (stored === null || typeof stored !== "object") return [];
   return Object.entries(stored).flatMap(([key, value]) =>
      unsentUnreadableFields(
         value,
         fieldOf(next, key),
         path ? `${path}.${key}` : key,
      ),
   );
}

/** `value`'s own field `key`, or undefined when it is no object or has none. */
function fieldOf(value: unknown, key: string): unknown {
   return value !== null &&
      typeof value === "object" &&
      Object.hasOwn(value, key)
      ? (value as Record<string, unknown>)[key]
      : undefined;
}

/**
 * `config` with every value that {@link looksSealed} left out, and each of its
 * parts of which nothing else is left. For building
 * what only describes an entry whose secret could not be opened (its type and
 * name), where parsing an envelope as the credential it stands for would
 * throw. Never for opening the entry: it has lost the secret.
 */
export function withoutSealedValues<T extends object>(config: T): T {
   const open = mapSecretValues(
      config,
      (secret) => (looksSealed(secret) ? undefined : secret),
      true,
   ) as T;
   return Object.fromEntries(
      Object.entries(open).filter(([, part]) => JSON.stringify(part) !== "{}"),
   ) as T;
}
