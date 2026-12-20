// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The server's hash primitives (docs/design/hashing.md): the one hash
 * function and the one canonical encoding every derived hash, digest and
 * identity in the server is computed with. hash_ratchet.spec.ts holds every
 * other module to them.
 *
 * - `sha256Hex` / `sha256Bytes`: sha256 of bytes, a string as UTF-8.
 * - `sha256Stream`: the same hash fed in parts, for a file streamed or a
 *   preimage framed part by part; its value is the hash of the parts
 *   concatenated.
 * - `canonicalJson`: `JSON.stringify` with every object's keys sorted by code
 *   unit (an undefined object value dropped, an undefined array element
 *   null, a `toJSON` honoured). On a value of arrays and primitives alone it
 *   equals `JSON.stringify`, so a hash of such a value keeps its bytes.
 * - `digest([schemeTag, ...parts])`: `sha256Hex(canonicalJson(preimage))`,
 *   the shape every new structured hash takes.
 * - `short(hex, n)`: a prefix, for a name.
 *
 * Malloy's `makeDigest` stays Malloy's, the compiler key's.
 *
 * One file entry is `[path, size, sha256hex]`.
 *
 * A leaf: it imports only `crypto`.
 */

import { createHash } from "crypto";

/** The sha256 of `value` (a string as UTF-8), in lowercase hex. */
export function sha256Hex(value: string | Uint8Array): string {
   return createHash("sha256").update(value).digest("hex");
}

/** The sha256 of `value` (a string as UTF-8), as its 32 raw bytes. */
export function sha256Bytes(value: string | Uint8Array): Buffer {
   return createHash("sha256").update(value).digest();
}

/** A sha256 fed in parts (each string as UTF-8), read once at the end. */
export interface Sha256Stream {
   update(part: string | Uint8Array): Sha256Stream;
   /** The digest, in lowercase hex. */
   hex(): string;
}

/** A new {@link Sha256Stream}: its hex is the sha256 of every part, in order, concatenated. */
export function sha256Stream(): Sha256Stream {
   const hash = createHash("sha256");
   const stream: Sha256Stream = {
      update(part) {
         hash.update(part);
         return stream;
      },
      hex: () => hash.digest("hex"),
   };
   return stream;
}

function byCodeUnit(a: string, b: string): number {
   return a < b ? -1 : a > b ? 1 : 0;
}

/**
 * `value` as canonical JSON: every object's keys sorted by code unit, at
 * every depth. An object is rebuilt in that order, so, as with any
 * JavaScript object, integer-like keys come first in ascending order.
 * `"null"` for a value JSON has no text for.
 */
export function canonicalJson(value: unknown): string {
   return (
      JSON.stringify(value, (_key, inner: unknown) =>
         inner !== null && typeof inner === "object" && !Array.isArray(inner)
            ? Object.fromEntries(
                 Object.entries(inner as Record<string, unknown>).sort(
                    ([a], [b]) => byCodeUnit(a, b),
                 ),
              )
            : inner,
      ) ?? "null"
   );
}

/** The digest of `preimage`, `[schemeTag, ...parts]`: 64 lowercase hex characters. */
export function digest(preimage: readonly [string, ...unknown[]]): string {
   return sha256Hex(canonicalJson(preimage));
}

/** The first `length` characters of `hex`. */
export function short(hex: string, length: number): string {
   return hex.slice(0, length);
}

/** One file as every hash folds it. */
export type FileEntry = readonly [path: string, size: number, sha256: string];
