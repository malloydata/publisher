// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The one hash and the one canonical encoding every address is computed
 * with: `sha256Hex` over `canonicalJson` of a preimage that opens with its
 * scheme tag. Malloy's `makeDigest` stays Malloy's, the compiler key's.
 *
 * `canonicalJson` is `JSON.stringify` with every object's keys sorted by
 * code unit: an undefined object value is dropped, an undefined array
 * element is null. On a value of arrays and primitives alone it equals
 * `JSON.stringify`, so an address hashed that way keeps its bytes.
 *
 * One file entry is `[path, size, sha256hex]`.
 */

import { createHash } from "crypto";

/** The sha256 of `value` (a string as UTF-8), in lowercase hex. */
export function sha256Hex(value: string | Uint8Array): string {
   return createHash("sha256").update(value).digest("hex");
}

function sorted(value: unknown): unknown {
   if (Array.isArray(value)) return value.map(sorted);
   if (value !== null && typeof value === "object") {
      const out: Record<string, unknown> = {};
      for (const key of Object.keys(value).sort((a, b) =>
         a < b ? -1 : a > b ? 1 : 0,
      )) {
         out[key] = sorted((value as Record<string, unknown>)[key]);
      }
      return out;
   }
   return value;
}

/** `value` as canonical JSON: every object's keys sorted by code unit. */
export function canonicalJson(value: unknown): string {
   return JSON.stringify(sorted(value)) ?? "null";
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
