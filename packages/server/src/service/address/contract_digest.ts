// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `contractDigest`: a digest of what a reader of a stored table depends on,
 * each column's name, native type and collation, in table order. A
 * downstream records it per upstream (`builtFrom[].contractDigest`), and a
 * host compares it across releases, so it moves only when its upstream's
 * table did. Each type is spelled by `addressSpelling/1`, the one speller of
 * every hash persisted and compared across releases (the stored address
 * too), so a release that only respells a type moves no digest.
 *
 * Moved onto `addressSpelling/1` at 0.28.0: its value changed once, for a
 * contract holding a type the synonyms respell.
 */

import { addressSpelling } from "./address_spelling";
import { canonicalJson, sha256Hex, short } from "./digest";

/** What the digest reads of a column contract (`ColumnContract`). */
export interface DigestedContract {
   dialect?: string;
   columns: readonly {
      name: string;
      nativeType: string;
      collation: string | null;
   }[];
}

/** `contract`'s digest: 32 lowercase hex characters. */
export function contractDigest(contract: DigestedContract): string {
   const canonical = contract.columns.map((c) => [
      c.name,
      addressSpelling(c.nativeType, contract.dialect),
      c.collation,
   ]);
   return short(sha256Hex(canonicalJson(canonical)), 32);
}
