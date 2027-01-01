// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The keys of the rows retrieval stores (storage/derived_store.ts): each a
 * digest of everything the row was made from, so a row found under its key is
 * current. The package that owns the row is a column beside the key, not part
 * of it. A change to what a key covers is a new scheme tag: the rows under the
 * old one are no longer found, and the clean-up removes them.
 */

import { digest } from "./digest";

/** What an embedding was made with, apart from the text. */
interface EmbeddingIdentity {
   provider: string;
   /**
    * Where the request goes, the vendor's default filled in: two servers can
    * give different models one name.
    */
   address: string;
   model: string;
   /** The vector length asked for; undefined is the model's own. */
   dimensions: number | undefined;
   documentPrefix: string;
}

/** An embedding of `text`, as it is sent but for the document prefix. */
export function vectorKey(made: EmbeddingIdentity, text: string): string {
   return digest([
      "derived-vector/1",
      made.provider,
      made.address,
      made.model,
      made.dimensions ?? null,
      made.documentPrefix,
      text,
   ]);
}

/**
 * The values of `dimension` read with `givens` (their text, see
 * values_index.ts). `readKey` covers the definition, the connections, the data
 * files and the bound data.
 */
export function valueReadKey(read: {
   readKey: string;
   dimension: string;
   givens: string;
}): string {
   return digest([
      "derived-value-read/1",
      read.readKey,
      read.dimension,
      read.givens,
   ]);
}

/** A summary the chat model wrote. `modelId` names its provider too. */
export function summaryKey(made: {
   promptHash: string;
   modelId: string;
   input: string;
}): string {
   return digest([
      "derived-summary/1",
      made.promptHash,
      made.modelId,
      made.input,
   ]);
}
