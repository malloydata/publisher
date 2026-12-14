// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The text a model read builds before it looks at the caller, kept between
 * reads of the same loaded model (`modelRead.cacheBytes`).
 *
 * A model read serializes the served `modelDef`, names the package's extract
 * tables by their targets in it, and serializes `modelInfo` and each
 * `sourceInfo`. On a package with many extracts that is tens of megabytes of
 * work on the main thread, the same for every caller, done again on every
 * read. This keeps the result.
 *
 * Each loaded model is a slot, named by an object the model holds (never the
 * model itself, so an unloaded model is not kept alive by its entry; its entry
 * ages out). An entry carries the key it was built under, which names
 * everything the text depends on beyond the model's own state (fixed when the
 * model is built): a read whose key differs builds again and replaces it.
 *
 * Bounded by the summed length of the kept text, least recently read first.
 * The budget is read at each store, so a changed setting applies to the next
 * one; `0` keeps nothing.
 */

import { settings } from "../settings";

/** What a model read builds before it looks at the caller, serialized. */
export interface ModelReadText {
   dataStyles: string;
   modelDef: string | undefined;
   modelInfo: string;
   sourceInfos: string[] | undefined;
}

interface Entry {
   key: string;
   text: ModelReadText;
   size: number;
}

/** A byte-bounded, least-recently-read cache of {@link ModelReadText}. */
export class ModelReadCache {
   private readonly entries = new Map<object, Entry>();
   private total = 0;
   private hitCount = 0;

   constructor(private readonly budget: () => number) {}

   /**
    * The text kept for `slot` when it was built under `key`; else `build`'s,
    * kept for the next read when it fits the budget.
    */
   read(slot: object, key: string, build: () => ModelReadText): ModelReadText {
      const held = this.entries.get(slot);
      if (held && held.key === key) {
         // Re-insert so iteration order is least recently read first.
         this.entries.delete(slot);
         this.entries.set(slot, held);
         this.hitCount += 1;
         return held.text;
      }
      const text = build();
      this.store(slot, key, text);
      return text;
   }

   private store(slot: object, key: string, text: ModelReadText): void {
      this.drop(slot);
      const budget = this.budget();
      if (budget <= 0) return;
      const size = sizeOf(text);
      // One entry larger than the whole budget would evict everything else.
      if (size > budget) return;
      this.entries.set(slot, { key, text, size });
      this.total += size;
      while (this.total > budget) {
         const oldest = this.entries.keys().next().value;
         if (oldest === undefined) break;
         this.drop(oldest);
      }
   }

   private drop(slot: object): void {
      const entry = this.entries.get(slot);
      if (!entry) return;
      this.entries.delete(slot);
      this.total -= entry.size;
   }

   /** Entries kept. */
   get size(): number {
      return this.entries.size;
   }

   /** The summed length of the kept text. */
   get length(): number {
      return this.total;
   }

   /** Reads answered from a kept entry since the cache was created. */
   get hits(): number {
      return this.hitCount;
   }
}

function sizeOf(text: ModelReadText): number {
   return (
      text.dataStyles.length +
      (text.modelDef?.length ?? 0) +
      text.modelInfo.length +
      (text.sourceInfos ?? []).reduce((n, s) => n + s.length, 0)
   );
}

/** The model-read cache's budget (`modelRead.cacheBytes`); 0 keeps nothing. */
export function getModelReadCacheBytes(): number {
   return settings.get("modelRead.cacheBytes");
}

/** The server's one cache, sized by `modelRead.cacheBytes`. */
export const modelReadCache = new ModelReadCache(getModelReadCacheBytes);
