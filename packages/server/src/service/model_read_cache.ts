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
 * - **On the model.** A model owns one {@link ModelReadSlot} and the kept
 *   text lives in it, so it is freed with the model. The budget's books hold
 *   a slot only weakly.
 * - **Under its key.** A slot's text is reused only under the key it was
 *   built with, which names everything the text depends on beyond the model's
 *   own state (fixed when the model is built). A read under another key
 *   builds again and replaces it.
 * - **Within its environment's budget.** Each environment has its own budget,
 *   so one environment's reads never drop another's: over budget, the
 *   environment's least recently read text goes first. Text larger than the
 *   whole budget is not kept, and a budget of 0 keeps nothing. A text counts
 *   the bytes it takes in memory ({@link sizeOf}). The budget is
 *   read at each store, so a changed setting applies to the next one.
 * - **Not for long when idle.** Text no read has used for
 *   {@link MODEL_READ_IDLE_MS} is dropped by a sweep that runs once a minute
 *   while anything is kept.
 * - **Never under memory pressure.** The memory governor's release pass drops
 *   all of it first ({@link dropAllModelReads}): a dropped text costs one
 *   rebuild on its next read. While the governor holds its backpressure, a
 *   read builds and serves its text but keeps none
 *   ({@link setModelReadPressureProbe}), so reads do not refill what a pass
 *   released before the worker recovers.
 */

import { settings } from "../settings";
import { assertTestSeam } from "../test_seam";

/** What a model read builds before it looks at the caller, serialized. */
export interface ModelReadText {
   dataStyles: string;
   modelDef: string | undefined;
   modelInfo: string;
   sourceInfos: readonly string[] | undefined;
}

/** How long text no read has used is kept. */
export const MODEL_READ_IDLE_MS = 10 * 60_000;

/** How often the idle sweep runs while anything is kept. */
const SWEEP_MS = 60_000;

/** The text a slot keeps, with what it was built under. */
interface Kept {
   key: string;
   text: ModelReadText;
   size: number;
   usedAt: number;
   environment: string;
}

let nextSlotId = 0;

/** A loaded model's place in the cache: the model holds it, and only the model. */
export class ModelReadSlot {
   readonly id = nextSlotId++;
   kept: Kept | undefined;
}

/** One environment's books: the slots that keep text, least recently read first. */
interface Books {
   held: Map<number, { slot: WeakRef<ModelReadSlot>; size: number }>;
   size: number;
}

/** Kept model-read text, bounded per environment. */
export class ModelReadCache {
   private readonly books = new Map<string, Books>();
   private sweep: ReturnType<typeof setInterval> | undefined;
   private hitCount = 0;
   private verify = false;

   constructor(
      private readonly budget: () => number,
      private readonly underPressure: () => boolean = () => false,
   ) {}

   /**
    * The text `slot` keeps under `key`; else `build`'s, kept in
    * `environment`'s budget for the next read when it fits.
    */
   read(
      slot: ModelReadSlot,
      environment: string,
      key: string,
      build: () => ModelReadText,
      now: number = Date.now(),
   ): ModelReadText {
      const kept = slot.kept;
      if (kept && kept.key === key) {
         kept.usedAt = now;
         const books = this.books.get(kept.environment);
         const entry = books?.held.get(slot.id);
         if (books && entry) {
            // Re-insert so iteration order is least recently read first.
            books.held.delete(slot.id);
            books.held.set(slot.id, entry);
         }
         this.hitCount += 1;
         if (this.verify && !sameText(build(), kept.text)) {
            throw new Error(
               "A kept model read differs from the one built now: the key leaves out something the text depends on",
            );
         }
         return kept.text;
      }
      const text = frozen(build());
      this.drop(slot);
      const budget = this.budget();
      const size = sizeOf(text);
      // One text larger than the whole budget would drop everything else.
      if (budget <= 0 || size > budget || this.underPressure()) return text;
      slot.kept = { key, text, size, usedAt: now, environment };
      const books = this.booksOf(environment);
      books.held.set(slot.id, { slot: new WeakRef(slot), size });
      books.size += size;
      while (books.size > budget) {
         const oldest = books.held.keys().next().value;
         if (oldest === undefined) break;
         this.forget(books, oldest);
      }
      this.startSweep();
      return text;
   }

   /** Drop what `slot` keeps, if anything. */
   drop(slot: ModelReadSlot): void {
      const kept = slot.kept;
      if (!kept) return;
      const books = this.books.get(kept.environment);
      if (books) this.forget(books, slot.id);
      slot.kept = undefined;
   }

   /** Drop every kept text; how many. */
   dropAll(): number {
      let dropped = 0;
      for (const books of this.books.values()) {
         for (const id of [...books.held.keys()]) {
            if (this.forget(books, id)) dropped += 1;
         }
      }
      this.books.clear();
      this.stopSweep();
      return dropped;
   }

   /** Drop the text no read has used for {@link MODEL_READ_IDLE_MS}; how many. */
   dropIdle(now: number = Date.now()): number {
      let dropped = 0;
      for (const [environment, books] of this.books) {
         for (const [id, entry] of [...books.held]) {
            const slot = entry.slot.deref();
            // A slot the garbage collector took went with its model: only
            // the books still count it.
            if (!slot?.kept) this.forget(books, id);
            else if (now - slot.kept.usedAt >= MODEL_READ_IDLE_MS) {
               if (this.forget(books, id)) dropped += 1;
            }
         }
         if (books.held.size === 0) this.books.delete(environment);
      }
      if (this.books.size === 0) this.stopSweep();
      return dropped;
   }

   /** Remove `id` from `books`, dropping its slot's text; whether it held any. */
   private forget(books: Books, id: number): boolean {
      const entry = books.held.get(id);
      if (!entry) return false;
      books.held.delete(id);
      books.size -= entry.size;
      const slot = entry.slot.deref();
      if (!slot?.kept) return false;
      slot.kept = undefined;
      return true;
   }

   private booksOf(environment: string): Books {
      let books = this.books.get(environment);
      if (!books) {
         books = { held: new Map(), size: 0 };
         this.books.set(environment, books);
      }
      return books;
   }

   private startSweep(): void {
      if (this.sweep !== undefined) return;
      this.sweep = setInterval(() => this.dropIdle(), SWEEP_MS);
      this.sweep.unref?.();
   }

   private stopSweep(): void {
      if (this.sweep === undefined) return;
      clearInterval(this.sweep);
      this.sweep = undefined;
   }

   /** Texts kept, across environments. */
   get size(): number {
      let n = 0;
      for (const books of this.books.values()) n += books.held.size;
      return n;
   }

   /** The bytes `environment`'s kept text takes in memory. */
   lengthOf(environment: string): number {
      return this.books.get(environment)?.size ?? 0;
   }

   /** Reads answered from kept text since the cache was created. */
   get hits(): number {
      return this.hitCount;
   }

   /**
    * Build the text again on every hit and throw when it differs from the
    * kept one, so a spec catches a key that leaves out an input.
    */
   setVerifyForTesting(on: boolean): void {
      assertTestSeam("setVerifyForTesting");
      this.verify = on;
   }
}

function frozen(text: ModelReadText): ModelReadText {
   return Object.freeze({
      ...text,
      sourceInfos: text.sourceInfos && Object.freeze([...text.sourceInfos]),
   });
}

/**
 * The bytes `text` takes in memory: a string made only of Latin-1 characters
 * is held at one byte a character, any other at two (UTF-16).
 */
function sizeOf(text: ModelReadText): number {
   return (
      bytesOf(text.dataStyles) +
      bytesOf(text.modelDef ?? "") +
      bytesOf(text.modelInfo) +
      (text.sourceInfos ?? []).reduce((n, s) => n + bytesOf(s), 0)
   );
}

const BEYOND_LATIN1 = /[\u0100-\uffff]/;

function bytesOf(s: string): number {
   return BEYOND_LATIN1.test(s) ? 2 * s.length : s.length;
}

function sameText(a: ModelReadText, b: ModelReadText): boolean {
   return (
      a.dataStyles === b.dataStyles &&
      a.modelDef === b.modelDef &&
      a.modelInfo === b.modelInfo &&
      JSON.stringify(a.sourceInfos ?? null) ===
         JSON.stringify(b.sourceInfos ?? null)
   );
}

/** Each environment's budget for kept model reads (`modelRead.cacheBytes`); 0 keeps nothing. */
export function getModelReadCacheBytes(): number {
   return settings.get("modelRead.cacheBytes");
}

let pressureProbe: (() => boolean) | null = null;

/**
 * Whether the memory governor holds its backpressure now; set by the server
 * that starts a governor, `null` (never) without one.
 */
export function setModelReadPressureProbe(probe: (() => boolean) | null): void {
   pressureProbe = probe;
}

/** The server's one cache. */
export const modelReadCache = new ModelReadCache(
   getModelReadCacheBytes,
   () => pressureProbe?.() ?? false,
);

/** Drop every kept model read, as the memory governor's release pass does; how many. */
export function dropAllModelReads(): number {
   return modelReadCache.dropAll();
}
