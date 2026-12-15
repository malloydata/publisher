// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { assertTestSeam } from "../test_seam";

/**
 * A model file's served read (`Model.getModel()`), kept while what it is
 * built from stays the same.
 *
 * The read of a large model builds tens of megabytes of text on the main
 * thread: it serializes the model definition and scrubs its extract names.
 * The same text comes back on every read until its inputs change, so it is
 * kept, keyed on every input that can change while the model is loaded
 * (`Model.getStandardModel` says which).
 *
 * One entry per model, held by the model, so it goes when the model goes.
 * An entry no read has used for {@link MODEL_READ_IDLE_MS} is dropped, and
 * the memory governor drops every entry first when memory runs short
 * ({@link dropModelReadCaches}). While memory stays short, a read keeps
 * nothing new ({@link setModelReadKeepPolicy}), so the reads that follow a
 * drop do not take back what it gave. Nothing here is shared between models,
 * so no environment's reads can evict another's.
 */
export class ModelReadCache<T extends object> {
   private entry: { key: string; value: T; usedAt: number } | undefined;
   private readonly self = new WeakRef<ModelReadCache<object>>(this);

   /**
    * The value kept under `key`, or `compute()`'s, kept under `key` in place
    * of any other. The value is frozen: every reader shares it. While the keep
    * policy says no, a new value is returned and not kept, and any value kept
    * under another key is dropped.
    */
   read(key: string, compute: () => T, now: number = Date.now()): T {
      const entry = this.entry;
      if (entry?.key === key) {
         entry.usedAt = now;
         if (verifyOnHit) {
            const fresh = JSON.stringify(compute());
            if (fresh !== JSON.stringify(entry.value)) {
               throw new Error(
                  "A model read kept under one key differs from the read computed now: an input is missing from the key",
               );
            }
         }
         return entry.value;
      }
      const value = Object.freeze(compute());
      if (!mayKeep()) {
         this.drop();
         return value;
      }
      this.entry = { key, value, usedAt: now };
      holding.add(this.self);
      startSweep();
      return value;
   }

   /** Drop the kept value. Whether there was one. */
   drop(): boolean {
      const had = this.entry !== undefined;
      this.entry = undefined;
      holding.delete(this.self);
      return had;
   }

   /** Drop the kept value if no read used it in the last `idleMs`. Whether it did. */
   dropIfIdle(now: number, idleMs: number = MODEL_READ_IDLE_MS): boolean {
      if (this.entry === undefined || now - this.entry.usedAt < idleMs) {
         return false;
      }
      return this.drop();
   }
}

/** A kept read no read has used for this long is dropped. */
export const MODEL_READ_IDLE_MS = 10 * 60_000;

/** How often the idle entries are looked for, while any is kept. */
export const MODEL_READ_SWEEP_MS = 60_000;

/**
 * The caches holding a value, held weakly: a model that is unloaded takes its
 * cache, and the value in it, with it.
 */
const holding = new Set<WeakRef<ModelReadCache<object>>>();

let sweep: ReturnType<typeof setInterval> | undefined;

function startSweep(): void {
   if (sweep !== undefined) return;
   sweep = setInterval(() => sweepIdle(Date.now()), MODEL_READ_SWEEP_MS);
   sweep.unref?.();
}

/** Drop the idle values, forget the caches that went with their models, and stop when none is held. */
function sweepIdle(now: number): number {
   let dropped = 0;
   for (const ref of [...holding]) {
      const cache = ref.deref();
      if (cache === undefined) holding.delete(ref);
      else if (cache.dropIfIdle(now)) dropped++;
   }
   if (holding.size === 0 && sweep !== undefined) {
      clearInterval(sweep);
      sweep = undefined;
   }
   return dropped;
}

/**
 * Drop every kept model read, on every model: the memory governor's first and
 * cheapest step when memory runs short. A read after it builds its text again.
 * How many were dropped.
 */
export function dropModelReadCaches(): number {
   let dropped = 0;
   for (const ref of [...holding]) {
      if (ref.deref()?.drop()) dropped++;
   }
   holding.clear();
   if (sweep !== undefined) {
      clearInterval(sweep);
      sweep = undefined;
   }
   return dropped;
}

let mayKeep: () => boolean = () => true;

/**
 * Whether a read may keep a new value: false while the memory governor holds
 * back-pressure. A kept value is still served; only new ones are not kept.
 */
export function setModelReadKeepPolicy(policy: () => boolean): void {
   mayKeep = policy;
}

let verifyOnHit = false;

/**
 * On every hit, compute the read again and throw if it differs from the kept
 * one: a spec run with it on fails on an input a change adds without adding
 * it to the key. The test preload turns it on for every spec.
 */
export function setModelReadVerifyForTesting(on: boolean): void {
   assertTestSeam("setModelReadVerifyForTesting");
   verifyOnHit = on;
}

/** Run the idle sweep at `now`, for specs. How many it dropped. */
export function sweepModelReadCachesForTesting(now: number): number {
   assertTestSeam("sweepModelReadCachesForTesting");
   return sweepIdle(now);
}

/** How many caches hold a value now, for specs. */
export function heldModelReadCachesForTesting(): number {
   assertTestSeam("heldModelReadCachesForTesting");
   return holding.size;
}
