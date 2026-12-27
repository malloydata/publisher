// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What the versions share in memory, by key, under one limit in bytes: the
 * compiled models, and what a package's search builds from them.
 *
 * A value is read when it is first asked for, once for all who ask meanwhile.
 * It is never copied, so whoever uses one must not write to it. Over the
 * limit, the value used longest ago leaves first. One in use never leaves, so
 * the cache is over its limit while those in use do not fit.
 *
 * Nothing here runs on a timer: what may leave does so when a read or a use
 * ends, or when the server is short of memory ({@link ModelCache.dropIdle}).
 */

import { logger } from "../../logger";
import {
   observeModelCache,
   recordModelCacheRead,
} from "../../model_cache_metrics";
import { settings } from "../../settings";

/** Something the cache keeps: its key, and how to read it when it is not there. */
export interface Kept<T> {
   /** Names the value for good: one key never stands for two values. */
   key: string;
   /**
    * The value, and the bytes of memory it takes. It may use other values of
    * the cache. A failure is not kept: who asks next reads again. A value that
    * takes more or less while it is used says so with `grew`.
    */
   read(grew: (bytes: number) => void): Promise<{ value: T; bytes: number }>;
   /**
    * Told when the read fails, before the use rejects. Each use that waits for a
    * read is told, whoever began it, also one that has given up.
    */
   failed?(error: unknown): void;
}

/** A value read again this soon after it left was still needed. */
const NEEDED_WITHIN_MS = 60_000;
/** So many of them say that the limit is too small, and not one odd use. */
const READ_AGAIN_TOO_OFTEN = 10;
const WARN_EVERY_MS = 5 * 60_000;

interface Entry {
   /** Rejects, for everyone who waits, when the read fails. */
   value: Promise<unknown>;
   /** What it counts against the limit now; 0 until it is read. */
   bytes: number;
   uses: number;
}

export class ModelCache {
   /** Used longest ago first: a use moves an entry to the end. */
   private readonly entries = new Map<string, Entry>();
   private bytes = 0;
   /** When each value left for want of room, in that order, for {@link NEEDED_WITHIN_MS}. */
   private readonly left = new Map<string, number>();
   /** When values were read again soon after that, since the last warning. */
   private readAgain: number[] = [];
   private warnedAt = -Infinity;

   constructor(private readonly options: { maxBytes: number }) {}

   /**
    * What `run` answers over the values of `kept`, in their order. None of
    * them leaves until `run` has settled. Rejects when a read fails, and at
    * once when `signal` aborts while they are read. The values are let go in
    * every case, also those whose read ends after the caller has left.
    */
   async use<T, R>(
      kept: readonly Kept<T>[],
      run: (values: T[]) => R | Promise<R>,
      signal?: AbortSignal,
   ): Promise<R> {
      signal?.throwIfAborted();
      const entries = kept.map((one) => {
         const entry = this.enter(one);
         void entry.value.catch((error) => one.failed?.(error));
         return entry;
      });
      try {
         const values = await unlessAborted(
            Promise.all(entries.map((entry) => entry.value as Promise<T>)),
            signal,
         );
         return await run(values);
      } finally {
         entries.forEach((entry, i) => {
            const leave = () => this.leave(kept[i]!.key, entry);
            entry.value.then(leave, leave);
         });
      }
   }

   /**
    * What is in memory now, beside the limit it may be over. A value still
    * being read counts no bytes.
    */
   get size(): { values: number; bytes: number; maxBytes: number } {
      return {
         values: this.entries.size,
         bytes: this.bytes,
         maxBytes: this.options.maxBytes,
      };
   }

   /**
    * Drops every value that nothing uses, though they fit, and answers how many
    * and the bytes they took. The next use of one reads it again.
    */
   dropIdle(): { values: number; bytes: number } {
      const before = this.size;
      for (const [key, entry] of this.entries) {
         if (entry.uses === 0) this.drop(key, entry);
      }
      return {
         values: before.values - this.entries.size,
         bytes: before.bytes - this.bytes,
      };
   }

   private enter<T>({ key, read }: Kept<T>): Entry {
      let entry = this.entries.get(key);
      recordModelCacheRead(entry ? "memory" : "disk");
      if (!entry) {
         this.noteReadAgain(key);
         const grew = (bytes: number) => {
            started.bytes += bytes;
            // One that has left is no longer counted.
            if (this.entries.get(key) === started) this.bytes += bytes;
         };
         const started: Entry = {
            // A read that throws at once fails as one that rejects.
            value: Promise.resolve()
               .then(() => read(grew))
               .then(
                  ({ value, bytes }) => {
                     grew(bytes);
                     this.trim();
                     return value;
                  },
                  (error: unknown) => {
                     this.entries.delete(key);
                     this.bytes -= started.bytes;
                     throw error;
                  },
               ),
            bytes: 0,
            uses: 0,
         };
         entry = started;
      }
      entry.uses++;
      this.putLast(key, entry);
      return entry;
   }

   private leave(key: string, entry: Entry): void {
      entry.uses--;
      // Not one whose read failed: it is no longer here.
      if (this.entries.get(key) !== entry) return;
      this.putLast(key, entry);
      this.trim();
   }

   /** Put `entry` last in line to leave. */
   private putLast(key: string, entry: Entry): void {
      this.entries.delete(key);
      this.entries.set(key, entry);
   }

   private trim(): void {
      for (const [key, entry] of this.entries) {
         if (this.bytes <= this.options.maxBytes) return;
         if (entry.uses > 0) continue;
         this.drop(key, entry);
         this.left.delete(key);
         this.left.set(key, Date.now());
      }
   }

   private drop(key: string, entry: Entry): void {
      this.entries.delete(key);
      this.bytes -= entry.bytes;
   }

   /** Warns, now and then, when values that are still needed keep leaving. */
   private noteReadAgain(key: string): void {
      const { maxBytes } = this.options;
      const now = Date.now();
      const isRecent = (at: number) => now - at < NEEDED_WITHIN_MS;
      for (const [old, at] of this.left) {
         if (isRecent(at)) break;
         this.left.delete(old);
      }
      // A limit of 0 asks for this.
      if (!this.left.delete(key) || maxBytes === 0) return;
      this.readAgain = [...this.readAgain.filter(isRecent), now];
      if (
         this.readAgain.length < READ_AGAIN_TOO_OFTEN ||
         now - this.warnedAt < WARN_EVERY_MS
      ) {
         return;
      }
      this.warnedAt = now;
      logger.warn(
         "Compiled models that queries still need are read from disk again and again, because they do not all fit in the memory allowed for them. Queries wait for this, and some may be refused. Raise PUBLISHER_PACKAGE_LOAD_MODEL_CACHE_MAX_BYTES if the server has the memory.",
         { maxBytes, readAgainInTheLastMinute: this.readAgain.length },
      );
      this.readAgain = [];
   }
}

/** The server's one cache, under its setting, with its size in the metrics. */
export function serverModelCache(): ModelCache {
   const cache = new ModelCache({
      maxBytes: settings.get("packageLoad.modelCacheMaxBytes"),
   });
   observeModelCache(() => cache.size);
   return cache;
}

/** `waiting`, unless `signal` aborts first: then rejects with its reason. */
async function unlessAborted<T>(
   waiting: Promise<T>,
   signal: AbortSignal | undefined,
): Promise<T> {
   if (!signal) return waiting;
   let onAbort = () => {};
   const aborted = new Promise<never>((_, reject) => {
      onAbort = () => reject(signal.reason);
      signal.addEventListener("abort", onAbort, { once: true });
   });
   try {
      return await Promise.race([waiting, aborted]);
   } finally {
      signal.removeEventListener("abort", onAbort);
   }
}
