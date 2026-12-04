// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type {
   Materialization,
   MaterializationListOptions,
} from "../DatabaseInterface";

/** Slots kept at once. A history holds manifests, so the count is bounded. */
const MAX_SLOTS = 64;

interface Slot {
   generation: number;
   /** The full history, newest first, once loaded for this generation. */
   runs?: Materialization[];
   loading?: { generation: number; promise: Promise<Materialization[]> };
}

const slotKey = (environmentId: string, packageName: string): string =>
   JSON.stringify([environmentId, packageName]);

/**
 * The run history of each (environment, package) slot, read from the store
 * once and kept until a write that can change it. Every caller that folds
 * history (what a package serves, which tables a run owns, what a reclaim may
 * drop) reads it from here instead of re-reading and re-parsing every run.
 *
 * A write invalidates its slot (a create, or a status or metadata update, names
 * its slot) or every slot (a delete by id, a version or package or
 * environment delete, a publish: they clear rows of slots the call does not
 * name). The invalidation lands after the write has completed, and a read that
 * started before it is never kept: a slot's generation moves on each
 * invalidation and a load keeps its result only if the generation is still the
 * one it started under.
 */
export class RunHistoryCache {
   private readonly slots = new Map<string, Slot>();
   private epoch = 0;
   /** Reads of the store, for tests and metrics. */
   storeReads = 0;

   /**
    * The slot's runs, filtered as `options` say (its `limit` and `offset` are
    * not served here: a bounded read goes to the store). The array is a copy,
    * but the run records in it are the cached ones, shared by every reader of
    * the slot until its next write: a caller copies a record (or its
    * `metadata` or `manifest`) before changing it, as the reclaimer does.
    */
   async read(
      environmentId: string,
      packageName: string,
      load: () => Promise<Materialization[]>,
      options?: Pick<
         MaterializationListOptions,
         "version" | "includeUnversioned"
      >,
   ): Promise<Materialization[]> {
      const key = slotKey(environmentId, packageName);
      let slot = this.slots.get(key);
      if (!slot) {
         slot = { generation: this.epoch };
         this.slots.set(key, slot);
         this.evictBeyondBound(key);
      } else {
         // Most recently used last.
         this.slots.delete(key);
         this.slots.set(key, slot);
      }
      const runs = await this.runsOf(slot, load);
      if (options?.version === undefined) return runs.slice();
      return runs.filter((m) =>
         options.includeUnversioned
            ? m.version === options.version || m.version === null
            : m.version === options.version,
      );
   }

   private async runsOf(
      slot: Slot,
      load: () => Promise<Materialization[]>,
   ): Promise<Materialization[]> {
      if (slot.runs) return slot.runs;
      const generation = slot.generation;
      if (slot.loading?.generation !== generation) {
         this.storeReads++;
         const promise = load().then((runs) => {
            if (slot.generation === generation) slot.runs = runs;
            return runs;
         });
         const loading = { generation, promise };
         slot.loading = loading;
         const clear = () => {
            if (slot.loading === loading) slot.loading = undefined;
         };
         promise.then(clear, clear);
      }
      return slot.loading!.promise;
   }

   /** One slot's history may have changed. */
   invalidate(environmentId: string, packageName: string): void {
      const slot = this.slots.get(slotKey(environmentId, packageName));
      if (!slot) return;
      slot.generation++;
      slot.runs = undefined;
   }

   /** Any slot's history may have changed. */
   invalidateAll(): void {
      this.epoch++;
      for (const slot of this.slots.values()) {
         slot.generation++;
         slot.runs = undefined;
      }
   }

   private evictBeyondBound(keep: string): void {
      while (this.slots.size > MAX_SLOTS) {
         const oldest = this.slots.keys().next().value as string;
         if (oldest === keep) return;
         // An evicted slot's in-flight load must not be kept: bump it.
         const slot = this.slots.get(oldest)!;
         slot.generation++;
         slot.runs = undefined;
         this.slots.delete(oldest);
      }
   }
}
