// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { PackageLoadTimeoutError } from "../../errors";
import { locks } from "../locks";
import {
   VersionSlot,
   type NotLoadedCause,
   type VersionSlotEvent,
} from "../environment/version_slot";
import {
   outsideAnyLoad,
   waitUnlessAborted,
   withPackageLoadDeadline,
} from "../sessions/package_load_deadline";

/**
 * A load that finished after its version was evicted. Its result was
 * released rather than cached; the caller resolves the version again, which
 * now answers what the eviction meant (archived, deleted).
 */
export class VersionEvictedDuringLoadError extends Error {
   constructor(packageName: string, versionId: string) {
      super(
         `Version ${versionId} of package ${packageName} was unloaded while it was loading.`,
      );
      this.name = "VersionEvictedDuringLoadError";
   }
}

export type { NotLoadedCause } from "../environment/version_slot";

/** An unload's cause, for {@link VersionCache.evict} and {@link VersionCache.detach}. */
export type UnloadCause = Exclude<NotLoadedCause, { kind: "load_failed" }>;

interface VersionCacheHooks<T> {
   /** Load one version. Runs at most once at a time per version. */
   load(packageName: string, versionId: string): Promise<T>;
   /** Release a loaded version that leaves the cache (close its connections). */
   release(packageName: string, versionId: string, loaded: T): void;
   /**
    * A copy entered the cache, by any way in: called in the step that makes
    * it findable, before anything can read it from here.
    */
   entered?(value: T): void;
   /**
    * A load was cached: it finished and no evict overtook it. Not called for
    * a load whose result was released instead.
    */
   loaded?(packageName: string, versionId: string, value: T): void;
   /**
    * What a load the deadline refused after it produced `value` wrote that
    * stays (its captured contract, stored), in the words of the timeout's
    * message; undefined when it wrote nothing that stays.
    */
   retainedOnRefusal?(
      packageName: string,
      versionId: string,
      value: T,
   ): string | undefined;
   /**
    * Whether a failed load says something about the version, so it is kept
    * as its {@link NotLoadedCause}. Every failure is, when absent.
    */
   isVersionFault?(error: unknown): boolean;
   /**
    * Whether `loaded` may answer still. Asked at each {@link VersionCache.get};
    * one that may not is evicted, and the version is loaded again.
    */
   isCurrent?(packageName: string, versionId: string, loaded: T): boolean;
   /**
    * The version's slot, whose phase this cache moves and whose cause it
    * reports (docs/design/server-domain.md §1.5): the environment's, on the
    * package's node. Without it the cache keeps slots of its own.
    */
   slot?(packageName: string, versionId: string): VersionPhaseCell;
   /** The version's slot when there is one: a read never makes one. */
   peekSlot?(
      packageName: string,
      versionId: string,
   ): VersionPhaseCell | undefined;
   /** The slots of every version of a package that has one. */
   slotsOf?(packageName: string): Iterable<VersionPhaseCell>;
}

/** What the cache reads and moves of a version's slot. */
export type VersionPhaseCell = Pick<
   VersionSlot,
   "apply" | "notLoadedCause" | "phase"
>;

/**
 * The loaded versions of an environment's packages, keyed by
 * `(package, version)`.
 *
 * A version's files never change, so a loaded version is served as it is,
 * with no lock: there is nothing to reload. Loads are single-flight per
 * version, so concurrent first reads of one version share one load while
 * other versions load in parallel. A version stays loaded until it is
 * archived, its package is deleted, or a rebind after a build that it cannot
 * take unloads it ({@link evict}); being superseded as `latest` does not.
 */
export class VersionCache<T> {
   private readonly loaded = new Map<string, T>();
   /**
    * The loaded version ids of each package, kept beside {@link loaded} by
    * {@link setLoaded} and {@link deleteLoaded}, so one package's versions
    * are found without scanning every loaded version (`/status` asks for
    * each package's).
    */
   private readonly loadedByPackage = new Map<string, Set<string>>();
   private readonly loading = new Map<string, Promise<T>>();
   /** Bumped by every evict, so a load in flight can tell it was overtaken. */
   private readonly generations = new Map<string, number>();
   /** When each loaded version was last served from the cache ({@link get}), or cached. */
   private readonly lastUsed = new Map<string, number>();
   /** The cache's own slots, when the hooks give none (a cache on its own). */
   private readonly ownSlots = new Map<string, VersionSlot>();

   constructor(
      private readonly hooks: VersionCacheHooks<T>,
      private readonly now: () => number = Date.now,
   ) {}

   /** The version's slot: where its phase, and so its not-loaded cause, live. */
   private slot(packageName: string, versionId: string): VersionPhaseCell {
      if (this.hooks.slot) return this.hooks.slot(packageName, versionId);
      const k = key(packageName, versionId);
      let slot = this.ownSlots.get(k);
      if (!slot) {
         slot = new VersionSlot(k, versionId);
         this.ownSlots.set(k, slot);
      }
      return slot;
   }

   private move(
      packageName: string,
      versionId: string,
      event: VersionSlotEvent,
   ): void {
      this.slot(packageName, versionId).apply(event);
   }

   /** The loaded version, without loading it. */
   peek(packageName: string, versionId: string): T | undefined {
      return this.loaded.get(key(packageName, versionId));
   }

   isLoaded(packageName: string, versionId: string): boolean {
      return this.loaded.has(key(packageName, versionId));
   }

   /**
    * Record that a load of the version made off the cache, from
    * `generation`, failed: why it is not loaded, as a failed load through
    * {@link get} records it, unless a copy is held or an evict overtook it.
    * With a load through the cache in flight, that load speaks for the
    * version: the failure is kept as the cause it reports while it runs, and
    * leaves if it ends without speaking (an abort).
    */
   noteLoadFailed(
      packageName: string,
      versionId: string,
      error: unknown,
      generation: number,
   ): void {
      const k = key(packageName, versionId);
      if (this.loaded.has(k)) return;
      if ((this.generations.get(k) ?? 0) !== generation) return;
      if (!(this.hooks.isVersionFault?.(error) ?? true)) return;
      if (this.loading.has(k)) {
         // Its phase is loading: `loaded` from registered is illegal, so
         // the failure goes on the load in flight, never a phase of its own.
         this.move(packageName, versionId, {
            type: "loadFaultedBeside",
            generation,
            error,
         });
         return;
      }
      // On the slot, as a load through the cache that failed moves it.
      this.move(packageName, versionId, { type: "beginLoad", generation });
      this.move(packageName, versionId, {
         type: "loadFaulted",
         generation,
         error,
      });
   }

   /** Whether a load of the version is in flight now. */
   isLoading(packageName: string, versionId: string): boolean {
      return this.loading.has(key(packageName, versionId));
   }

   /**
    * The loaded version, loading it first if it is not. A load is shared by
    * every caller that asks while it runs, so it runs outside any caller's
    * package load (package_load_deadline.ts), under a deadline of its own:
    * a caller cancelled (its deadline, its client gone) stops waiting for
    * it, and never stops it for the others. It starts from `locks.detach`
    * too, holding none of the locks its first caller holds: it is not that
    * caller's work, and a lock it takes is ordered on its own
    * (docs/design/server-domain.md §2.3, rule 3).
    */
   async get(packageName: string, versionId: string): Promise<T> {
      const k = key(packageName, versionId);
      const ready = this.loaded.get(k);
      if (ready !== undefined) {
         if (this.hooks.isCurrent?.(packageName, versionId, ready) ?? true) {
            this.lastUsed.set(k, this.now());
            return ready;
         }
         this.evict(packageName, versionId);
      }
      const inFlight = this.loading.get(k);
      if (inFlight) return this.waitFor(inFlight);

      const generation = this.generations.get(k) ?? 0;
      this.move(packageName, versionId, { type: "beginLoad", generation });
      const entry: { load?: Promise<T> } = {};
      entry.load = detached(() =>
         outsideAnyLoad(async () => {
            // Yield first, so the entry is registered below before anything in
            // here can settle, even a load that throws synchronously.
            await Promise.resolve();
            try {
               // Its own deadline, from its start, so what precedes the compile
               // (restoring missing files, waiting for the files lock) is
               // bounded and cancelled too, never a caller's deadline.
               // A version the hook returned, though the deadline then refused
               // the load (it passed during the binds after the compile), is
               // released: nothing caches or serves it.
               let produced: { value: T } | undefined;
               const value = await withPackageLoadDeadline(
                  packageName,
                  async () => {
                     const loaded = await this.hooks.load(
                        packageName,
                        versionId,
                     );
                     produced = { value: loaded };
                     return loaded;
                  },
                  { startedAt: performance.now() },
               ).catch((caught: unknown) => {
                  let error = caught;
                  if (produced) {
                     // A write the load made before the deadline refused it is
                     // not undone by the release, so the timeout says it stays.
                     const retained =
                        error instanceof PackageLoadTimeoutError &&
                        error.retained === undefined &&
                        error.rolledBack === undefined
                           ? this.hooks.retainedOnRefusal?.(
                                packageName,
                                versionId,
                                produced.value,
                             )
                           : undefined;
                     this.hooks.release(packageName, versionId, produced.value);
                     if (retained !== undefined) {
                        const timeout = error as PackageLoadTimeoutError;
                        error = new PackageLoadTimeoutError(
                           timeout.packageName,
                           timeout.phase,
                           timeout.setting,
                           timeout.limitMs,
                           retained,
                        );
                     }
                  }
                  // Only a load still current speaks for the version: an evict
                  // overtook any other, and says why itself.
                  if (
                     (this.generations.get(k) ?? 0) === generation &&
                     (this.hooks.isVersionFault?.(error) ?? true)
                  ) {
                     this.move(packageName, versionId, {
                        type: "loadFaulted",
                        generation,
                        error,
                     });
                  } else {
                     this.move(packageName, versionId, {
                        type: "loadAborted",
                        generation,
                     });
                  }
                  throw error;
               });
               if ((this.generations.get(k) ?? 0) !== generation) {
                  this.hooks.release(packageName, versionId, value);
                  this.move(packageName, versionId, {
                     type: "loadAborted",
                     generation,
                  });
                  throw new VersionEvictedDuringLoadError(
                     packageName,
                     versionId,
                  );
               }
               this.setLoaded(packageName, versionId, value);
               this.move(packageName, versionId, {
                  type: "loaded",
                  generation,
               });
               this.lastUsed.set(k, this.now());
               this.hooks.loaded?.(packageName, versionId, value);
               return value;
            } finally {
               // Only its own entry: an evict may already have let a newer load
               // take the slot.
               if (this.loading.get(k) === entry.load) this.loading.delete(k);
            }
         }),
      );
      this.loading.set(k, entry.load);
      // Settled here whatever the waiters do, so a waiter that stops waiting
      // leaves no unhandled rejection behind.
      entry.load.catch(() => undefined);
      return this.waitFor(entry.load);
   }

   /** `load`, unless the caller's package load is cancelled first. */
   private waitFor(load: Promise<T>): Promise<T> {
      return waitUnlessAborted("waiting for the version to load", load, () => {
         // Another caller's: the load keeps its result.
      });
   }

   /**
    * Cache a version compiled elsewhere (by its publish). A version already
    * cached keeps its copy, and the newcomer is released.
    */
   put(packageName: string, versionId: string, value: T): void {
      const k = key(packageName, versionId);
      if (this.loaded.has(k)) {
         this.hooks.release(packageName, versionId, value);
         return;
      }
      this.setLoaded(packageName, versionId, value);
      this.move(packageName, versionId, { type: "placed" });
      this.lastUsed.set(k, this.now());
   }

   /**
    * Take a version out of the cache and release it. A load in flight for it
    * releases its result instead of caching it. `cause`, when the version
    * leaves for a reason `/status` reports (memory pressure, a failed
    * rebind), is kept as why it is not loaded.
    */
   evict(packageName: string, versionId: string, cause?: UnloadCause): void {
      const k = key(packageName, versionId);
      this.generations.set(k, (this.generations.get(k) ?? 0) + 1);
      // A read after the evict starts a fresh load rather than joining the
      // overtaken one, which can only fail.
      this.loading.delete(k);
      const value = this.loaded.get(k);
      if (value === undefined) return;
      this.move(packageName, versionId, { type: "evicted", cause });
      this.deleteLoaded(packageName, versionId);
      this.lastUsed.delete(k);
      this.hooks.release(packageName, versionId, value);
   }

   /**
    * Take a version out of the cache without releasing it: the next read
    * loads it afresh, while whoever still holds this copy (a build of it)
    * goes on using it. The caller releases what this returns. A load in
    * flight for it is overtaken, as by an evict.
    */
   detach(
      packageName: string,
      versionId: string,
      cause?: UnloadCause,
   ): T | undefined {
      const k = key(packageName, versionId);
      this.generations.set(k, (this.generations.get(k) ?? 0) + 1);
      this.loading.delete(k);
      const value = this.loaded.get(k);
      if (value !== undefined) {
         this.move(packageName, versionId, { type: "detached", cause });
      }
      this.deleteLoaded(packageName, versionId);
      this.lastUsed.delete(k);
      return value;
   }

   /** The version's generation: bumped by every evict, detach and replace. */
   generationOf(packageName: string, versionId: string): number {
      return this.generations.get(key(packageName, versionId)) ?? 0;
   }

   /**
    * Serve `value`, loaded off the cache, in place of the copy cached now,
    * unless an evict, a detach or another replace overtook `generation`
    * (read before `value` began loading): then nothing changes and this
    * answers undefined, and the caller releases `value`. Otherwise answers
    * the copy it replaced, which the caller releases. A load in flight is
    * overtaken, as by an evict.
    */
   replaceIfGeneration(
      packageName: string,
      versionId: string,
      value: T,
      generation: number,
   ): { previous: T | undefined } | undefined {
      const k = key(packageName, versionId);
      if ((this.generations.get(k) ?? 0) !== generation) return undefined;
      this.generations.set(k, generation + 1);
      this.loading.delete(k);
      const previous = this.loaded.get(k);
      this.setLoaded(packageName, versionId, value);
      this.move(packageName, versionId, { type: "replaced" });
      this.lastUsed.set(k, this.now());
      return { previous };
   }

   /** Evict every version of every package, loaded or loading. */
   evictAll(): void {
      const keys = new Set([...this.loaded.keys(), ...this.loading.keys()]);
      for (const k of keys) {
         const at = k.indexOf("@");
         this.evict(k.slice(0, at), k.slice(at + 1));
      }
   }

   /**
    * Why a version this cache does not hold is not loaded, when known;
    * undefined while it is loaded, or when nothing explains it (never
    * asked for since the server started).
    */
   notLoadedCause(
      packageName: string,
      versionId: string,
   ): NotLoadedCause | undefined {
      const k = key(packageName, versionId);
      if (this.loaded.has(k)) return undefined;
      const slot = this.hooks.slot
         ? this.hooks.peekSlot?.(packageName, versionId)
         : this.ownSlots.get(k);
      return slot?.notLoadedCause;
   }

   /** Forget why a version is not loaded: it was deleted. */
   forgetNotLoaded(packageName: string, versionId: string): void {
      this.move(packageName, versionId, { type: "forgetNotLoaded" });
   }

   /**
    * Put back why a version not held is not loaded, as read before a change
    * that was rolled back (undefined: nothing explains it). A version held
    * now keeps none. An unload since (memory pressure, a failed rebind) is
    * kept: it happened beside the change, and says why itself.
    */
   restoreNotLoaded(
      packageName: string,
      versionId: string,
      cause: NotLoadedCause | undefined,
   ): void {
      this.move(packageName, versionId, {
         type: "restoreNotLoaded",
         prior: cause ?? null,
      });
   }

   /** Evict every version of a package, loaded or loading. */
   evictPackage(packageName: string): void {
      const prefix = `${packageName}@`;
      const slots = this.hooks.slotsOf
         ? this.hooks.slotsOf(packageName)
         : [...this.ownSlots]
              .filter(([k]) => k.startsWith(prefix))
              .map(([, slot]) => slot);
      for (const slot of slots) slot.apply({ type: "forgetNotLoaded" });
      const keys = new Set([...this.loaded.keys(), ...this.loading.keys()]);
      for (const k of keys) {
         if (k.startsWith(prefix))
            this.evict(packageName, k.slice(prefix.length));
      }
   }

   /** The versions of one package loaded now. */
   loadedVersionsOf(packageName: string): string[] {
      const versions = this.loadedByPackage.get(packageName);
      return versions ? [...versions] : [];
   }

   /** The one way into {@link loaded}: keeps {@link loadedByPackage} in step. */
   private setLoaded(packageName: string, versionId: string, value: T): void {
      this.loaded.set(key(packageName, versionId), value);
      let versions = this.loadedByPackage.get(packageName);
      if (!versions) {
         versions = new Set();
         this.loadedByPackage.set(packageName, versions);
      }
      versions.add(versionId);
      this.hooks.entered?.(value);
   }

   /** The one way out of {@link loaded}: keeps {@link loadedByPackage} in step. */
   private deleteLoaded(packageName: string, versionId: string): void {
      this.loaded.delete(key(packageName, versionId));
      const versions = this.loadedByPackage.get(packageName);
      if (!versions) return;
      versions.delete(versionId);
      if (versions.size === 0) this.loadedByPackage.delete(packageName);
   }

   /**
    * The versions loaded now with when each was last served from the cache
    * (or cached), least recently used first.
    */
   leastRecentlyUsed(): {
      packageName: string;
      versionId: string;
      loaded: T;
      lastUsedAt: number;
   }[] {
      return this.entries()
         .map(([packageName, versionId, loaded]) => ({
            packageName,
            versionId,
            loaded,
            lastUsedAt: this.lastUsed.get(key(packageName, versionId)) ?? 0,
         }))
         .sort((a, b) => a.lastUsedAt - b.lastUsedAt);
   }

   /** The versions loaded now, as `[packageName, versionId, loaded]`. */
   entries(): [string, string, T][] {
      return [...this.loaded].map(([k, value]) => {
         const at = k.indexOf("@");
         return [k.slice(0, at), k.slice(at + 1), value];
      });
   }
}

/** Package names cannot contain `@`, so the first one splits the key. */
function key(packageName: string, versionId: string): string {
   return `${packageName}@${versionId}`;
}

/** `fn`, started from `locks.detach`, as a promise of its outcome. */
function detached<T>(fn: () => Promise<T>): Promise<T> {
   return new Promise<T>((resolve, reject) => {
      locks.detach(() => fn().then(resolve, reject));
   });
}
