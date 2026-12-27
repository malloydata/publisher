// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { VersionCache, VersionEvictedDuringLoadError } from "./version_cache";

interface Loaded {
   id: string;
}

/** A cache whose loads wait until released, recording loads and releases. */
function harness() {
   const loads: string[] = [];
   const released: string[] = [];
   const gates = new Map<
      string,
      { open: () => void; fail: (e: Error) => void }
   >();
   const cache = new VersionCache<Loaded>({
      load: (pkg, v) => {
         const id = `${pkg}@${v}`;
         loads.push(id);
         return new Promise<Loaded>((resolve, reject) => {
            gates.set(id, {
               open: () => resolve({ id }),
               fail: reject,
            });
         });
      },
      release: (_pkg, _v, loaded) => released.push(loaded.id),
   });
   const open = async (id: string) => {
      // Let the load register its gate before opening it.
      for (let i = 0; i < 10 && !gates.has(id); i++) await Promise.resolve();
      gates.get(id)!.open();
      gates.delete(id);
   };
   const fail = async (id: string, error: Error) => {
      for (let i = 0; i < 10 && !gates.has(id); i++) await Promise.resolve();
      gates.get(id)!.fail(error);
      gates.delete(id);
   };
   return { cache, loads, released, open, fail };
}

describe("VersionCache", () => {
   it("shares one load between concurrent reads of a version", async () => {
      const { cache, loads, open } = harness();
      const reads = [cache.get("p", "1.0.0"), cache.get("p", "1.0.0")];
      await open("p@1.0.0");
      const [a, b] = await Promise.all(reads);
      expect(a).toBe(b);
      expect(loads).toEqual(["p@1.0.0"]);
      expect(await cache.get("p", "1.0.0")).toBe(a);
      expect(loads).toEqual(["p@1.0.0"]);
   });

   it("loads a version again once its copy may not answer any more", async () => {
      const released: Loaded[] = [];
      let current = 0;
      const cache = new VersionCache<Loaded>({
         load: async () => ({ id: String(++current) }),
         release: (_pkg, _v, loaded) => void released.push(loaded),
         isCurrent: (_pkg, _v, { id }) => id === String(current),
      });
      const first = await cache.get("p", "1.0.0");
      expect(await cache.get("p", "1.0.0")).toBe(first);
      current++;
      expect(await cache.get("p", "1.0.0")).toEqual({ id: "3" });
      expect(released).toEqual([first]);
   });

   it("loads different versions in parallel, each served on its own", async () => {
      const { cache, loads, open } = harness();
      const one = cache.get("p", "1.0.0");
      const two = cache.get("p", "2.0.0");
      await Promise.resolve();
      expect(loads).toEqual(["p@1.0.0", "p@2.0.0"]);
      await open("p@2.0.0");
      expect((await two).id).toBe("p@2.0.0");
      expect(cache.isLoaded("p", "1.0.0")).toBe(false);
      await open("p@1.0.0");
      expect((await one).id).toBe("p@1.0.0");
      expect(
         cache
            .entries()
            .map(([pkg, v]) => `${pkg}@${v}`)
            .sort(),
      ).toEqual(["p@1.0.0", "p@2.0.0"]);
   });

   it("does not cache a failed load, so the next read tries again", async () => {
      const { cache, loads, fail, open } = harness();
      const first = cache.get("p", "1.0.0");
      await fail("p@1.0.0", new Error("compile failed"));
      await expect(first).rejects.toThrow("compile failed");
      const second = cache.get("p", "1.0.0");
      await open("p@1.0.0");
      expect((await second).id).toBe("p@1.0.0");
      expect(loads).toEqual(["p@1.0.0", "p@1.0.0"]);
   });

   it("evict releases a loaded version and the next read loads it again", async () => {
      const { cache, released, open } = harness();
      const first = cache.get("p", "1.0.0");
      await open("p@1.0.0");
      await first;
      cache.evict("p", "1.0.0");
      expect(released).toEqual(["p@1.0.0"]);
      expect(cache.peek("p", "1.0.0")).toBeUndefined();
      cache.evict("p", "1.0.0");
      expect(released).toEqual(["p@1.0.0"]);
   });

   it("a load that finishes after an evict is released, never served", async () => {
      const { cache, released, open } = harness();
      const inFlight = cache.get("p", "1.0.0");
      cache.evict("p", "1.0.0");
      await open("p@1.0.0");
      await expect(inFlight).rejects.toBeInstanceOf(
         VersionEvictedDuringLoadError,
      );
      expect(released).toEqual(["p@1.0.0"]);
      expect(cache.isLoaded("p", "1.0.0")).toBe(false);
   });

   it("evictPackage takes every version of one package, loaded or loading", async () => {
      const { cache, released, open } = harness();
      const a = cache.get("p", "1.0.0");
      await open("p@1.0.0");
      await a;
      const other = cache.get("q", "1.0.0");
      await open("q@1.0.0");
      await other;
      const loading = cache.get("p", "2.0.0");

      cache.evictPackage("p");
      await open("p@2.0.0");
      await expect(loading).rejects.toBeInstanceOf(
         VersionEvictedDuringLoadError,
      );
      expect(released.sort()).toEqual(["p@1.0.0", "p@2.0.0"]);
      expect(cache.isLoaded("q", "1.0.0")).toBe(true);
   });

   it("a read after an evict starts its own load instead of joining the overtaken one", async () => {
      // Archive then unarchive while the first load is still running: the
      // next read must load afresh and succeed, not inherit the stale failure.
      const loads: string[] = [];
      const pending: ((value: Loaded) => void)[] = [];
      const released: string[] = [];
      const cache = new VersionCache<Loaded>({
         load: (pkg, v) => {
            loads.push(`${pkg}@${v}`);
            return new Promise<Loaded>((resolve) => pending.push(resolve));
         },
         release: (_pkg, _v, loaded) => released.push(loaded.id),
      });
      const overtaken = cache.get("p", "1.0.0");
      await Promise.resolve();
      cache.evict("p", "1.0.0");
      const fresh = cache.get("p", "1.0.0");
      await Promise.resolve();
      expect(loads).toEqual(["p@1.0.0", "p@1.0.0"]);

      // The old load finishes first and must not clear the new one's slot.
      pending[0]({ id: "old" });
      await expect(overtaken).rejects.toBeInstanceOf(
         VersionEvictedDuringLoadError,
      );
      expect(released).toEqual(["old"]);
      const joined = cache.get("p", "1.0.0");
      expect(loads).toHaveLength(2);

      pending[1]({ id: "new" });
      expect((await fresh).id).toBe("new");
      expect((await joined).id).toBe("new");
      expect(cache.peek("p", "1.0.0")?.id).toBe("new");
   });

   it("does not keep a load that throws before it awaits anything", async () => {
      let calls = 0;
      const cache = new VersionCache<Loaded>({
         load: (pkg, v) => {
            calls += 1;
            if (calls === 1) throw new Error("synchronous failure");
            return Promise.resolve({ id: `${pkg}@${v}` });
         },
         release: () => {},
      });
      await expect(cache.get("p", "1.0.0")).rejects.toThrow(
         "synchronous failure",
      );
      expect((await cache.get("p", "1.0.0")).id).toBe("p@1.0.0");
   });
});

describe("VersionCache.leastRecentlyUsed", () => {
   function clocked() {
      let now = 100;
      const released: string[] = [];
      const cache = new VersionCache<Loaded>(
         {
            load: async (pkg, v) => ({ id: `${pkg}@${v}` }),
            release: (_pkg, _v, loaded) => released.push(loaded.id),
         },
         () => now,
      );
      return { cache, released, at: (t: number) => (now = t) };
   }

   it("orders the loaded versions by when each was last served", async () => {
      const { cache, at } = clocked();
      at(1);
      await cache.get("a", "1.0.0");
      at(2);
      await cache.get("b", "1.0.0");
      at(3);
      cache.put("c", "1.0.0", { id: "c@1.0.0" });
      // Serving `a` again makes it the most recently used.
      at(4);
      await cache.get("a", "1.0.0");
      expect(
         cache.leastRecentlyUsed().map((e) => [e.packageName, e.lastUsedAt]),
      ).toEqual([
         ["b", 2],
         ["c", 3],
         ["a", 4],
      ]);
   });

   it("forgets an evicted or detached version", async () => {
      const { cache, released } = clocked();
      await cache.get("a", "1.0.0");
      await cache.get("b", "1.0.0");
      cache.evict("a", "1.0.0");
      cache.detach("b", "1.0.0");
      expect(cache.leastRecentlyUsed()).toEqual([]);
      expect(released).toEqual(["a@1.0.0"]);
   });

   it("does not count a peek as a use", async () => {
      const { cache, at } = clocked();
      at(1);
      await cache.get("a", "1.0.0");
      at(9);
      cache.peek("a", "1.0.0");
      expect(cache.leastRecentlyUsed()[0].lastUsedAt).toBe(1);
   });
});

describe("VersionCache.notLoadedCause", () => {
   it("keeps why a version is not loaded until it next loads", async () => {
      const { cache, open, fail } = harness();
      expect(cache.notLoadedCause("p", "1.0.0")).toBeUndefined();
      const failing = cache.get("p", "1.0.0");
      await fail("p@1.0.0", new Error("model does not compile"));
      await expect(failing).rejects.toThrow("model does not compile");
      expect(cache.notLoadedCause("p", "1.0.0")).toMatchObject({
         kind: "load_failed",
      });
      const loading = cache.get("p", "1.0.0");
      await open("p@1.0.0");
      await loading;
      expect(cache.notLoadedCause("p", "1.0.0")).toBeUndefined();
      cache.evict("p", "1.0.0", { kind: "memory_unloaded" });
      expect(cache.notLoadedCause("p", "1.0.0")).toEqual({
         kind: "memory_unloaded",
      });
      // A plain evict of a version not loaded leaves the cause.
      cache.evict("p", "1.0.0");
      expect(cache.notLoadedCause("p", "1.0.0")?.kind).toBe("memory_unloaded");
      cache.evictPackage("p");
      expect(cache.notLoadedCause("p", "1.0.0")).toBeUndefined();
   });

   it("records no failure the version is not at fault for, nor one an evict overtook", async () => {
      let gate!: { reject: (e: Error) => void };
      const cache = new VersionCache<Loaded>({
         load: () =>
            new Promise<Loaded>((_resolve, reject) => {
               gate = { reject };
            }),
         release: () => {},
         isVersionFault: (error) =>
            !(error instanceof Error && error.message === "busy"),
      });
      const refused = cache.get("p", "1.0.0");
      await Promise.resolve();
      await Promise.resolve();
      gate.reject(new Error("busy"));
      await expect(refused).rejects.toThrow("busy");
      expect(cache.notLoadedCause("p", "1.0.0")).toBeUndefined();

      const overtaken = cache.get("p", "1.0.0");
      await Promise.resolve();
      await Promise.resolve();
      cache.evict("p", "1.0.0");
      gate.reject(new Error("files gone"));
      await expect(overtaken).rejects.toThrow("files gone");
      expect(cache.notLoadedCause("p", "1.0.0")).toBeUndefined();
   });

   it("keeps a load made beside one in flight that failed, when the one in flight ends without speaking", async () => {
      let gate!: { resolve: (l: Loaded) => void; reject: (e: Error) => void };
      const cache = new VersionCache<Loaded>({
         load: () =>
            new Promise<Loaded>((resolve, reject) => {
               gate = { resolve, reject };
            }),
         release: () => {},
         isVersionFault: (error) =>
            !(error instanceof Error && error.message === "busy"),
      });
      const generation = cache.generationOf("p", "1.0.0");
      const inFlight = cache.get("p", "1.0.0");
      await Promise.resolve();
      await Promise.resolve();
      cache.noteLoadFailed(
         "p",
         "1.0.0",
         new Error("model does not compile"),
         generation,
      );
      // Reported while the load runs.
      expect(cache.notLoadedCause("p", "1.0.0")).toMatchObject({
         kind: "load_failed",
      });
      gate.reject(new Error("busy"));
      await expect(inFlight).rejects.toThrow("busy");
      const cause = cache.notLoadedCause("p", "1.0.0");
      expect(cause?.kind).toBe("load_failed");
      expect((cause as { error: Error } | undefined)?.error.message).toBe(
         "model does not compile",
      );

      // One that loads clears it.
      const next = cache.get("p", "1.0.0");
      await Promise.resolve();
      await Promise.resolve();
      cache.noteLoadFailed(
         "p",
         "1.0.0",
         new Error("model does not compile"),
         generation,
      );
      gate.resolve({ id: "p@1.0.0" });
      await next;
      expect(cache.notLoadedCause("p", "1.0.0")).toBeUndefined();
   });

   it("forgets the cause when a copy replaces it, as a load does", async () => {
      const { cache, fail } = harness();
      const failing = cache.get("p", "1.0.0");
      await fail("p@1.0.0", new Error("model does not compile"));
      await expect(failing).rejects.toThrow();
      cache.replaceIfGeneration(
         "p",
         "1.0.0",
         { id: "fresh" },
         cache.generationOf("p", "1.0.0"),
      );
      cache.evict("p", "1.0.0");
      expect(cache.notLoadedCause("p", "1.0.0")).toBeUndefined();
   });

   it("puts back the cause from before a rolled-back change, but keeps an unload made beside it", async () => {
      const { cache, open, fail } = harness();
      // The change's own load failed: put back nothing.
      const failing = cache.get("p", "1.0.0");
      await fail("p@1.0.0", new Error("model does not compile"));
      await expect(failing).rejects.toThrow();
      cache.restoreNotLoaded("p", "1.0.0", undefined);
      expect(cache.notLoadedCause("p", "1.0.0")).toBeUndefined();
      // The memory governor unloaded the copy while the change ran: kept.
      const loading = cache.get("p", "1.0.0");
      await open("p@1.0.0");
      await loading;
      cache.evict("p", "1.0.0", { kind: "memory_unloaded" });
      cache.restoreNotLoaded("p", "1.0.0", undefined);
      expect(cache.notLoadedCause("p", "1.0.0")?.kind).toBe("memory_unloaded");
   });
});

describe("VersionCache.loadedVersionsOf", () => {
   it("finds one package's loaded versions without scanning every loaded version", async () => {
      const { cache, open } = harness();
      cache.put("p", "1.0.0", { id: "p@1.0.0" });
      cache.put("p", "2.0.0", { id: "p@2.0.0" });
      cache.put("p-eu", "1.0.0", { id: "p-eu@1.0.0" });
      const loading = cache.get("q", "1.0.0");
      await open("q@1.0.0");
      await loading;

      // `/status` asks this once or twice per package: a scan of every
      // loaded version makes it O(packages x loaded versions).
      const loaded = (cache as unknown as { loaded: Map<string, unknown> })
         .loaded;
      const scan = () => {
         throw new Error("scanned every loaded version");
      };
      const keys = loaded.keys;
      const iterator = loaded[Symbol.iterator];
      const entries = loaded.entries;
      loaded.keys = scan;
      loaded[Symbol.iterator] = scan;
      loaded.entries = scan;
      try {
         expect(cache.loadedVersionsOf("p").sort()).toEqual(["1.0.0", "2.0.0"]);
         expect(cache.loadedVersionsOf("p-eu")).toEqual(["1.0.0"]);
         expect(cache.loadedVersionsOf("q")).toEqual(["1.0.0"]);
         expect(cache.loadedVersionsOf("absent")).toEqual([]);
      } finally {
         loaded.keys = keys;
         loaded[Symbol.iterator] = iterator;
         loaded.entries = entries;
      }
   });

   it("keeps the per-package index in step through evict, detach, replace and evictPackage", () => {
      const { cache } = harness();
      cache.put("p", "1.0.0", { id: "p@1.0.0" });
      cache.put("p", "2.0.0", { id: "p@2.0.0" });
      cache.put("r", "1.0.0", { id: "r@1.0.0" });

      cache.evict("p", "1.0.0");
      expect(cache.loadedVersionsOf("p")).toEqual(["2.0.0"]);

      expect(cache.detach("p", "2.0.0")?.id).toBe("p@2.0.0");
      expect(cache.loadedVersionsOf("p")).toEqual([]);

      const generation = cache.generationOf("p", "3.0.0");
      expect(
         cache.replaceIfGeneration("p", "3.0.0", { id: "p@3.0.0" }, generation),
      ).toEqual({ previous: undefined });
      expect(cache.loadedVersionsOf("p")).toEqual(["3.0.0"]);
      // A replace over a version already loaded leaves one entry for it.
      expect(
         cache.replaceIfGeneration(
            "p",
            "3.0.0",
            { id: "p@3.0.0b" },
            cache.generationOf("p", "3.0.0"),
         )?.previous?.id,
      ).toBe("p@3.0.0");
      expect(cache.loadedVersionsOf("p")).toEqual(["3.0.0"]);

      cache.evictPackage("p");
      expect(cache.loadedVersionsOf("p")).toEqual([]);
      expect(cache.loadedVersionsOf("r")).toEqual(["1.0.0"]);
      expect(cache.isLoaded("r", "1.0.0")).toBe(true);
   });
});
