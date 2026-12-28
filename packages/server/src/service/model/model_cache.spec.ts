// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   beforeEach,
   describe,
   expect,
   it,
   setSystemTime,
   spyOn,
} from "bun:test";
import { logger } from "../../logger";
import { resetInstrumentsForTesting } from "../../telemetry";
import { startMetricsHarness } from "../../test_helpers/metrics_harness";
import { installSettings } from "../../test_helpers/settings_env";
import { type Kept, ModelCache, serverModelCache } from "./model_cache";

/** A promise with its `resolve` and `reject` in reach. */
function deferred<T>() {
   let resolve: (value: T) => void = () => {};
   let reject: (error: Error) => void = () => {};
   const promise = new Promise<T>((yes, no) => {
      resolve = yes;
      reject = no;
   });
   return { promise, resolve, reject };
}

describe("the cache of what versions share in memory", () => {
   let reads: string[] = [];
   beforeEach(() => {
      reads = [];
   });

   const cacheOf = (maxBytes: number) => new ModelCache({ maxBytes });
   /** A value of `bytes`, which notes that it was read. */
   const kept = (key: string, bytes = 1): Kept<{ key: string }> => ({
      key,
      read: async () => {
         reads.push(key);
         return { value: { key }, bytes };
      },
   });
   const use = async (cache: ModelCache, ...keys: string[]) => {
      for (const key of keys) await cache.use([kept(key)], () => {});
   };
   /** Use `one` until the returned function is called. */
   const hold = async (cache: ModelCache, ...all: Kept<{ key: string }>[]) => {
      const started = deferred<void>();
      const end = deferred<void>();
      const using = cache.use(all, () => {
         started.resolve();
         return end.promise;
      });
      await started.promise;
      return () => {
         end.resolve();
         return using;
      };
   };
   /** Those of `keys` that were in memory. It uses each, so ask last or on purpose. */
   const inMemory = async (cache: ModelCache, ...keys: string[]) => {
      reads = [];
      await use(cache, ...keys);
      return keys.filter((key) => !reads.includes(key));
   };
   /** Whether nothing holds on to what is in `cache`: all of it can leave. */
   const canAllLeave = async (cache: ModelCache) => {
      await cache.use([kept("last", 1_000)], () => {});
      return cache.size.values === 0;
   };

   it("reads a value once, and hands out the same object", async () => {
      const cache = cacheOf(2);
      const [first, again] = await cache.use(
         [kept("a"), kept("a")],
         (values) => values,
      );
      expect(again).toBe(first!);
      expect(await cache.use([kept("a")], ([value]) => value)).toBe(first);
      expect(reads).toEqual(["a"]);
   });

   it("hands out several in the order asked, whichever is read first", async () => {
      const cache = cacheOf(2);
      const slow = deferred<{ value: string; bytes: number }>();
      const both = cache.use(
         [
            { key: "slow", read: () => slow.promise },
            { key: "fast", read: async () => ({ value: "fast", bytes: 1 }) },
         ],
         (values) => values,
      );
      await Bun.sleep(0);
      slow.resolve({ value: "slow", bytes: 1 });
      expect(await both).toEqual(["slow", "fast"]);
   });

   it("lets the one used longest ago leave first, and no more than it must", async () => {
      const cache = cacheOf(3);
      await use(cache, "a", "b", "c");
      await use(cache, "a");
      await use(cache, "d");
      expect(cache.size.values).toBe(3);
      expect(await inMemory(cache, "a", "c", "d")).toEqual(["a", "c", "d"]);
   });

   it("keeps nothing between uses when its limit is 0", async () => {
      const cache = cacheOf(0);
      await use(cache, "a", "a");
      expect(reads).toEqual(["a", "a"]);
      expect(cache.size).toEqual({ values: 0, bytes: 0, maxBytes: 0 });
   });

   it("drops what nothing uses when told to, and reads it again at its next use", async () => {
      const cache = cacheOf(3);
      const end = await hold(cache, kept("a"));
      await use(cache, "b", "c");
      const { values, bytes } = cache.dropIdle();
      expect(values).toBe(2);
      expect(bytes).toBeGreaterThan(0);
      expect(cache.size.values).toBe(1);
      expect(cache.dropIdle()).toEqual({ values: 0, bytes: 0 });
      expect(await inMemory(cache, "a", "b")).toEqual(["a"]);
      await end();
      expect(cache.dropIdle().values).toBe(2);
      expect(cache.size).toMatchObject({ values: 0, bytes: 0 });
   });

   it("keeps one in use, until its last use ends", async () => {
      const cache = cacheOf(1);
      const end = await hold(cache, kept("a"));
      const endAgain = await hold(cache, kept("a"));
      // The others leave, though "a" was used longest ago.
      await use(cache, "b");
      expect(cache.size.values).toBe(1);
      await end();
      await use(cache, "c");
      expect(reads).toEqual(["a", "b", "c"]);
      expect(cache.size.values).toBe(1);
      await endAgain();
      expect(await inMemory(cache, "a")).toEqual(["a"]);
      await use(cache, "d");
      expect(await inMemory(cache, "a")).toEqual([]);
   });

   it("states its real size beside the limit while more are in use than fit", async () => {
      const cache = cacheOf(3);
      const keys = Array.from({ length: 10 }, (_, i) => `m${i}`);
      const end = await hold(cache, ...keys.map((key) => kept(key)));
      await use(cache, ...keys);
      expect(cache.size).toEqual({ values: 10, bytes: 10, maxBytes: 3 });
      await end();
      expect(cache.size.bytes).toBe(3);
      expect(await inMemory(cache, "m7", "m8", "m9")).toEqual([
         "m7",
         "m8",
         "m9",
      ]);
   });

   it("serves one larger than the limit, which leaves once it is idle", async () => {
      const cache = cacheOf(1);
      const value = await cache.use([kept("large", 5)], ([v]) => v);
      expect(value).toEqual({ key: "large" });
      expect(cache.size).toMatchObject({ values: 0, bytes: 0 });
   });

   it("reads once for all who ask meanwhile, and none of them loses it", async () => {
      const read = deferred<{ value: string; bytes: number }>();
      let started = 0;
      const model: Kept<string> = {
         key: "a",
         read: () => {
            started++;
            return read.promise;
         },
      };
      const cache = cacheOf(0);
      const asks = [1, 2].map(() => cache.use([model], ([value]) => value));
      expect(cache.size).toMatchObject({ values: 1, bytes: 0 });
      read.resolve({ value: "model", bytes: 1 });
      expect(await Promise.all(asks)).toEqual(["model", "model"]);
      expect(started).toBe(1);
   });

   it("counts what is made from its own values, under the same limit", async () => {
      const cache = cacheOf(6);
      const search: Kept<string> = {
         key: "search",
         read: () =>
            cache.use([kept("a"), kept("b")], (models) => ({
               value: models.map(({ key }) => key).join(),
               bytes: 4,
            })),
      };
      expect(await cache.use([search], ([value]) => value)).toBe("a,b");
      expect(cache.size).toMatchObject({ values: 3, bytes: 6 });
      await cache.use([kept("c", 2)], () => {});
      expect(cache.size).toMatchObject({ values: 2, bytes: 6 });
      expect(await inMemory(cache, "c")).toEqual(["c"]);
   });

   describe("lets its values go", () => {
      it("when the run fails", async () => {
         const cache = cacheOf(0);
         const failing = cache.use([kept("a")], () => {
            throw new Error("the query failed");
         });
         await expect(failing).rejects.toThrow("the query failed");
         expect(await canAllLeave(cache)).toBe(true);
      });

      it("when a caller leaves while they are read, at once for it and later for them", async () => {
         const cache = cacheOf(1);
         const read = deferred<{ value: string; bytes: number }>();
         const query = new AbortController();
         let ran = false;
         const asking = cache.use(
            [{ key: "slow", read: () => read.promise }],
            () => (ran = true),
            query.signal,
         );
         query.abort(new Error("cancelled"));
         await expect(asking).rejects.toThrow("cancelled");
         read.resolve({ value: "model", bytes: 1 });
         await Bun.sleep(0);
         // Read all the same, for the next caller.
         expect(cache.size).toMatchObject({ values: 1, bytes: 1 });
         expect(ran).toBe(false);
         expect(await canAllLeave(cache)).toBe(true);
      });

      it("when one caller of two leaves, and the other still gets them", async () => {
         const cache = cacheOf(0);
         const read = deferred<{ value: string; bytes: number }>();
         const slow = { key: "slow", read: () => read.promise };
         const query = new AbortController();
         const leaving = cache.use([slow], () => {}, query.signal);
         const staying = cache.use([slow], ([value]) => value);
         query.abort(new Error("cancelled"));
         await expect(leaving).rejects.toThrow("cancelled");
         read.resolve({ value: "model", bytes: 1 });
         expect(await staying).toBe("model");
         expect(await canAllLeave(cache)).toBe(true);
      });

      it("when one of several cannot be read", async () => {
         const cache = cacheOf(2);
         const late = deferred<{ value: { key: string }; bytes: number }>();
         const asking = cache.use(
            [
               kept("a"),
               { key: "broken", read: () => Promise.reject(new Error("bad")) },
               { key: "late", read: () => late.promise },
            ],
            () => {},
         );
         await expect(asking).rejects.toThrow("bad");
         late.resolve({ value: { key: "late" }, bytes: 1 });
         await Bun.sleep(0);
         expect(cache.size).toMatchObject({ values: 2, bytes: 2 });
         expect(await canAllLeave(cache)).toBe(true);
      });

      it("and reads nothing for a caller that had already left", async () => {
         const cache = cacheOf(1);
         const asking = cache.use(
            [kept("a")],
            () => {},
            AbortSignal.abort(new Error("cancelled")),
         );
         await expect(asking).rejects.toThrow("cancelled");
         expect(reads).toEqual([]);
         expect(cache.size.values).toBe(0);
      });
   });

   for (const [how, fail] of Object.entries({
      rejects: () => Promise.reject(new Error("unreadable")),
      "throws at once": () => {
         throw new Error("unreadable");
      },
   })) {
      it(`fails everyone who waits for a read that ${how}, and reads again for the next`, async () => {
         let attempts = 0;
         const cache = cacheOf(1);
         const model: Kept<string> = {
            key: "a",
            read: () =>
               ++attempts === 1
                  ? fail()
                  : Promise.resolve({ value: "model", bytes: 1 }),
         };
         const asks = await Promise.allSettled(
            [1, 2].map(() => cache.use([model], () => {})),
         );
         expect(asks.map(({ status }) => status)).toEqual([
            "rejected",
            "rejected",
         ]);
         expect(cache.size).toMatchObject({ values: 0, bytes: 0 });
         expect(await cache.use([model], ([value]) => value)).toBe("model");
         expect(attempts).toBe(2);
      });
   }

   it("counts what a value grows by, and lets others leave for it", async () => {
      const cache = cacheOf(10);
      await use(cache, "a");
      let grew = (_bytes: number) => {};
      const growing = {
         key: "b",
         read: async (report: typeof grew) => {
            grew = report;
            return { value: { key: "b" }, bytes: 4 };
         },
      };
      await cache.use([growing], () => grew(6));
      expect(cache.size).toEqual({ values: 1, bytes: 10, maxBytes: 10 });

      await use(cache, "c");
      expect(cache.size.bytes).toBe(1);
      // It has left, so what it does now counts for nothing.
      grew(100);
      expect(cache.size.bytes).toBe(1);
   });

   describe("warns that its limit is too small", () => {
      /** How often it warns while `keys` are used in turn, `everyMs` apart, `times` over. */
      const warnings = async (
         maxBytes: number,
         keys: string[],
         { everyMs = 100, times = 10 } = {},
      ) => {
         const cache = cacheOf(maxBytes);
         const warn = spyOn(logger, "warn").mockImplementation(() => logger);
         let now = Date.UTC(2030, 0, 1);
         try {
            for (let i = 0; i < times; i++) {
               for (const key of keys) {
                  setSystemTime((now += everyMs));
                  await use(cache, key);
               }
            }
            return warn.mock.calls.map(([message]) => String(message));
         } finally {
            warn.mockRestore();
            setSystemTime();
         }
      };

      it("once, when values that are still needed keep leaving", async () => {
         const [first, ...others] = await warnings(2, ["a", "b", "c"]);
         expect(first).toContain(
            "PUBLISHER_PACKAGE_LOAD_MODEL_CACHE_MAX_BYTES",
         );
         expect(others).toEqual([]);
      });

      it("again after five minutes, while it goes on", async () => {
         const sixMinutes = { everyMs: 1_000, times: 120 };
         expect(await warnings(2, ["a", "b", "c"], sixMinutes)).toHaveLength(2);
      });

      it("not when all fit, a few are read again, they are needed rarely, or nothing is to stay", async () => {
         expect(await warnings(3, ["a", "b", "c"])).toEqual([]);
         expect(await warnings(2, ["a", "b", "c"], { times: 4 })).toEqual([]);
         expect(
            await warnings(2, ["a", "b", "c"], { everyMs: 30_000 }),
         ).toEqual([]);
         expect(await warnings(0, ["a", "b", "c"])).toEqual([]);
      });
   });

   it("says in the metrics what it holds, its limit, and where a use found its value", async () => {
      const harness = await startMetricsHarness();
      resetInstrumentsForTesting();
      const settings = installSettings({
         env: { PUBLISHER_MEMORY_MAX_BYTES: String(2 * 2 ** 30) },
      });
      try {
         const cache = serverModelCache();
         await use(cache, "a", "a", "b");
         const gauge = (name: string) =>
            harness.collectGauge(`publisher_model_cache_${name}`);
         expect(await gauge("bytes")).toBe(2);
         expect(await gauge("entries")).toBe(2);
         expect(await gauge("max_bytes")).toBe(512 * 2 ** 20);
         const reads = (from: string) =>
            harness.collectCounter("publisher_model_cache_reads_total", {
               from,
            });
         expect([await reads("disk"), await reads("memory")]).toEqual([2, 1]);
      } finally {
         settings.restore();
         await harness.shutdown();
         resetInstrumentsForTesting();
      }
   });
});
