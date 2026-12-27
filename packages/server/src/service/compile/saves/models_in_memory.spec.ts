// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { sha256Hex } from "../../address/digest";
import { releaseDuckDBMemory } from "../../duckdb/duckdb_memory_release";
import { ModelCache } from "../../model/model_cache";
import {
   PackageMemoryGovernor,
   RELEASE_INTERVAL_MS,
} from "../../package/package_memory_governor";
import { ModelsInMemory, type SavedFile } from "./models_in_memory";
import { SaveStore } from "./save_store";

const KEY = sha256Hex("a model");
const OTHER = sha256Hex("another model");
const UNMADE = "The compiled model could not be made.";
const UNREAD = "The compiled model could not be read this time.";

describe("the saved models in memory", () => {
   let folder: string;
   let store: SaveStore;
   let cache: ModelCache;
   let models: ModelsInMemory;
   let made: string[];
   let lost: Error[];

   beforeEach(() => {
      folder = fs.mkdtempSync(path.join(os.tmpdir(), "models-in-memory-"));
      store = new SaveStore(folder);
      cache = new ModelCache({ maxBytes: 1 << 30 });
      models = new ModelsInMemory(store, cache);
      made = [];
      lost = [];
   });
   afterEach(() => fs.rmSync(folder, { recursive: true, force: true }));

   const file = (key: string): SavedFile => ({
      key,
      make: async () => {
         made.push(key);
         await store.put(key, { text: key });
      },
      lost: (error) => void lost.push(error),
   });
   const textOf = (key: string) =>
      models.use([file(key)], ([model]) => model!.saved.text);

   it("reads a save once for all who ask, and makes it when it is not there", async () => {
      const get = spyOn(store, "get");
      expect(await Promise.all([textOf(KEY), textOf(KEY)])).toEqual([KEY, KEY]);
      expect(await textOf(KEY)).toBe(KEY);
      expect(made).toEqual([KEY]);
      // Missing, still missing at its turn to be made, and then read.
      expect(get).toHaveBeenCalledTimes(3);
      expect(lost).toEqual([]);
   });

   it("does not keep a server short of memory refusing, and reads a dropped model from its save", async () => {
      await Promise.all([textOf(KEY), textOf(OTHER)]);
      const full = cache.size.bytes;
      const starts = Promise.withResolvers<void>();
      const ends = Promise.withResolvers<void>();
      const reading = models.use([file(OTHER)], async ([model]) => {
         starts.resolve();
         await ends.promise;
         return model!.saved.text;
      });
      await starts.promise;
      expect(made).toEqual([KEY, OTHER]);

      // A server whose memory is the models': idle ones alone put it over its mark.
      let clock = 0;
      const governor = new PackageMemoryGovernor(
         {
            maxMemoryBytes: full,
            highWaterFraction: 0.9,
            lowWaterFraction: 0.75,
            checkIntervalMs: 5_000,
            backpressureEnabled: true,
            stuckReadinessAfterMs: 1,
            stuckExitAfterMs: 0,
         },
         () => cache.size.bytes,
         { heapUsedSampler: () => cache.size.bytes, now: () => clock },
      );
      const refusesAfterAPass = async (
         dropIdleModels: () => { values: number; bytes: number },
      ) => {
         governor.setReleaser(
            async () =>
               void (await releaseDuckDBMemory({
                  dropIdleModels,
                  collectGarbage: () => {},
                  stopIdleLoadWorkers: async () => 0,
                  flush: async () => {},
                  squeezeTargets: () => [],
               })),
            () => clock,
         );
         for (let pass = 0; pass < 3; pass++) {
            clock += RELEASE_INTERVAL_MS;
            governor.tick();
            await governor.whenReleased();
         }
         governor.tick();
         return governor.isBackpressured();
      };
      // With the models left alone nothing else gives the memory back.
      expect(await refusesAfterAPass(() => ({ values: 0, bytes: 0 }))).toBe(
         true,
      );
      expect(await refusesAfterAPass(() => cache.dropIdle())).toBe(false);
      governor.stop();

      expect(cache.size.values).toBe(1);
      ends.resolve();
      expect(await reading).toBe(OTHER);
      const get = spyOn(store, "get");
      expect(await textOf(KEY)).toBe(KEY);
      expect(get).toHaveBeenCalledTimes(1);
      // Made once each, at the start: never again while serving.
      expect(made).toEqual([KEY, OTHER]);
   });

   it("counts the memory of a model as twice its save's text", async () => {
      const { rawBytes } = await store.put(KEY, { text: "x".repeat(1000) });
      await textOf(KEY);
      expect(cache.size.bytes).toBe(2 * rawBytes);
   });

   it("reads one save at a time, and goes on after one that fails", async () => {
      await store.put(OTHER, { text: OTHER });
      const inner = store.get.bind(store);
      const gate = Promise.withResolvers<void>();
      const started: string[] = [];
      spyOn(store, "get").mockImplementation(async (key) => {
         started.push(key);
         if (key === OTHER) return inner(key);
         await gate.promise;
         throw new Error("no");
      });
      const first = textOf(KEY).catch((error: Error) => error.message);
      const second = textOf(OTHER);
      await new Promise((resolve) => setTimeout(resolve, 20));
      expect(started).toEqual([KEY]);
      gate.resolve();
      expect(await second).toBe(OTHER);
      expect(await first).toBe(UNREAD);
   });

   it("tells every version that waits for a save that could not be made, and compiles once", async () => {
      const gate = Promise.withResolvers<void>();
      const told: string[] = [];
      const errors: Error[] = [];
      const of = (version: string): SavedFile => ({
         key: KEY,
         make: async () => {
            made.push(version);
            await gate.promise;
            throw new Error(`/srv/packages/${version}: the disk is full`);
         },
         lost: (error) => {
            told.push(version);
            errors.push(error);
         },
      });
      const ask = (version: string, signal?: AbortSignal) =>
         models.use([of(version)], () => {}, signal);
      const gone = new AbortController();
      const asked = Promise.allSettled([
         ask("sales"),
         ask("other"),
         ask("left", gone.signal),
      ]);
      gone.abort(new Error("the caller left"));
      gate.resolve();
      for (const result of await asked) {
         if (result.status === "rejected") errors.push(result.reason);
      }
      expect(made).toEqual(["sales"]);
      expect(told.sort()).toEqual(["left", "other", "sales"]);
      // The words name no package and no path: they reach callers of the others.
      const words = errors.map((error) => [error.message, error.cause]);
      expect(words.filter(([text]) => text !== "the caller left")).toEqual(
         Array(5).fill([UNMADE, undefined]),
      );
   });

   it("tells the version also when another caller began", async () => {
      const gate = Promise.withResolvers<void>();
      const began = Promise.withResolvers<void>();
      const ahead = models.makes.read(KEY, async () => {
         began.resolve();
         await gate.promise;
         throw new Error("full");
      });
      await began.promise;
      const asked = Promise.allSettled([ahead, textOf(KEY)]);
      // It has looked, and waits for the save, once another key's read is done.
      await textOf(OTHER);
      gate.resolve();
      await asked;
      expect(made).toEqual([OTHER]);
      expect(lost).toHaveLength(1);
   });

   it("does not tell it of a read that failed, which the next caller tries again", async () => {
      await store.put(KEY, { text: KEY });
      const busy = new Error("too many open files");
      const get = spyOn(store, "get").mockResolvedValue({
         found: false,
         reason: "unreadable",
         error: busy,
      });
      await expect(textOf(KEY)).rejects.toThrow(UNREAD);
      get.mockRestore();
      expect(await textOf(KEY)).toBe(KEY);
      expect({ made, lost }).toEqual({ made: [], lost: [] });
   });

   it("does not tell it when the save was made and only its read failed", async () => {
      const busy = new Error("too many open files");
      const inner = store.get.bind(store);
      const get = spyOn(store, "get").mockImplementation(async (key) =>
         made.length > 0
            ? { found: false, reason: "unreadable", error: busy }
            : inner(key),
      );
      await expect(textOf(KEY)).rejects.toThrow(UNREAD);
      get.mockRestore();
      expect(await textOf(KEY)).toBe(KEY);
      expect({ made, lost }).toEqual({ made: [KEY], lost: [] });
   });

   it("tells it of a save that was made and is not there", async () => {
      const nothing = { ...file(KEY), make: async () => {} };
      await expect(models.use([nothing], () => {})).rejects.toThrow(UNMADE);
      expect(lost).toHaveLength(1);
   });

   it("never serves a save that holds a failure", async () => {
      await store.put(KEY, {
         failed: { message: "no such field", status: 424 },
      });
      await expect(textOf(KEY)).rejects.toThrow(UNMADE);
      expect(lost).toHaveLength(1);
      expect(cache.size.values).toBe(0);
   });
});
