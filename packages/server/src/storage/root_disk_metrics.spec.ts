// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { logger } from "../logger";
import { resetInstrumentsForTesting } from "../telemetry";
import {
   startMetricsHarness,
   type MetricsHarness,
} from "../test_helpers/metrics_harness";
import {
   ROOT_FREE_BYTES_DESCRIPTION,
   RootDiskSampler,
   type RootDiskProbes,
   SAMPLE_INTERVAL_MS,
   SET_ASIDE_DESCRIPTION,
   STALE_AFTER_MS,
} from "./root_disk_metrics";
import { SET_ASIDE_JOURNAL, UNUSABLE_DIR } from "./unusable_store";

const FREE = "publisher_root_free_bytes";
const SET_ASIDE = "publisher_store_set_aside";

const GIB = 1024 ** 3;
const statfsOf = (bavail: number, extra: object = {}) => ({
   bsize: 4096,
   blocks: 1_000_000_000,
   bavail,
   ...extra,
});
const failure = (code: string) =>
   Object.assign(new Error(`${code}: refused`), { code });

describe("the gauges of the server root's disk", () => {
   let harness: MetricsHarness;
   let root: string;
   let warn: ReturnType<typeof spyOn<typeof logger, "warn">>;
   const samplers: RootDiskSampler[] = [];
   const make = (at: string, probes?: RootDiskProbes) => {
      const sampler = new RootDiskSampler(at, probes);
      samplers.push(sampler);
      return sampler;
   };
   /** The fields of the `nth` warning; the spy is typed by the logger's object overload. */
   const warned = (nth: number) => (warn.mock.calls as unknown[][])[nth][1];
   const free = () => harness.collectGauge(FREE);
   const setAside = () => harness.collectGauge(SET_ASIDE);

   beforeEach(async () => {
      harness = await startMetricsHarness();
      resetInstrumentsForTesting();
      root = fs.mkdtempSync(path.join(os.tmpdir(), "root-disk-"));
      warn = spyOn(logger, "warn").mockImplementation(() => logger);
   });
   afterEach(async () => {
      for (const sampler of samplers.splice(0)) sampler.stop();
      warn.mockRestore();
      await harness.shutdown();
      resetInstrumentsForTesting();
      fs.rmSync(root, { recursive: true, force: true });
   });

   it("reports the real filesystem's free space, and 0 stores on a root that never set one aside", async () => {
      const sampler = make(root);
      await sampler.sample();
      const s = fs.statfsSync(root);
      const total = s.blocks * s.bsize;
      const value = await free();
      expect(value).toBeGreaterThan(0);
      expect(value).toBeLessThanOrEqual(total);
      // Other processes write to the same disk meanwhile.
      expect(Math.abs(value! - s.bavail * s.bsize)).toBeLessThan(5 * GIB);
      expect(await setAside()).toBe(0);
      expect(warn).not.toHaveBeenCalled();
   });

   it("counts the set-aside folders, not the journal beside them", async () => {
      const unusable = path.join(root, UNUSABLE_DIR);
      fs.mkdirSync(path.join(unusable, "2026-12-21T10-00-00-000Z"), {
         recursive: true,
      });
      fs.mkdirSync(path.join(unusable, "2026-12-22T10-00-00-000Z"));
      fs.writeFileSync(path.join(unusable, SET_ASIDE_JOURNAL), "{}");
      const sampler = make(root);
      await sampler.sample();
      expect(await setAside()).toBe(2);
      fs.rmSync(unusable, { recursive: true });
      await sampler.sample();
      expect(await setAside()).toBe(0);
   });

   it("reads NaN on both gauges while the root is missing, creates nothing, and recovers when it appears", async () => {
      const missing = path.join(root, "not-yet");
      const sampler = make(missing);
      await sampler.sample();
      expect(await free()).toBeNaN();
      expect(await setAside()).toBeNaN();
      expect(fs.existsSync(missing)).toBe(false);
      fs.mkdirSync(missing);
      await sampler.sample();
      expect(await free()).toBeGreaterThan(0);
      expect(await setAside()).toBe(0);
   });

   it("drops the last reading when the root goes away", async () => {
      const sampler = make(root);
      await sampler.sample();
      expect(await free()).toBeGreaterThan(0);
      fs.rmSync(root, { recursive: true });
      await sampler.sample();
      expect(await free()).toBeNaN();
      expect(await setAside()).toBeNaN();
   });

   it("reads a missing path as missing where the runtime resolves undefined instead of throwing", async () => {
      // Bun on Windows does this for fs.promises.stat.
      const sampler = make(root, {
         statfs: async () => undefined,
         readdir: async () => {
            throw failure("ENOENT");
         },
         stat: async () => undefined,
      });
      await sampler.sample();
      expect(await free()).toBeNaN();
      expect(await setAside()).toBeNaN();
   });

   it("counts in fragments where the runtime reports them, the unit the block counts are in", async () => {
      const sampler = make(root, {
         statfs: async () => statfsOf(10, { bsize: 1024 * 1024, frsize: 4096 }),
      });
      await sampler.sample();
      expect(await free()).toBe(40_960);
   });

   it("reports a full disk as 0", async () => {
      const sampler = make(root, { statfs: async () => statfsOf(0) });
      await sampler.sample();
      expect(await free()).toBe(0);
   });

   it.each([
      ["refuses the call", () => Promise.reject(failure("ENOSYS"))],
      [
         "answers with no size",
         () => Promise.resolve(statfsOf(0, { blocks: 0 })),
      ],
   ])(
      "reads NaN, not 0, on a filesystem that %s, and still counts the stores",
      async (_, statfs) => {
         const sampler = make(root, { statfs });
         await sampler.sample();
         expect(await free()).toBeNaN();
         expect(await setAside()).toBe(0);
      },
   );

   it("reads NaN, not 0, when .unusable cannot be listed, and still reports free space", async () => {
      fs.writeFileSync(path.join(root, UNUSABLE_DIR), "a file");
      const sampler = make(root);
      await sampler.sample();
      expect(await setAside()).toBeNaN();
      expect(await free()).toBeGreaterThan(0);
   });

   it("warns once per outage, from the second failure in a row, naming the path", async () => {
      let fail = true;
      const sampler = make(root, {
         statfs: async () => {
            if (fail) throw failure("EIO");
            return statfsOf(1);
         },
      });
      await sampler.sample();
      // A root the boot has not created yet fails one read, which is no outage.
      expect(warn).not.toHaveBeenCalled();
      await sampler.sample();
      await sampler.sample();
      expect(warn).toHaveBeenCalledTimes(1);
      expect(String(warn.mock.calls[0][0])).toContain(FREE);
      expect(warned(0)).toMatchObject({
         path: root,
         error: "EIO: refused",
      });
      fail = false;
      await sampler.sample();
      fail = true;
      await sampler.sample();
      await sampler.sample();
      expect(warn).toHaveBeenCalledTimes(2);
   });

   it("a scrape reads memory: it touches no disk and waits for none", async () => {
      let reads = 0;
      const sampler = make(root, {
         statfs: async () => {
            reads++;
            return statfsOf(7);
         },
         readdir: async () => {
            reads++;
            return [];
         },
      });
      await sampler.sample();
      expect(reads).toBe(2);
      for (let i = 0; i < 5; i++) expect(await free()).toBe(7 * 4096);
      expect(reads).toBe(2);
   });

   it("a disk that never answers holds one read of each kind, blocks no scrape, and its old reading expires", async () => {
      let now = 0;
      let hang = false;
      let statfsCalls = 0;
      let readdirCalls = 0;
      let answer: (() => void) | undefined;
      const sampler = make(root, {
         now: () => now,
         statfs: () => {
            statfsCalls++;
            if (!hang) return Promise.resolve(statfsOf(7));
            return new Promise((resolve) => {
               answer = () => resolve(statfsOf(9));
            });
         },
         readdir: () => {
            readdirCalls++;
            return hang ? new Promise(() => {}) : Promise.resolve([]);
         },
      });
      await sampler.sample();
      hang = true;
      while (now < STALE_AFTER_MS) {
         now += SAMPLE_INTERVAL_MS;
         void sampler.sample();
         // Reported until it is too old to stand for the disk now.
         expect(await free()).toBe(7 * 4096);
      }
      now += SAMPLE_INTERVAL_MS;
      void sampler.sample();
      expect(await free()).toBeNaN();
      expect(await setAside()).toBeNaN();
      expect(statfsCalls).toBe(2);
      expect(readdirCalls).toBe(2);
      expect(warn).toHaveBeenCalledTimes(2);
      expect(warned(0)).toMatchObject({
         error: expect.stringContaining("no answer"),
      });

      hang = false;
      answer!();
      await Bun.sleep(0);
      expect(await free()).toBe(9 * 4096);
      await sampler.sample();
      expect(await free()).toBe(7 * 4096);
   });

   it("start() reads at once and then on an unref'd timer, and stop() ends it", async () => {
      const timer = { unref: () => void unrefs++ };
      let unrefs = 0;
      let calls = 0;
      const set = spyOn(globalThis, "setInterval").mockImplementation(
         (() => timer) as unknown as typeof setInterval,
      );
      const clear = spyOn(globalThis, "clearInterval").mockImplementation(
         () => {},
      );
      try {
         const sampler = make(root, {
            statfs: async () => {
               calls++;
               return statfsOf(1);
            },
         });
         sampler.start();
         sampler.start();
         expect(calls).toBe(1);
         expect(set).toHaveBeenCalledTimes(1);
         expect(set.mock.calls[0][1]).toBe(SAMPLE_INTERVAL_MS);
         expect(unrefs).toBe(1);
         sampler.stop();
         expect(clear).toHaveBeenCalledTimes(1);
      } finally {
         set.mockRestore();
         clear.mockRestore();
      }
   });

   it("documents each gauge with the description it registers", () => {
      const doc = fs
         .readFileSync(
            path.join(__dirname, "../../../../docs/configuration.md"),
            "utf8",
         )
         .split(/\r?\n/);
      for (const [name, description] of [
         [FREE, ROOT_FREE_BYTES_DESCRIPTION],
         [SET_ASIDE, SET_ASIDE_DESCRIPTION],
      ]) {
         const row = doc.find((line) => line.startsWith(`| \`${name}\``));
         expect(row).toBeDefined();
         const cells = row!.split("|").map((cell) => cell.trim());
         expect(cells[2]).toBe("Gauge");
         expect(cells[3]).toBe(description);
      }
   });
});
