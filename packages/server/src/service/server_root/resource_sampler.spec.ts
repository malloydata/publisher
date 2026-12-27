// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it, spyOn } from "bun:test";
import { cpuLimit } from "../../settings/registry/storage";
import {
   type CpuTime,
   RING_CAPACITY,
   ResourceSampler,
   SAMPLE_INTERVAL_MS,
   SampleRing,
} from "./resource_sampler";

describe("SampleRing.window", () => {
   it("is undefined while empty", () => {
      expect(new SampleRing().window(60)).toBeUndefined();
   });

   it("covers only the time sampled, and averages over it", () => {
      const ring = new SampleRing();
      ring.push(10, 5);
      ring.push(30, 5);
      const w = ring.window(3600)!;
      expect(w.coveredSeconds).toBe(10);
      expect(w.avg).toBe(20);
      expect(w.peak).toBe(30);
   });

   it("caps coverage at the window and counts only the newest samples", () => {
      const ring = new SampleRing();
      ring.push(1000, 5); // outside a 60 s window
      for (let i = 0; i < 12; i++) ring.push(i === 3 ? 50 : 10, 5);
      const w = ring.window(60)!;
      expect(w.coveredSeconds).toBe(60);
      expect(w.peak).toBe(50);
      expect(w.avg).toBeCloseTo((11 * 10 + 50) / 12, 10);
   });

   it("weights each sample by its span, a late one by the part inside the window", () => {
      const ring = new SampleRing();
      ring.push(100, 20); // late tick: 20 s, only 10 s of it inside a 15 s window
      ring.push(0, 5);
      const w = ring.window(15)!;
      expect(w.coveredSeconds).toBe(15);
      expect(w.avg).toBeCloseTo((100 * 10 + 0 * 5) / 15, 10);
      expect(w.peak).toBe(100);
   });

   it("wraps, keeping the newest capacity samples", () => {
      const ring = new SampleRing(4);
      for (const v of [9, 1, 2, 3, 4]) ring.push(v, 5);
      expect(ring.length).toBe(4);
      const w = ring.window(3600)!;
      expect(w.coveredSeconds).toBe(20);
      expect(w.peak).toBe(4);
      expect(w.avg).toBe(2.5);
   });

   it("holds an hour of 5 s samples by default", () => {
      const ring = new SampleRing();
      for (let i = 0; i < RING_CAPACITY + 10; i++) ring.push(1, 5);
      expect(ring.length).toBe(720);
      expect(ring.window(3600)!.coveredSeconds).toBe(3600);
   });
});

/** A sampler on a fake clock, RSS and CPU time. */
function fakeSampler(highWaterBytes?: number) {
   let now = 0;
   let rss = 1_000;
   let cpu: CpuTime = { user: 0, system: 0 };
   const sampler = new ResourceSampler(highWaterBytes, {
      now: () => now,
      wallNow: () => 1_766_300_000_000 + now,
      rss: () => rss,
      cpuUsage: () => cpu,
      memoryLimit: () => ({ bytes: 8_000, source: "cgroup" }),
      cpuLimit: () => ({ cores: 2.5, source: "cgroup" }),
   });
   /** Advance `seconds`, spending `cores` of CPU, at `bytes` of RSS; then tick. */
   const tick = (seconds: number, cores: number, bytes: number) => {
      now += seconds * 1000;
      const used = cores * seconds * 1e6;
      cpu = { user: cpu.user + used * 0.75, system: cpu.system + used * 0.25 };
      rss = bytes;
      sampler.sample();
   };
   return { sampler, tick };
}

describe("ResourceSampler", () => {
   it("reports nothing before the first tick", () => {
      expect(fakeSampler().sampler.current()).toBeUndefined();
   });

   it("reports RSS and cores per window, with partial coverage after boot", () => {
      const { sampler, tick } = fakeSampler();
      tick(5, 1, 2_000);
      tick(5, 3, 4_000);
      const usage = sampler.current()!;
      expect(usage.sampleIntervalSeconds).toBe(5);
      expect(usage.sampledAt).toBe(1_766_300_010_000);
      expect(usage.memory).toEqual({
         currentBytes: 4_000,
         limitBytes: 8_000,
         limitSource: "cgroup",
         windows: ([60, 600, 3600] as const).map((seconds) => ({
            seconds,
            coveredSeconds: 10,
            avgBytes: 3_000,
            peakBytes: 4_000,
         })),
      });
      expect(usage.cpu.limitCores).toBe(2.5);
      expect(usage.cpu.limitSource).toBe("cgroup");
      for (const w of usage.cpu.windows) {
         expect(w.coveredSeconds).toBe(10);
         expect(w.avgCores).toBeCloseTo(2, 10);
         expect(w.peakCores).toBeCloseTo(3, 10);
      }
   });

   it("a late tick lengthens its span rather than leaving a gap", () => {
      const { sampler, tick } = fakeSampler();
      tick(5, 1, 1_000);
      tick(25, 2, 1_000); // the event loop stalled for 20 s
      const w = sampler.current()!.cpu.windows[0];
      expect(w.coveredSeconds).toBe(30);
      expect(w.avgCores).toBeCloseTo((5 * 1 + 25 * 2) / 30, 10);
   });

   it("names the governor's high-water mark only when given one", () => {
      const off = fakeSampler();
      off.tick(5, 0, 1_000);
      expect("highWaterBytes" in off.sampler.current()!.memory).toBe(false);
      const on = fakeSampler(6_400);
      on.tick(5, 0, 1_000);
      expect(on.sampler.current()!.memory.highWaterBytes).toBe(6_400);
   });

   it("stores one frozen block per tick, so a read does no work", () => {
      const { sampler, tick } = fakeSampler();
      tick(5, 1, 1_000);
      const first = sampler.current();
      expect(sampler.current()).toBe(first);
      expect(Object.isFrozen(first)).toBe(true);
      tick(5, 1, 1_000);
      expect(sampler.current()).not.toBe(first);
   });

   it("skips a tick whose clock did not advance", () => {
      const { sampler, tick } = fakeSampler();
      tick(0, 0, 1_000);
      expect(sampler.current()).toBeUndefined();
   });

   it("runs one unref'd timer, and stop clears it", () => {
      const setSpy = spyOn(globalThis, "setInterval");
      const clearSpy = spyOn(globalThis, "clearInterval");
      try {
         const sampler = new ResourceSampler(undefined);
         sampler.start();
         sampler.start();
         expect(setSpy).toHaveBeenCalledTimes(1);
         const timer = setSpy.mock.results[0].value as ReturnType<
            typeof setInterval
         >;
         expect(setSpy.mock.calls[0][1]).toBe(SAMPLE_INTERVAL_MS);
         // An unref'd timer never keeps the process (or a test run) alive.
         expect(timer.hasRef()).toBe(false);
         sampler.stop();
         sampler.stop();
         expect(clearSpy).toHaveBeenCalledWith(timer);
         expect(clearSpy).toHaveBeenCalledTimes(1);
      } finally {
         setSpy.mockRestore();
         clearSpy.mockRestore();
      }
   });

   it("reads the real process in production", async () => {
      const sampler = new ResourceSampler(undefined);
      await new Promise((r) => setTimeout(r, 20));
      sampler.sample();
      const usage = sampler.current()!;
      expect(usage.memory.currentBytes).toBeGreaterThan(0);
      expect(usage.memory.limitBytes).toBeGreaterThan(0);
      expect(["cgroup", "host"]).toContain(usage.memory.limitSource);
      expect(usage.cpu.limitCores).toBeGreaterThan(0);
      expect(usage.cpu.windows[0].avgCores).toBeGreaterThanOrEqual(0);
   });
});

describe("cpuLimit", () => {
   const files =
      (contents: Record<string, string>) =>
      (file: string): string | undefined =>
         contents[file];

   it("reads a fractional v2 quota unrounded", () => {
      expect(
         cpuLimit(files({ "/sys/fs/cgroup/cpu.max": "250000 100000\n" }), 8),
      ).toEqual({ cores: 2.5, source: "cgroup" });
   });

   it("falls back to the host for no v2 quota", () => {
      expect(
         cpuLimit(files({ "/sys/fs/cgroup/cpu.max": "max 100000\n" }), 8),
      ).toEqual({ cores: 8, source: "host" });
   });

   it("reads a v1 quota, and -1 as none", () => {
      expect(
         cpuLimit(
            files({
               "/sys/fs/cgroup/cpu/cpu.cfs_quota_us": "50000\n",
               "/sys/fs/cgroup/cpu/cpu.cfs_period_us": "100000\n",
            }),
            8,
         ),
      ).toEqual({ cores: 0.5, source: "cgroup" });
      expect(
         cpuLimit(
            files({
               "/sys/fs/cgroup/cpu/cpu.cfs_quota_us": "-1\n",
               "/sys/fs/cgroup/cpu/cpu.cfs_period_us": "100000\n",
            }),
            8,
         ),
      ).toEqual({ cores: 8, source: "host" });
   });

   it("is the host's CPUs when the quota allows more, or no cgroup exists", () => {
      expect(
         cpuLimit(files({ "/sys/fs/cgroup/cpu.max": "1600000 100000" }), 4),
      ).toEqual({ cores: 4, source: "host" });
      expect(cpuLimit(files({}), 4)).toEqual({ cores: 4, source: "host" });
   });
});
