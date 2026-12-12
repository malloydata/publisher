// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it, spyOn } from "bun:test";

import type { MemoryGovernorConfig } from "../config";
import { resetInstrumentsForTesting } from "../telemetry";
import { startMetricsHarness } from "../test_helpers/metrics_harness";
import {
   PackageMemoryGovernor,
   RELEASE_INTERVAL_MS,
   SUSTAINED_PRESSURE_MS,
} from "./package_memory_governor";

const ONE_GB = 1024 * 1024 * 1024;

function makeConfig(
   overrides: Partial<MemoryGovernorConfig> = {},
): MemoryGovernorConfig {
   return {
      maxMemoryBytes: ONE_GB,
      highWaterFraction: 0.8,
      lowWaterFraction: 0.7,
      checkIntervalMs: 5_000,
      backpressureEnabled: true,
      ...overrides,
   };
}

/**
 * Test driver that lets us push a sequence of RSS values into the
 * governor and inspect the state machine's reactions deterministically
 * — no real allocations, no real timers.
 */
class FakeRssSampler {
   private value = 0;
   constructor(initial = 0) {
      this.value = initial;
   }
   set(value: number): void {
      this.value = value;
   }
   sampler = (): number => this.value;
}

describe("PackageMemoryGovernor", () => {
   it("does not activate back-pressure below the high-water mark", () => {
      const rss = new FakeRssSampler(0.5 * ONE_GB);
      const gov = new PackageMemoryGovernor(makeConfig(), rss.sampler);
      gov.tick();
      expect(gov.isBackpressured()).toBe(false);
   });

   it("activates back-pressure at or above the high-water mark", () => {
      const rss = new FakeRssSampler(0);
      const gov = new PackageMemoryGovernor(makeConfig(), rss.sampler);

      rss.set(0.79 * ONE_GB);
      gov.tick();
      expect(gov.isBackpressured()).toBe(false);

      // 0.8 * 1GB is exactly the high-water threshold; using >= so it
      // trips on the boundary.
      rss.set(0.8 * ONE_GB);
      gov.tick();
      expect(gov.isBackpressured()).toBe(true);
   });

   it("does not clear back-pressure inside the hysteresis band", () => {
      const rss = new FakeRssSampler(0.9 * ONE_GB);
      const gov = new PackageMemoryGovernor(makeConfig(), rss.sampler);
      gov.tick();
      expect(gov.isBackpressured()).toBe(true);

      // Between low (0.7) and high (0.8) — must stay backpressured.
      rss.set(0.75 * ONE_GB);
      gov.tick();
      expect(gov.isBackpressured()).toBe(true);
   });

   it("clears back-pressure at or below the low-water mark", () => {
      const rss = new FakeRssSampler(0.9 * ONE_GB);
      const gov = new PackageMemoryGovernor(makeConfig(), rss.sampler);
      gov.tick();
      expect(gov.isBackpressured()).toBe(true);

      // The implementation floors lowWaterBytes (= 0.7 * 1GB → 751619276),
      // so we need to feed a value at or below that integer — `0.7 * 1GB`
      // as a float is 751619276.8 which sits just above the threshold.
      rss.set(0.69 * ONE_GB);
      gov.tick();
      expect(gov.isBackpressured()).toBe(false);
   });

   it("re-activates after recovery if RSS climbs again", () => {
      const rss = new FakeRssSampler(0);
      const gov = new PackageMemoryGovernor(makeConfig(), rss.sampler);

      rss.set(0.85 * ONE_GB);
      gov.tick();
      expect(gov.isBackpressured()).toBe(true);

      rss.set(0.6 * ONE_GB);
      gov.tick();
      expect(gov.isBackpressured()).toBe(false);

      rss.set(0.9 * ONE_GB);
      gov.tick();
      expect(gov.isBackpressured()).toBe(true);
   });

   it("samples but never flips the flag when backpressureEnabled=false", () => {
      const rss = new FakeRssSampler(0.95 * ONE_GB);
      const gov = new PackageMemoryGovernor(
         makeConfig({ backpressureEnabled: false }),
         rss.sampler,
      );
      gov.tick();
      expect(gov.isBackpressured()).toBe(false);
      // Status still tracks RSS even though the flag is suppressed.
      expect(gov.getStatus().rssBytes).toBe(0.95 * ONE_GB);
   });

   it("survives a throwing sampler without crashing or flipping state", () => {
      let throwOnce = true;
      const gov = new PackageMemoryGovernor(makeConfig(), () => {
         if (throwOnce) {
            throwOnce = false;
            throw new Error("simulated sampling failure");
         }
         return 0.4 * ONE_GB;
      });

      // First tick: sampler throws; governor swallows it and leaves
      // the state untouched.
      gov.tick();
      expect(gov.isBackpressured()).toBe(false);

      // Second tick succeeds.
      gov.tick();
      expect(gov.isBackpressured()).toBe(false);
   });

   it("start() takes an immediate sample so a hot-start respects the cap", () => {
      const rss = new FakeRssSampler(0.95 * ONE_GB);
      const gov = new PackageMemoryGovernor(
         // Big interval so we know the initial sample isn't from a
         // delayed tick.
         makeConfig({ checkIntervalMs: 60_000 }),
         rss.sampler,
      );
      gov.start();
      expect(gov.isBackpressured()).toBe(true);
      gov.stop();
   });

   it("stop() clears back-pressure and is idempotent", () => {
      const rss = new FakeRssSampler(0.95 * ONE_GB);
      const gov = new PackageMemoryGovernor(makeConfig(), rss.sampler);
      gov.tick();
      expect(gov.isBackpressured()).toBe(true);

      gov.stop();
      expect(gov.isBackpressured()).toBe(false);
      // Second call is a no-op (no thrown error, flag stays cleared).
      gov.stop();
      expect(gov.isBackpressured()).toBe(false);
   });

   it("exposes computed threshold bytes through getStatus", () => {
      const rss = new FakeRssSampler(0.4 * ONE_GB);
      const gov = new PackageMemoryGovernor(makeConfig(), rss.sampler);
      gov.tick();
      const status = gov.getStatus();
      expect(status.maxMemoryBytes).toBe(ONE_GB);
      expect(status.highWaterBytes).toBe(Math.floor(0.8 * ONE_GB));
      expect(status.lowWaterBytes).toBe(Math.floor(0.7 * ONE_GB));
      expect(status.rssBytes).toBe(0.4 * ONE_GB);
      expect(status.backpressured).toBe(false);
      expect(typeof status.lastSampledAt).toBe("number");
   });

   it("reports RSS, back-pressure and activations on a provider registered after import", async () => {
      const harness = await startMetricsHarness();
      resetInstrumentsForTesting();
      try {
         const rss = new FakeRssSampler(0.9 * ONE_GB);
         const gov = new PackageMemoryGovernor(makeConfig(), rss.sampler);
         gov.tick();
         expect(await harness.collectGauge("publisher_process_rss_bytes")).toBe(
            0.9 * ONE_GB,
         );
         expect(
            await harness.collectGauge("publisher_memory_backpressure_active"),
         ).toBe(1);
         expect(
            await harness.collectCounter(
               "publisher_memory_backpressure_activations_total",
            ),
         ).toBe(1);
      } finally {
         await harness.shutdown();
         resetInstrumentsForTesting();
      }
   });

   it("samples RSS alone by default, through process.memoryUsage.rss()", () => {
      // Bun computes heap statistics in memoryUsage(), a main-thread cost
      // that grows with live objects (ms2data/service#7795).
      const rssOnly = spyOn(process.memoryUsage, "rss");
      try {
         const gov = new PackageMemoryGovernor(makeConfig());
         gov.tick();
         expect(rssOnly).toHaveBeenCalledTimes(1);
         const sampled = gov.getStatus().rssBytes;
         expect(sampled).toBe(rssOnly.mock.results[0].value as number);
         // The same quantity: resident bytes, as the full call reports them.
         const reported = process.memoryUsage().rss;
         expect(sampled).toBeGreaterThan(0);
         expect(Math.abs(sampled - reported) / reported).toBeLessThan(0.25);
      } finally {
         rssOnly.mockRestore();
      }
   });
});

describe("PackageMemoryGovernor releases memory under pressure", () => {
   /** A governor over fake RSS and a fake clock, with a recording releaser. */
   function harness() {
      const rss = new FakeRssSampler(0);
      let now = 1_000_000;
      const gov = new PackageMemoryGovernor(makeConfig(), rss.sampler);
      const passes: { unload: boolean }[] = [];
      let finish: () => void = () => {};
      let hold = false;
      gov.setReleaser(
         async (options) => {
            passes.push({ unload: options.unload() });
            if (hold) await new Promise<void>((resolve) => (finish = resolve));
         },
         () => now,
      );
      return {
         rss,
         gov,
         passes,
         advance: (ms: number) => (now += ms),
         holdPasses: () => (hold = true),
         finishPass: () => {
            hold = false;
            finish();
         },
      };
   }

   it("runs a pass when back-pressure activates, and none below the mark", async () => {
      const h = harness();
      h.rss.set(0.5 * ONE_GB);
      h.gov.tick();
      await h.gov.whenReleased();
      expect(h.passes).toEqual([]);
      h.rss.set(0.9 * ONE_GB);
      h.gov.tick();
      await h.gov.whenReleased();
      expect(h.passes).toEqual([{ unload: false }]);
   });

   it("repeats at most every RELEASE_INTERVAL_MS while it holds", async () => {
      const h = harness();
      h.rss.set(0.9 * ONE_GB);
      h.gov.tick();
      await h.gov.whenReleased();
      h.advance(RELEASE_INTERVAL_MS - 1);
      h.gov.tick();
      await h.gov.whenReleased();
      expect(h.passes.length).toBe(1);
      h.advance(1);
      h.gov.tick();
      await h.gov.whenReleased();
      expect(h.passes.length).toBe(2);
   });

   it("lets a pass unload only once pressure has lasted SUSTAINED_PRESSURE_MS", async () => {
      const h = harness();
      h.rss.set(0.9 * ONE_GB);
      h.gov.tick();
      await h.gov.whenReleased();
      h.advance(RELEASE_INTERVAL_MS);
      h.gov.tick();
      await h.gov.whenReleased();
      h.advance(SUSTAINED_PRESSURE_MS - RELEASE_INTERVAL_MS);
      h.gov.tick();
      await h.gov.whenReleased();
      expect(h.passes.map((p) => p.unload)).toEqual([false, false, true]);
   });

   it("never overlaps passes", async () => {
      const h = harness();
      h.holdPasses();
      h.rss.set(0.9 * ONE_GB);
      h.gov.tick();
      h.advance(RELEASE_INTERVAL_MS * 3);
      h.gov.tick();
      expect(h.passes.length).toBe(1);
      h.finishPass();
      await h.gov.whenReleased();
      h.gov.tick();
      await h.gov.whenReleased();
      expect(h.passes.length).toBe(2);
   });

   it("starts over when pressure clears and comes back", async () => {
      const h = harness();
      h.rss.set(0.9 * ONE_GB);
      h.gov.tick();
      await h.gov.whenReleased();
      h.advance(SUSTAINED_PRESSURE_MS);
      h.rss.set(0.5 * ONE_GB);
      h.gov.tick();
      await h.gov.whenReleased();
      h.rss.set(0.9 * ONE_GB);
      h.gov.tick();
      await h.gov.whenReleased();
      // A fresh activation: a pass at once, and not yet sustained.
      expect(h.passes).toEqual([{ unload: false }, { unload: false }]);
   });

   it("does not unload when the pass's cheaper steps cleared the pressure", async () => {
      const rss = new FakeRssSampler(0.9 * ONE_GB);
      let now = 0;
      const gov = new PackageMemoryGovernor(makeConfig(), rss.sampler);
      const answers: boolean[] = [];
      gov.setReleaser(
         async ({ unload }) => {
            // The flush and squeeze freed enough before the unload decision.
            rss.set(0.5 * ONE_GB);
            answers.push(unload());
         },
         () => now,
      );
      gov.tick();
      await gov.whenReleased();
      now += SUSTAINED_PRESSURE_MS;
      rss.set(0.9 * ONE_GB);
      gov.tick(); // a fresh activation
      await gov.whenReleased();
      expect(answers).toEqual([false, false]);
      expect(gov.isBackpressured()).toBe(false);
   });

   it("unloads only within the episode the pass began under", async () => {
      const rss = new FakeRssSampler(0.9 * ONE_GB);
      let now = 0;
      const gov = new PackageMemoryGovernor(makeConfig(), rss.sampler);
      const answers: boolean[] = [];
      gov.setReleaser(
         async ({ unload }) => {
            answers.push(unload());
         },
         () => now,
      );
      gov.tick();
      await gov.whenReleased();
      now += SUSTAINED_PRESSURE_MS;
      gov.tick();
      await gov.whenReleased();
      expect(answers).toEqual([false, true]);
   });

   it("does not unload when the pressure cleared and came back during the pass", async () => {
      const rss = new FakeRssSampler(0.9 * ONE_GB);
      let now = 0;
      const gov = new PackageMemoryGovernor(makeConfig(), rss.sampler);
      const answers: boolean[] = [];
      let flap = false;
      gov.setReleaser(
         async ({ unload }) => {
            if (flap) {
               rss.set(0.5 * ONE_GB);
               gov.tick(); // clears
               rss.set(0.9 * ONE_GB);
               gov.tick(); // a new episode, just begun
            }
            answers.push(unload());
         },
         () => now,
      );
      gov.tick();
      await gov.whenReleased();
      now += SUSTAINED_PRESSURE_MS;
      flap = true;
      gov.tick();
      await gov.whenReleased();
      expect(answers).toEqual([false, false]);
   });

   it("does not unload when RSS fell during a sustained pass, before any other sample", async () => {
      const rss = new FakeRssSampler(0.9 * ONE_GB);
      let now = 0;
      const gov = new PackageMemoryGovernor(makeConfig(), rss.sampler);
      const answers: boolean[] = [];
      let lower = false;
      gov.setReleaser(
         async ({ unload }) => {
            // The squeeze freed enough; nothing has sampled since.
            if (lower) rss.set(0.5 * ONE_GB);
            answers.push(unload());
         },
         () => now,
      );
      gov.tick();
      await gov.whenReleased();
      now += SUSTAINED_PRESSURE_MS;
      lower = true;
      gov.tick();
      await gov.whenReleased();
      expect(answers).toEqual([false, false]);
   });

   it("does not unload on a sample that failed", async () => {
      let fail = false;
      const rss = 0.9 * ONE_GB;
      let now = 0;
      const gov = new PackageMemoryGovernor(makeConfig(), () => {
         if (fail) throw new Error("no sample");
         return rss;
      });
      const answers: boolean[] = [];
      gov.setReleaser(
         async ({ unload }) => {
            answers.push(unload());
         },
         () => now,
      );
      gov.tick();
      await gov.whenReleased();
      now += SUSTAINED_PRESSURE_MS;
      gov.tick(); // a pass, sustained
      await gov.whenReleased();
      now += RELEASE_INTERVAL_MS;
      gov.setReleaser(
         async ({ unload }) => {
            fail = true;
            answers.push(unload());
         },
         () => now,
      );
      gov.tick();
      await gov.whenReleased();
      expect(answers).toEqual([false, true, false]);
      expect(gov.isBackpressured()).toBe(true);
   });

   it("a started governor clears back-pressure as soon as a pass frees enough", async () => {
      const rss = new FakeRssSampler(0.9 * ONE_GB);
      const gov = new PackageMemoryGovernor(
         makeConfig({ checkIntervalMs: 3_600_000 }),
         rss.sampler,
      );
      let finish: () => void = () => {};
      gov.setReleaser(() => new Promise<void>((resolve) => (finish = resolve)));
      try {
         gov.start(); // samples at once: activates, and a pass begins
         expect(gov.isBackpressured()).toBe(true);
         rss.set(0.5 * ONE_GB);
         finish();
         await gov.whenReleased();
         // No manual tick: the pass's own resample cleared it.
         expect(gov.isBackpressured()).toBe(false);
      } finally {
         gov.stop();
      }
   });

   it("runs a pass at once when a releaser is attached while back-pressure holds", async () => {
      const rss = new FakeRssSampler(0.9 * ONE_GB);
      const gov = new PackageMemoryGovernor(makeConfig(), rss.sampler);
      gov.tick(); // back-pressured before any releaser, as a start above high water is
      let passes = 0;
      gov.setReleaser(async () => {
         passes++;
      });
      await gov.whenReleased();
      expect(passes).toBe(1);
   });

   it("survives a failing pass", async () => {
      const rss = new FakeRssSampler(0.9 * ONE_GB);
      const gov = new PackageMemoryGovernor(makeConfig(), rss.sampler);
      gov.setReleaser(async () => {
         throw new Error("boom");
      });
      gov.tick();
      await gov.whenReleased();
      expect(gov.isBackpressured()).toBe(true);
   });
});
