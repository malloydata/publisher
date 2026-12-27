// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it, spyOn } from "bun:test";
import * as v8 from "v8";

import type { MemoryGovernorConfig } from "../../config";
import { resetInstrumentsForTesting } from "../../telemetry";
import { startMetricsHarness } from "../../test_helpers/metrics_harness";
import { logger } from "../../logger";
import { QuerySlots } from "../query/query_concurrency";
import { raceStatementAbort } from "../connections/statement_cancel";
import { installSettings } from "../../test_helpers/settings_env";
import type { NextFunction, Request, Response } from "express";
import { EventEmitter } from "events";
import {
   inFlightProbe,
   type InFlightWork,
   MEMORY_STUCK_EXIT_CODE,
   PackageMemoryGovernor,
   RELEASE_INTERVAL_MS,
   STUCK_RSS_FALL_FRACTION,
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
      stuckReadinessAfterMs: 0,
      stuckExitAfterMs: 0,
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

   it("unloads nothing from a pass still running when the governor stops", async () => {
      const rss = new FakeRssSampler(0.9 * ONE_GB);
      let now = 0;
      const gov = new PackageMemoryGovernor(makeConfig(), rss.sampler);
      const answers: boolean[] = [];
      let stopDuring = false;
      gov.setReleaser(
         async ({ unload }) => {
            if (stopDuring) gov.stop();
            answers.push(unload());
         },
         () => now,
      );
      gov.tick();
      await gov.whenReleased();
      now += SUSTAINED_PRESSURE_MS;
      gov.tick(); // sustained: this pass would unload
      await gov.whenReleased();
      now += RELEASE_INTERVAL_MS;
      stopDuring = true; // shutdown lands during the next pass
      gov.tick();
      await gov.whenReleased();
      expect(answers).toEqual([false, true, false]);
      // No sample after the stop: back-pressure stays cleared for shutdown.
      expect(gov.isBackpressured()).toBe(false);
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

const MINUTE = 60_000;

/**
 * A governor with every input of the stuck rule under the test's hand: RSS,
 * heap, the clock, the work in flight and the exit. Defaults: 900 MB RSS
 * (back-pressured), 100 MB of it heap (native pressure), nothing in flight,
 * readiness after 10 minutes, exit 20 minutes after that.
 */
function stuckRig(overrides: Partial<MemoryGovernorConfig> = {}) {
   const state = {
      rss: 0.9 * ONE_GB,
      heap: 0.1 * ONE_GB,
      now: 1_000_000,
      inFlight: 0,
      exits: [] as number[],
   };
   const gov = new PackageMemoryGovernor(
      makeConfig({
         stuckReadinessAfterMs: 10 * MINUTE,
         stuckExitAfterMs: 20 * MINUTE,
         ...overrides,
      }),
      () => state.rss,
      {
         heapUsedSampler: () => state.heap,
         now: () => state.now,
         inFlight: () => state.inFlight,
         duckdbInstances: () =>
            new Map([
               ["package", 3],
               ["destination", 1],
            ]),
         exit: (code) => state.exits.push(code),
      },
   );
   /** Advance the clock by `ms`, then sample. */
   const at = (ms: number) => {
      state.now += ms;
      gov.tick();
   };
   return { state, gov, at };
}

describe("PackageMemoryGovernor stuck rule", () => {
   it("fails readiness once native back-pressure has held N minutes idle with RSS flat, and says why", () => {
      const warn = spyOn(logger, "warn");
      try {
         const { gov, at } = stuckRig();
         at(0);
         expect(gov.isBackpressured()).toBe(true);
         expect(gov.getStatus().pressure).toBe("native");
         at(9 * MINUTE + 59_000);
         expect(gov.isStuck()).toBe(false);
         at(1_000);
         expect(gov.isStuck()).toBe(true);
         expect(gov.getStatus().stuck).toBe(true);

         const stuckWarning = (warn.mock.calls as unknown as unknown[][]).find(
            ([msg]) => String(msg).includes("stuck on native memory"),
         );
         expect(stuckWarning).toBeDefined();
         expect(String(stuckWarning![0])).toContain("/health/readiness");
         expect(stuckWarning![1]).toMatchObject({
            rssBytes: 0.9 * ONE_GB,
            heapUsedBytes: 0.1 * ONE_GB,
            nativeBytes: 0.8 * ONE_GB,
            duckdbInstances: { package: 3, destination: 1 },
         });
      } finally {
         warn.mockRestore();
      }
   });

   it("exits with a non-zero code M minutes after readiness failed, once, with an error naming the memory", () => {
      const error = spyOn(logger, "error");
      try {
         const { state, gov, at } = stuckRig();
         at(0);
         at(10 * MINUTE);
         expect(gov.isStuck()).toBe(true);
         at(19 * MINUTE);
         expect(state.exits).toEqual([]);
         at(1 * MINUTE);
         expect(state.exits).toEqual([MEMORY_STUCK_EXIT_CODE]);
         expect(MEMORY_STUCK_EXIT_CODE).not.toBe(0);
         const exitLine = (error.mock.calls as unknown as unknown[][]).find(
            ([msg]) => String(msg).includes("exiting with code"),
         );
         expect(exitLine![1]).toMatchObject({
            nativeBytes: 0.8 * ONE_GB,
            duckdbInstances: { package: 3, destination: 1 },
         });
         // A later tick (an exit a test swallowed) does not exit again.
         at(MINUTE);
         expect(state.exits).toEqual([MEMORY_STUCK_EXIT_CODE]);
      } finally {
         error.mockRestore();
      }
   });

   it("stays unready without exiting when stuckExitAfterMs is 0", () => {
      const { state, gov, at } = stuckRig({ stuckExitAfterMs: 0 });
      at(0);
      at(10 * MINUTE);
      at(10 * 60 * MINUTE);
      expect(gov.isStuck()).toBe(true);
      expect(state.exits).toEqual([]);
   });

   it("never trips with stuckReadinessAfterMs 0", () => {
      const { state, gov, at } = stuckRig({ stuckReadinessAfterMs: 0 });
      at(0);
      at(10 * 60 * MINUTE);
      at(10 * 60 * MINUTE);
      expect(gov.isStuck()).toBe(false);
      expect(state.exits).toEqual([]);
   });

   it("does not trip while a query or load is in flight", () => {
      const { state, gov, at } = stuckRig();
      state.inFlight = 1;
      at(0);
      at(30 * MINUTE);
      at(30 * MINUTE);
      expect(gov.isStuck()).toBe(false);
      expect(state.exits).toEqual([]);
   });

   it("starts the window again when work is in flight at any one sample", () => {
      const { state, gov, at } = stuckRig();
      at(0);
      state.inFlight = 2;
      at(9 * MINUTE);
      state.inFlight = 0;
      at(MINUTE); // the window starts here
      at(9 * MINUTE);
      expect(gov.isStuck()).toBe(false);
      at(MINUTE);
      expect(gov.isStuck()).toBe(true);
   });

   it("counts a failing in-flight probe as busy", () => {
      const { gov, at } = stuckRig();
      gov.setInFlightProbe(() => {
         throw new Error("no pool");
      });
      at(0);
      at(30 * MINUTE);
      expect(gov.isStuck()).toBe(false);
   });

   it("does not trip while RSS keeps falling by more than the margin", () => {
      const { state, gov, at } = stuckRig();
      at(0);
      for (let i = 0; i < 4; i++) {
         // 6% down every 4 minutes for 16, still above the low-water mark.
         state.rss = Math.floor(state.rss * 0.94);
         at(4 * MINUTE);
      }
      expect(state.rss).toBeGreaterThan(0.7 * ONE_GB);
      expect(gov.isBackpressured()).toBe(true);
      expect(gov.isStuck()).toBe(false);
   });

   it("trips when RSS only drifts down within the margin", () => {
      const { state, gov, at } = stuckRig();
      at(0);
      state.rss = Math.floor(0.9 * ONE_GB * 0.97);
      at(10 * MINUTE);
      expect(gov.isStuck()).toBe(true);
   });

   it("never trips on heap-dominated pressure", () => {
      const { state, gov, at } = stuckRig();
      state.heap = 0.6 * ONE_GB;
      at(0);
      expect(gov.getStatus().pressure).toBe("heap");
      at(30 * MINUTE);
      at(30 * MINUTE);
      expect(gov.isStuck()).toBe(false);
      expect(state.exits).toEqual([]);
   });

   it("recovers readiness when back-pressure clears, and starts over if it returns", () => {
      const { state, gov, at } = stuckRig();
      at(0);
      at(10 * MINUTE);
      expect(gov.isStuck()).toBe(true);
      state.rss = 0.6 * ONE_GB;
      at(5_000);
      expect(gov.isBackpressured()).toBe(false);
      expect(gov.isStuck()).toBe(false);
      expect(gov.getStatus().pressure).toBeNull();
      state.rss = 0.9 * ONE_GB;
      at(5_000);
      at(9 * MINUTE);
      expect(gov.isStuck()).toBe(false);
      at(MINUTE);
      expect(gov.isStuck()).toBe(true);
      // The exit clock restarted with the new stuck spell.
      at(19 * MINUTE);
      expect(state.exits).toEqual([]);
   });

   it("leaves the stuck state when work starts again", () => {
      const { state, gov, at } = stuckRig();
      at(0);
      at(10 * MINUTE);
      expect(gov.isStuck()).toBe(true);
      state.inFlight = 1;
      at(5_000);
      expect(gov.isStuck()).toBe(false);
      at(30 * MINUTE);
      expect(state.exits).toEqual([]);
   });

   it("never trips in monitoring-only mode", () => {
      const { state, gov, at } = stuckRig({ backpressureEnabled: false });
      at(0);
      at(30 * MINUTE);
      at(30 * MINUTE);
      expect(gov.isStuck()).toBe(false);
      expect(state.exits).toEqual([]);
   });

   it("reports native memory, the pressure source and the stuck state as gauges", async () => {
      const harness = await startMetricsHarness();
      resetInstrumentsForTesting();
      try {
         const { gov, at } = stuckRig();
         at(0);
         expect(
            await harness.collectGauge("publisher_memory_native_bytes"),
         ).toBe(0.8 * ONE_GB);
         expect(
            await harness.collectCounter("publisher_memory_pressure_source", {
               source: "native",
            }),
         ).toBe(1);
         expect(
            await harness.collectCounter("publisher_memory_pressure_source", {
               source: "heap",
            }),
         ).toBe(0);
         expect(await harness.collectGauge("publisher_memory_stuck")).toBe(0);
         at(10 * MINUTE);
         expect(gov.isStuck()).toBe(true);
         expect(await harness.collectGauge("publisher_memory_stuck")).toBe(1);
      } finally {
         await harness.shutdown();
         resetInstrumentsForTesting();
      }
   });

   it("leaves the load workers' heaps out of native memory, as out of the JS heap gauge", async () => {
      const harness = await startMetricsHarness();
      resetInstrumentsForTesting();
      try {
         new PackageMemoryGovernor(makeConfig(), () => 0.9 * ONE_GB, {
            heapUsedSampler: () => 0.1 * ONE_GB,
            loadWorkerHeapUsed: () => 0.5 * ONE_GB,
         });
         expect(
            await harness.collectGauge("publisher_memory_native_bytes"),
         ).toBeCloseTo(0.3 * ONE_GB, 0);
      } finally {
         await harness.shutdown();
         resetInstrumentsForTesting();
      }
   });

   it("reads the heap only under back-pressure", () => {
      let heapReads = 0;
      const gov = new PackageMemoryGovernor(
         makeConfig({ stuckReadinessAfterMs: MINUTE }),
         () => 0.5 * ONE_GB,
         {
            heapUsedSampler: () => {
               heapReads += 1;
               return 0;
            },
         },
      );
      gov.tick();
      gov.tick();
      expect(heapReads).toBe(0);
   });

   it("ends the process through the exit setExit installs", () => {
      const { state, gov, at } = stuckRig();
      const graceful: number[] = [];
      gov.setExit((code) => graceful.push(code));
      at(0);
      at(10 * MINUTE);
      at(20 * MINUTE);
      expect(graceful).toEqual([MEMORY_STUCK_EXIT_CODE]);
      expect(state.exits).toEqual([]);
   });

   it("times its waits on a monotonic clock by default, not the wall clock", () => {
      const wall = spyOn(Date, "now");
      const mono = spyOn(performance, "now");
      try {
         const exits: number[] = [];
         const gov = new PackageMemoryGovernor(
            makeConfig({
               stuckReadinessAfterMs: 10 * MINUTE,
               stuckExitAfterMs: 0,
            }),
            () => 0.9 * ONE_GB,
            { heapUsedSampler: () => 0.1 * ONE_GB, exit: (c) => exits.push(c) },
         );
         wall.mockReturnValue(1_000_000);
         mono.mockReturnValue(0);
         gov.tick();
         // The wall clock jumps a day; the monotonic one has not moved.
         wall.mockReturnValue(1_000_000 + 24 * 60 * MINUTE);
         gov.tick();
         expect(gov.isStuck()).toBe(false);
         mono.mockReturnValue(10 * MINUTE);
         gov.tick();
         expect(gov.isStuck()).toBe(true);
      } finally {
         wall.mockRestore();
         mono.mockRestore();
      }
   });

   /** QuerySlots on the rig's clock, deferring runs that begin under back-pressure. */
   function slotsFor(rig: ReturnType<typeof stuckRig>): QuerySlots {
      const slots = new QuerySlots({ now: () => rig.state.now });
      slots.deferRunningWhile(() => rig.gov.isBackpressured());
      rig.gov.setStartingProbe(() => slots.starting);
      rig.gov.setInFlightProbe(
         inFlightProbe({ ...NO_WORK, queries: () => slots.running }),
      );
      return slots;
   }

   it("does not count requests that arrive under back-pressure and are refused at once, so the window still trips", () => {
      const rig = stuckRig();
      const slots = slotsFor(rig);
      rig.at(0);
      expect(rig.gov.isBackpressured()).toBe(true);
      // A request open at every sample in the window, each arriving under
      // back-pressure and refused within the second.
      for (let i = 0; i < 3; i++) {
         rig.state.now += 150_000;
         const refused = slots.tryAcquire("refused");
         rig.state.now += 2;
         rig.gov.tick();
         refused.release();
      }
      expect(rig.gov.isStuck()).toBe(false);
      rig.at(150_000);
      expect(rig.gov.isStuck()).toBe(true);
   });

   it("makes no stuck decision on a sample at which a request has just begun, and decides at the next", () => {
      const rig = stuckRig();
      const slots = slotsFor(rig);
      rig.at(0);
      rig.state.now += 10 * MINUTE;
      const starting = slots.tryAcquire("sqlSource");
      rig.gov.tick();
      expect(rig.gov.isStuck()).toBe(false);
      starting.release();
      rig.at(5_000);
      expect(rig.gov.isStuck()).toBe(true);
      // The same at the exit deadline.
      rig.state.now += 20 * MINUTE;
      const late = slots.tryAcquire("compile");
      rig.gov.tick();
      expect(rig.state.exits).toEqual([]);
      late.release();
      rig.at(5_000);
      expect(rig.state.exits).toEqual([MEMORY_STUCK_EXIT_CODE]);
   });

   it("counts a request that began under back-pressure once it has run a second", () => {
      // A compile or a sqlSource read: no memory admission refuses it.
      const rig = stuckRig();
      const slots = slotsFor(rig);
      rig.at(0);
      const proceeding = slots.tryAcquire("sqlSource");
      rig.at(999);
      expect(slots.running).toBe(0);
      rig.at(1);
      expect(slots.running).toBe(1);
      rig.at(30 * MINUTE);
      expect(rig.gov.isStuck()).toBe(false);
      proceeding.release();
      rig.at(5_000);
      rig.at(10 * MINUTE);
      expect(rig.gov.isStuck()).toBe(true);
   });

   it("still counts a query admitted before back-pressure, at once", () => {
      const rig = stuckRig();
      rig.state.rss = 0.5 * ONE_GB;
      const slots = slotsFor(rig);
      rig.at(0);
      const admitted = slots.tryAcquire("admitted");
      rig.state.rss = 0.9 * ONE_GB;
      rig.at(1);
      expect(slots.running).toBe(1);
      rig.at(30 * MINUTE);
      expect(rig.gov.isStuck()).toBe(false);
      admitted.release();
      rig.at(5_000);
      rig.at(10 * MINUTE);
      expect(rig.gov.isStuck()).toBe(true);
   });

   it("restarts the window on a fall of exactly 5%", () => {
      const rig = stuckRig();
      rig.at(0);
      rig.state.rss = 0.9 * ONE_GB * (1 - STUCK_RSS_FALL_FRACTION);
      rig.at(10 * MINUTE);
      expect(rig.gov.isStuck()).toBe(false);
   });

   it("does not exit before an exit is installed, and stays unready", () => {
      const exit = spyOn(process, "exit").mockImplementation((() => {
         throw new Error("must not exit");
      }) as never);
      try {
         const state = { now: 0 };
         const gov = new PackageMemoryGovernor(
            makeConfig({
               stuckReadinessAfterMs: 10 * MINUTE,
               stuckExitAfterMs: 20 * MINUTE,
            }),
            () => 0.9 * ONE_GB,
            { heapUsedSampler: () => 0.1 * ONE_GB, now: () => state.now },
         );
         gov.tick();
         state.now += 10 * MINUTE;
         gov.tick();
         state.now += 60 * MINUTE;
         gov.tick();
         expect(gov.isStuck()).toBe(true);
         expect(exit).not.toHaveBeenCalled();
         const installed: number[] = [];
         gov.setExit((code) => installed.push(code));
         gov.tick();
         expect(installed).toEqual([MEMORY_STUCK_EXIT_CODE]);
      } finally {
         exit.mockRestore();
      }
   });

   it("never misses a query crossing its first second between the governor's two reads", () => {
      for (const deadline of ["readiness", "exit"] as const) {
         const rig = stuckRig();
         rig.at(0);
         if (deadline === "exit") rig.at(10 * MINUTE);
         // The slots' clock steps on each read, so a query begun under
         // pressure is 999.5 ms old at the first read and 1000.5 at the next.
         let reads = 0;
         const slots = new QuerySlots({
            now: () => (reads++ === 0 ? 0 : 999.5 + (reads - 2)),
         });
         slots.deferRunningWhile(() => true);
         rig.gov.setStartingProbe(() => slots.starting);
         rig.gov.setInFlightProbe(
            inFlightProbe({ ...NO_WORK, queries: () => slots.running }),
         );
         const crossing = slots.tryAcquire("sqlSource");
         rig.at(deadline === "readiness" ? 10 * MINUTE : 20 * MINUTE);
         if (deadline === "readiness") expect(rig.gov.isStuck()).toBe(false);
         else expect(rig.state.exits).toEqual([]);
         crossing.release();
      }
   });
});

const NO_WORK: InFlightWork = {
   queries: () => 0,
   packageLoads: () => 0,
   adminTableLoads: () => 0,
   materializationRuns: () => 0,
   backgroundWork: () => 0,
   retrievalJobs: () => 0,
};

describe("inFlightProbe", () => {
   it("sums every kind of work, so each one alone keeps the process busy", () => {
      expect(inFlightProbe(NO_WORK)()).toBe(0);
      for (const kind of Object.keys(NO_WORK) as (keyof InFlightWork)[]) {
         expect(inFlightProbe({ ...NO_WORK, [kind]: () => 2 })()).toBe(2);
      }
      expect(
         inFlightProbe({
            ...NO_WORK,
            queries: () => 1,
            retrievalJobs: () => 1,
         })(),
      ).toBe(2);
   });
});

describe("a held database call that never settles", () => {
   it("stops counting at its bound, so the governor can still read the process as stuck", async () => {
      const { restore } = installSettings({
         env: {
            PUBLISHER_QUERY_MAX_CONCURRENT: "2",
            PUBLISHER_QUERY_TIMEOUT_MS: "20",
         },
      });
      const warn = spyOn(logger, "warn").mockImplementation(
         (() => logger) as never,
      );
      try {
         const slots = new QuerySlots();
         const res = new EventEmitter() as unknown as Response;
         res.end = (() => res) as unknown as Response["end"];
         const req = { path: "/sqlSource" } as unknown as Request;
         const controller = new AbortController();
         let answered!: Promise<unknown>;
         slots.middleware(req, res, (() => {
            answered = Promise.resolve(
               slots.guard(async (_req, response) => {
                  try {
                     // A describe on a dead connection: it never settles.
                     await raceStatementAbort(
                        controller.signal,
                        () => new Promise(() => {}),
                     );
                  } finally {
                     response.end();
                  }
               })(req, res, () => undefined),
            );
         }) as NextFunction);
         controller.abort(new Error("query timeout"));
         await answered;

         const { state, gov, at } = stuckRig();
         const probe = () => slots.running;
         gov.setInFlightProbe(probe);
         at(0);
         at(11 * MINUTE);
         // Still held: the governor sees work in flight.
         expect(state.inFlight + slots.running).toBe(1);
         expect(gov.isStuck()).toBe(false);

         await Bun.sleep(100);
         expect(slots.running).toBe(0);
         at(0);
         at(11 * MINUTE);
         expect(gov.isStuck()).toBe(true);
      } finally {
         warn.mockRestore();
         restore();
      }
   });
});

describe("PackageMemoryGovernor default heap sampler", () => {
   it("reads the live heap without walking it, and not from heapUsed under Bun", () => {
      const gov = new PackageMemoryGovernor(makeConfig(), () => 0);
      const sample = (gov as unknown as { heapUsedSampler: () => number })
         .heapUsedSampler;
      const stats = spyOn(v8, "getHeapStatistics");
      const spaces = spyOn(v8, "getHeapSpaceStatistics");
      const usage = spyOn(process, "memoryUsage");
      let heap: number;
      try {
         heap = sample();
         // A full-heap walk on the main thread, seconds at a large heap.
         expect(stats).not.toHaveBeenCalled();
         expect(spaces).not.toHaveBeenCalled();
         // Under Bun `heapUsed` lags to the last collection, which skews the
         // native-versus-heap classification.
         if (process.versions.bun) expect(usage).not.toHaveBeenCalled();
      } finally {
         stats.mockRestore();
         spaces.mockRestore();
         usage.mockRestore();
      }
      const live = v8.getHeapStatistics().used_heap_size;
      expect(heap).toBeGreaterThan(live * 0.5);
      expect(heap).toBeLessThan(live * 2);
   });
});
