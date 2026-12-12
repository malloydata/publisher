// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { lazyCounter, lazyInstrument, publisherMeter } from "../telemetry";

import type { MemoryGovernorConfig } from "../config";
import { errorCodeOf } from "../error_code";
import { logger } from "../logger";

/** Snapshot returned by {@link PackageMemoryGovernor.getStatus}. */
export interface MemoryGovernorStatus {
   rssBytes: number;
   maxMemoryBytes: number;
   highWaterBytes: number;
   lowWaterBytes: number;
   backpressured: boolean;
   /** Wall-clock ms of the last successful RSS sample. */
   lastSampledAt: number | null;
}

/** Returns the current process RSS in bytes; injectable for tests. */
export type RssSampler = () => number;

/**
 * Gives memory back (duckdb_memory_release.ts). A pass calls `unload()` at the
 * moment it would unload a package version, after its cheaper steps: it
 * samples RSS afresh and answers true only while the back-pressure the pass
 * began under still holds and has lasted {@link SUSTAINED_PRESSURE_MS}.
 */
export type MemoryReleaser = (options: {
   unload: () => boolean;
}) => Promise<unknown>;

/** While back-pressure holds, a release pass runs at most this often. */
export const RELEASE_INTERVAL_MS = 30_000;

/** Back-pressure that has held this long lets a release pass unload a version. */
export const SUSTAINED_PRESSURE_MS = 60_000;

/**
 * RSS alone, read from the OS. Not `process.memoryUsage().rss`: Bun computes
 * the heap statistics in that object too, a cost that grows with live objects
 * and is paid on the main thread every tick (ms2data/service#7795).
 */
const DEFAULT_RSS_SAMPLER: RssSampler = () => process.memoryUsage.rss();

/** Counts false → true transitions, for alerting on a flapping pod. */
const backpressureActivations = lazyCounter(
   "publisher_memory_backpressure_activations_total",
   "Number of times the memory governor has activated back-pressure",
);

/**
 * Polls process RSS and toggles `backpressured` with a hysteresis band: on at
 * highWater, off at lowWater, unchanged in between. Paths that would load a
 * NEW package (add, reload, install) check it and fail fast with a 503 rather
 * than push the pod into an OOM kill. With a releaser attached
 * ({@link setReleaser}), it also gives memory back while it refuses: it
 * flushes DuckDB's allocator and squeezes idle DuckDB instances on activation
 * and periodically after, and under sustained pressure unloads the least
 * recently used idle package version that is not its package's `latest`
 * (duckdb_memory_release.ts). Every other loaded package keeps serving.
 *
 * Only constructed when `PUBLISHER_MAX_MEMORY_BYTES` is set.
 */
export class PackageMemoryGovernor {
   private readonly config: MemoryGovernorConfig;
   private readonly rssSampler: RssSampler;
   private readonly highWaterBytes: number;
   private readonly lowWaterBytes: number;
   private timer: ReturnType<typeof setInterval> | null = null;
   private backpressured = false;
   private lastSampledRss = 0;
   private lastSampledAt: number | null = null;
   private releaser: MemoryReleaser | null = null;
   /** Successful RSS samples so far: an unload decision needs one of its own. */
   private samples = 0;
   /** The clock release passes are timed by ({@link setReleaser}). */
   private releaseNow: () => number = Date.now;
   /** When back-pressure last activated, while it holds. */
   private activatedAt: number | null = null;
   private lastReleaseAt: number | null = null;
   /** The release pass running, if any: passes never overlap. */
   private releasing: Promise<void> | null = null;
   /** The governor the gauges read: the one constructed last. */
   private static observed: PackageMemoryGovernor | null = null;
   private static gauges = lazyInstrument(() => {
      const meter = publisherMeter();
      const governor = () => PackageMemoryGovernor.observed;
      const gauge = (
         name: string,
         description: string,
         read: (g: PackageMemoryGovernor) => number,
         unit?: string,
      ) => {
         const instrument = meter.createObservableGauge(name, {
            description,
            ...(unit ? { unit } : {}),
         });
         instrument.addCallback((observation) => {
            const g = governor();
            if (g) observation.observe(read(g));
         });
         return instrument;
      };
      return [
         gauge(
            "publisher_process_rss_bytes",
            "Current resident set size of the publisher process in bytes",
            (g) => g.rssSampler(),
            "By",
         ),
         gauge(
            "publisher_memory_backpressure_active",
            "1 when the publisher is rejecting new package loads to stay under PUBLISHER_MEMORY_MAX_BYTES; 0 otherwise",
            (g) => (g.backpressured ? 1 : 0),
         ),
         // The band itself, so dashboards can draw it alongside RSS.
         gauge(
            "publisher_memory_max_bytes",
            "Configured PUBLISHER_MEMORY_MAX_BYTES",
            (g) => g.config.maxMemoryBytes,
            "By",
         ),
         gauge(
            "publisher_memory_high_water_bytes",
            "RSS threshold at which back-pressure activates",
            (g) => g.highWaterBytes,
            "By",
         ),
         gauge(
            "publisher_memory_low_water_bytes",
            "RSS threshold at which back-pressure clears",
            (g) => g.lowWaterBytes,
            "By",
         ),
      ];
   });

   constructor(config: MemoryGovernorConfig, rssSampler?: RssSampler) {
      this.config = config;
      this.rssSampler = rssSampler ?? DEFAULT_RSS_SAMPLER;
      this.highWaterBytes = Math.floor(
         config.maxMemoryBytes * config.highWaterFraction,
      );
      this.lowWaterBytes = Math.floor(
         config.maxMemoryBytes * config.lowWaterFraction,
      );

      PackageMemoryGovernor.observed = this;
      PackageMemoryGovernor.gauges();
   }

   /**
    * Begin periodic RSS sampling. Idempotent; the interval is unref'd so it
    * does not keep the process alive.
    */
   public start(): void {
      if (this.timer !== null) return;
      // Sample now so a server that starts with high RSS is back-pressured
      // before the first interval.
      this.tick();
      this.timer = setInterval(() => this.tick(), this.config.checkIntervalMs);
      // Tolerate environments without Timer#unref (e.g. some bundlers).
      (
         this.timer as ReturnType<typeof setInterval> & {
            unref?: () => void;
         }
      ).unref?.();
      logger.info(
         `PackageMemoryGovernor started (max=${this.config.maxMemoryBytes}B, high=${this.highWaterBytes}B, low=${this.lowWaterBytes}B, interval=${this.config.checkIntervalMs}ms, backpressure=${this.config.backpressureEnabled})`,
      );
   }

   /**
    * What gives memory back under pressure: run when back-pressure activates,
    * and again at most every {@link RELEASE_INTERVAL_MS} while it holds, each
    * pass followed by a fresh sample, so memory it freed below the low-water
    * mark clears the refusals at once. Null detaches it. `now` is the clock
    * the passes are timed by; tests inject one.
    */
   public setReleaser(
      releaser: MemoryReleaser | null,
      now: () => number = Date.now,
   ): void {
      this.releaser = releaser;
      this.releaseNow = now;
      // Attached while back-pressure already holds (a start above the
      // high-water mark): the first pass runs now, not a sample later.
      this.maybeRelease();
   }

   /** The release pass running now, if any; for tests and shutdown. */
   public whenReleased(): Promise<void> {
      return this.releasing ?? Promise.resolve();
   }

   /** Start a release pass when one is due and none is running. */
   private maybeRelease(): void {
      if (!this.releaser || !this.backpressured || this.releasing) return;
      const at = this.releaseNow();
      if (
         this.lastReleaseAt !== null &&
         at - this.lastReleaseAt < RELEASE_INTERVAL_MS
      ) {
         return;
      }
      this.lastReleaseAt = at;
      const episode = this.activatedAt;
      // Asked at the unload decision, not at the pass's start: the flush and
      // squeeze before it may have cleared the pressure.
      const unload = (): boolean => {
         const before = this.samples;
         this.tick();
         // A failed sample is no fresh reading: nothing is unloaded on it.
         if (this.samples === before) return false;
         return (
            this.backpressured &&
            episode !== null &&
            this.activatedAt === episode &&
            this.releaseNow() - episode >= SUSTAINED_PRESSURE_MS
         );
      };
      const releaser = this.releaser;
      // Marked running before the releaser starts: a releaser that samples
      // synchronously (its own tick) must not start a pass inside this one.
      let settle!: () => void;
      this.releasing = new Promise<void>((resolve) => (settle = resolve));
      void (async () => {
         try {
            await releaser({ unload });
         } catch (err) {
            logger.warn("PackageMemoryGovernor: a memory release pass failed", {
               errorCode: errorCodeOf(err),
            });
         }
         this.releasing = null;
         // What the pass freed counts now, not at the next interval.
         if (this.timer !== null) this.tick();
         settle();
      })();
   }

   /** Stop sampling (idempotent) and clear back-pressure for shutdown. */
   public stop(): void {
      if (this.timer !== null) {
         clearInterval(this.timer);
         this.timer = null;
      }
      this.backpressured = false;
      this.activatedAt = null;
   }

   /**
    * Sample RSS once and apply the band. Public so a caller can force a check
    * right after a load, and tests can drive it synchronously.
    */
   public tick(): void {
      let rss: number;
      try {
         rss = this.rssSampler();
      } catch (err) {
         // Never crash on a failed sample; leave the flag as it is and retry
         // on the next interval.
         logger.error("PackageMemoryGovernor: RSS sample failed", {
            error: err,
         });
         return;
      }
      this.lastSampledRss = rss;
      this.lastSampledAt = Date.now();
      this.samples++;

      if (!this.config.backpressureEnabled) {
         // Monitoring-only mode: sample for metrics, never flip the flag.
         return;
      }

      if (rss >= this.highWaterBytes && !this.backpressured) {
         this.backpressured = true;
         this.activatedAt = this.releaseNow();
         this.lastReleaseAt = null;
         backpressureActivations().add(1);
         logger.warn(
            `PackageMemoryGovernor: activating back-pressure (rss=${rss}B >= high=${this.highWaterBytes}B). New package loads will be rejected with HTTP 503 until rss <= ${this.lowWaterBytes}B.`,
         );
      } else if (rss <= this.lowWaterBytes && this.backpressured) {
         this.backpressured = false;
         this.activatedAt = null;
         logger.info(
            `PackageMemoryGovernor: clearing back-pressure (rss=${rss}B <= low=${this.lowWaterBytes}B).`,
         );
      }
      this.maybeRelease();
   }

   /** True iff new package loads should be rejected with a 503. */
   public isBackpressured(): boolean {
      return this.backpressured;
   }

   public getStatus(): MemoryGovernorStatus {
      return {
         rssBytes: this.lastSampledRss,
         maxMemoryBytes: this.config.maxMemoryBytes,
         highWaterBytes: this.highWaterBytes,
         lowWaterBytes: this.lowWaterBytes,
         backpressured: this.backpressured,
         lastSampledAt: this.lastSampledAt,
      };
   }
}
