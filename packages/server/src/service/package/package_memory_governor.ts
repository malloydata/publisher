// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { heapUsedBytes } from "../../heap_used";
import { lazyCounter, lazyInstrument, publisherMeter } from "../../telemetry";

import type { MemoryGovernorConfig } from "../../config";
import { errorCodeOf } from "../../error_code";
import { logger } from "../../logger";
import { locks } from "../locks";

/** Snapshot returned by {@link PackageMemoryGovernor.getStatus}. */
interface MemoryGovernorStatus {
   rssBytes: number;
   maxMemoryBytes: number;
   highWaterBytes: number;
   lowWaterBytes: number;
   backpressured: boolean;
   /** Wall-clock ms of the last successful RSS sample. */
   lastSampledAt: number | null;
   /**
    * What the last sample under back-pressure found holding the memory:
    * `native` when RSS minus the JS heap outweighs the heap (DuckDB and other
    * native allocators), `heap` otherwise. Null while not back-pressured.
    */
   pressure: MemoryPressureSource | null;
   /** True while the governor is stuck: readiness fails (see {@link PackageMemoryGovernor.isStuck}). */
   stuck: boolean;
}

/** What holds the memory under back-pressure. */
type MemoryPressureSource = "native" | "heap";

/** Returns the current process RSS in bytes; injectable for tests. */
type RssSampler = () => number;

/**
 * Gives memory back (duckdb_memory_release.ts). A pass calls `unload()` at the
 * moment it would unload a package version, after its cheaper steps: it
 * samples RSS afresh and answers true only while the back-pressure the pass
 * began under still holds and has lasted {@link SUSTAINED_PRESSURE_MS}.
 */
type MemoryReleaser = (options: { unload: () => boolean }) => Promise<unknown>;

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

/**
 * This thread's JS heap in use, read under back-pressure and at a metrics
 * scrape; see {@link heapUsedBytes} for why it is not
 * `v8.getHeapStatistics()`, nor `heapUsed` under Bun.
 */
const DEFAULT_HEAP_USED_SAMPLER: RssSampler = heapUsedBytes;

/**
 * How far RSS must fall below where a stuck window began for the governor to
 * count it as progress and start the window again: at least 5% of that RSS.
 */
export const STUCK_RSS_FALL_FRACTION = 0.05;

/** What the stuck rule reads besides RSS; each is injectable for tests. */
interface MemoryGovernorProbes {
   /** The JS heap in use, in bytes. */
   heapUsedSampler?: RssSampler;
   /**
    * The JS heap the package-load workers held at their last reading, which
    * the native-memory gauge leaves out as it does this thread's heap. The
    * stuck rule does not read it: it judges this thread's heap alone.
    */
   loadWorkerHeapUsed?: () => number;
   /**
    * A monotonic clock in ms (`performance.now()`), for the stuck rule's
    * waits: a wall clock that steps would cut a wait short or stretch it.
    */
   now?: () => number;
   /**
    * Work in flight that could still be using, or about to free, memory:
    * queries holding a slot, package loads, admin table loads and
    * materialization builds. Absent reads as 0. Settable after construction
    * with {@link PackageMemoryGovernor.setInFlightProbe}, since the pools it
    * counts are built after the governor.
    */
   inFlight?: () => number;
   /**
    * Work that has just begun and may or may not proceed (a query that began
    * under back-pressure within the last second; see QuerySlots.starting).
    * Not in flight for the window, but no stuck decision is made on a sample
    * while any is: the decision waits for the next sample.
    */
   starting?: () => number;
   /** Open DuckDB instances by owner, for the stuck warnings. */
   duckdbInstances?: () => Map<string, number>;
   /**
    * Ends the process. Until it is given, or installed with
    * {@link PackageMemoryGovernor.setExit} (the composition root does so once
    * every listener has bound its port), the exit is not armed: a
    * stuck governor fails readiness and waits.
    */
   exit?: (code: number) => void;
}

/**
 * Each kind of work the stuck rule waits on. Every one is required, so the
 * composition root cannot leave one out.
 */
export interface InFlightWork {
   /** Queries that began before back-pressure, until their handler ends. */
   queries: () => number;
   /** Package loads, across environments. */
   packageLoads: () => number;
   /** Admin table loads, table PUTs and compactions holding a load slot. */
   adminTableLoads: () => number;
   /** Materialization runs, from hand-off until they settle. */
   materializationRuns: () => number;
   /** Dry runs, build-plan re-derivations and manifest binds. */
   backgroundWork: () => number;
   /** The retrieval index job running (catalog, values, embeddings). */
   retrievalJobs: () => number;
}

/** The in-flight probe that sums every kind of {@link InFlightWork}. */
export function inFlightProbe(work: InFlightWork): () => number {
   return () => Object.values(work).reduce((total, read) => total + read(), 0);
}

/** The exit code of a process the stuck rule ends. */
export const MEMORY_STUCK_EXIT_CODE = 1;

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
 * Refusing work frees nothing, so when the memory is native (DuckDB) with
 * nothing running, back-pressure never clears on its own. The stuck rule is
 * the escape: back-pressured for `stuckReadinessAfterMs` with native memory
 * dominating, nothing in flight at any sample and RSS never falling by
 * {@link STUCK_RSS_FALL_FRACTION}, the governor is stuck and readiness fails;
 * still stuck `stuckExitAfterMs` later, it ends the process so the
 * orchestrator restarts it. Any sample that breaks a condition starts the
 * window again.
 *
 * Only constructed when `PUBLISHER_MAX_MEMORY_BYTES` is set.
 */
export class PackageMemoryGovernor {
   private readonly config: MemoryGovernorConfig;
   private readonly rssSampler: RssSampler;
   private readonly heapUsedSampler: RssSampler;
   private readonly loadWorkerHeapUsed: () => number;
   private readonly now: () => number;
   private inFlight: () => number;
   private starting: () => number;
   private readonly duckdbInstances: () => Map<string, number>;
   /** Null until the composition root installs its graceful shutdown. */
   private exit: ((code: number) => void) | null;
   private readonly highWaterBytes: number;
   private readonly lowWaterBytes: number;
   private timer: ReturnType<typeof setInterval> | null = null;
   private backpressured = false;
   private lastSampledRss = 0;
   private lastSampledAt: number | null = null;
   private releaser: MemoryReleaser | null = null;
   /** Successful RSS samples so far: an unload decision needs one of its own. */
   private samples = 0;
   /** Set by {@link stop}: a pass still running then samples and unloads nothing. */
   private stopped = false;
   /** The clock release passes are timed by ({@link setReleaser}). */
   private releaseNow: () => number = Date.now;
   /** When back-pressure last activated, while it holds. */
   private activatedAt: number | null = null;
   private lastReleaseAt: number | null = null;
   /** The release pass running, if any: passes never overlap. */
   private releasing: Promise<void> | null = null;
   /** What held the memory at the last sample under back-pressure. */
   private pressure: MemoryPressureSource | null = null;
   /**
    * The stuck rule's window: when every condition began holding, and the
    * RSS then. Null while some condition does not hold.
    */
   private stuckWindow: { since: number; rss: number } | null = null;
   /** When readiness began failing; null while not stuck. */
   private stuckSince: number | null = null;
   private exited = false;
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
         gauge(
            "publisher_memory_native_bytes",
            "Process RSS less the JS heap in use on every thread: memory held by native allocators (DuckDB and the runtime). Under Bun, a Buffer's memory counts here until a garbage collection has seen it, and in the heap after. A package-load worker that is compiling counts at its last reading, so this reads high by the difference during a load. The governor's own rule counts the workers' heaps as native: see publisher_memory_pressure_source.",
            (g) => g.nativeBytesNow(),
            "By",
         ),
         gauge(
            "publisher_memory_stuck",
            "1 when the memory governor is stuck (back-pressured on native memory with nothing in flight and RSS not falling) and /health/readiness fails; 0 otherwise",
            (g) => (g.stuckSince !== null ? 1 : 0),
         ),
         (() => {
            const instrument = meter.createObservableGauge(
               "publisher_memory_pressure_source",
               {
                  description:
                     "1 for what holds the memory while back-pressure is active, 0 for the other. Label: source ('native'|'heap'). Both 0 when back-pressure is off. It is native when RSS less the main thread's heap (publisher_memory_native_bytes plus publisher_load_worker_heap_used_bytes) is more than the main thread's heap (publisher_heap_used_bytes less publisher_load_worker_heap_used_bytes).",
               },
            );
            instrument.addCallback((observation) => {
               const g = governor();
               if (!g) return;
               for (const source of ["native", "heap"] as const) {
                  observation.observe(
                     g.backpressured && g.pressure === source ? 1 : 0,
                     { source },
                  );
               }
            });
            return instrument;
         })(),
      ];
   });

   constructor(
      config: MemoryGovernorConfig,
      rssSampler?: RssSampler,
      probes: MemoryGovernorProbes = {},
   ) {
      this.config = config;
      this.rssSampler = rssSampler ?? DEFAULT_RSS_SAMPLER;
      this.heapUsedSampler =
         probes.heapUsedSampler ?? DEFAULT_HEAP_USED_SAMPLER;
      this.loadWorkerHeapUsed = probes.loadWorkerHeapUsed ?? (() => 0);
      this.now = probes.now ?? (() => performance.now());
      this.inFlight = probes.inFlight ?? (() => 0);
      this.starting = probes.starting ?? (() => 0);
      this.duckdbInstances = probes.duckdbInstances ?? (() => new Map());
      this.exit = probes.exit ?? null;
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
      this.stopped = false;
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
         `PackageMemoryGovernor started (max=${this.config.maxMemoryBytes}B, high=${this.highWaterBytes}B, low=${this.lowWaterBytes}B, interval=${this.config.checkIntervalMs}ms, backpressure=${this.config.backpressureEnabled}, stuckReadinessAfter=${this.config.stuckReadinessAfterMs}ms, stuckExitAfter=${this.config.stuckExitAfterMs}ms)`,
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
         // Stopped (shutdown): no sample, and nothing is unloaded.
         if (this.stopped) return false;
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
      locks.detach(async () => {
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
      });
   }

   /**
    * How the stuck rule ends the process: the composition root's graceful
    * shutdown, once its listeners exist, so access records and telemetry are
    * flushed and the store closed before the exit.
    */
   public setExit(exit: (code: number) => void): void {
      this.exit = exit;
   }

   /** See {@link MemoryGovernorProbes.starting}. */
   public setStartingProbe(starting: () => number): void {
      this.starting = starting;
   }

   /** Count the work in flight the stuck rule waits on (see {@link MemoryGovernorProbes.inFlight}). */
   public setInFlightProbe(inFlight: () => number): void {
      this.inFlight = inFlight;
   }

   /** Stop sampling (idempotent) and clear back-pressure for shutdown. */
   public stop(): void {
      if (this.timer !== null) {
         clearInterval(this.timer);
         this.timer = null;
      }
      this.stopped = true;
      this.backpressured = false;
      this.activatedAt = null;
      this.pressure = null;
      this.stuckWindow = null;
      this.stuckSince = null;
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
            code: errorCodeOf(err),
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
      this.applyStuckRule(rss);
   }

   /**
    * One step of the stuck rule, after the band has been applied. Reads the
    * heap only while back-pressured.
    */
   private applyStuckRule(rss: number): void {
      if (!this.backpressured) {
         this.pressure = null;
         this.leaveStuckWindow(`back-pressure cleared (rss=${rss}B)`);
         return;
      }
      let heapUsed: number;
      try {
         heapUsed = this.heapUsedSampler();
      } catch (err) {
         // Without the heap there is no telling native from heap pressure:
         // leave everything as it is and decide on the next sample.
         logger.error("PackageMemoryGovernor: heap sample failed", {
            code: errorCodeOf(err),
         });
         return;
      }
      const nativeBytes = Math.max(0, rss - heapUsed);
      this.pressure = nativeBytes > heapUsed ? "native" : "heap";

      const readinessAfterMs = this.config.stuckReadinessAfterMs;
      if (readinessAfterMs === 0) return;
      const now = this.now();

      // Heap pressure is the JS engine's to collect; refusing work lets the
      // garbage collector catch up, so it is never stuck in this sense.
      if (this.pressure === "heap") {
         this.leaveStuckWindow(
            `pressure is heap (rss=${rss}B, heapUsed=${heapUsed}B)`,
         );
         return;
      }
      // Read before the work in flight: a query just begun under pressure
      // that crosses its first second between the two reads is then in one
      // of them, never in neither (the clock only moves forward).
      const starting = this.workStarting();
      let inFlight: number;
      try {
         inFlight = this.inFlight();
      } catch {
         inFlight = 1; // Unknown counts as busy: never stuck on a guess.
      }
      if (inFlight > 0) {
         this.leaveStuckWindow(`${inFlight} queries or loads in flight`);
         return;
      }
      const stuckWindow = this.stuckWindow;
      if (stuckWindow === null) {
         this.stuckWindow = { since: now, rss };
         return;
      }
      if (rss <= stuckWindow.rss * (1 - STUCK_RSS_FALL_FRACTION)) {
         this.leaveStuckWindow(`RSS fell from ${stuckWindow.rss}B to ${rss}B`);
         this.stuckWindow = { since: now, rss };
         return;
      }

      if (this.stuckSince === null) {
         if (now - stuckWindow.since < readinessAfterMs) return;
         if (starting) return;
         this.stuckSince = now;
         logger.warn(
            `PackageMemoryGovernor: stuck on native memory; /health/readiness now fails so traffic routes elsewhere. Back-pressured for ${now - stuckWindow.since}ms with nothing in flight and RSS not falling (rss=${rss}B, heapUsed=${heapUsed}B, native=${nativeBytes}B).` +
               (this.config.stuckExitAfterMs > 0
                  ? ` The process exits in ${this.config.stuckExitAfterMs}ms if it stays stuck.`
                  : ""),
            this.stuckLogFields(rss, heapUsed, nativeBytes, stuckWindow.since),
         );
         return;
      }
      const exitAfterMs = this.config.stuckExitAfterMs;
      if (exitAfterMs === 0 || this.exited || this.exit === null) return;
      if (now - this.stuckSince < exitAfterMs) return;
      if (starting) return;
      this.exited = true;
      logger.error(
         `PackageMemoryGovernor: still stuck on native memory ${now - this.stuckSince}ms after readiness failed; exiting with code ${MEMORY_STUCK_EXIT_CODE} so the orchestrator restarts the process (rss=${rss}B, heapUsed=${heapUsed}B, native=${nativeBytes}B).`,
         this.stuckLogFields(rss, heapUsed, nativeBytes, stuckWindow.since),
      );
      this.exit(MEMORY_STUCK_EXIT_CODE);
   }

   /** Whether work has just begun that may proceed: decide on a later sample. */
   private workStarting(): boolean {
      try {
         return this.starting() > 0;
      } catch {
         return true; // Unknown counts as busy: never decide on a guess.
      }
   }

   /** Break the stuck window; restores readiness when it was failing. */
   private leaveStuckWindow(why: string): void {
      this.stuckWindow = null;
      if (this.stuckSince === null) return;
      this.stuckSince = null;
      logger.info(
         `PackageMemoryGovernor: no longer stuck (${why}); /health/readiness passes again.`,
      );
   }

   private stuckLogFields(
      rssBytes: number,
      heapUsedBytes: number,
      nativeBytes: number,
      backpressuredWindowSince: number,
   ): Record<string, unknown> {
      let duckdbInstances: Record<string, number> | string;
      try {
         duckdbInstances = Object.fromEntries(this.duckdbInstances());
      } catch {
         duckdbInstances = "unavailable";
      }
      return {
         rssBytes,
         heapUsedBytes,
         nativeBytes,
         highWaterBytes: this.highWaterBytes,
         lowWaterBytes: this.lowWaterBytes,
         // The window began on the monotonic clock; logged as wall time.
         stuckWindowSince: new Date(
            Date.now() - (this.now() - backpressuredWindowSince),
         ).toISOString(),
         duckdbInstances,
      };
   }

   /**
    * True while the governor is stuck on native memory: `/health/readiness`
    * fails so the orchestrator stops routing here.
    */
   public isStuck(): boolean {
      return this.stuckSince !== null;
   }

   /** RSS less the heaps in use on every thread, sampled now (a metrics scrape). */
   private nativeBytesNow(): number {
      try {
         return Math.max(
            0,
            this.rssSampler() -
               this.heapUsedSampler() -
               this.loadWorkerHeapUsed(),
         );
      } catch {
         return 0;
      }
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
         pressure: this.pressure,
         stuck: this.stuckSince !== null,
      };
   }
}
