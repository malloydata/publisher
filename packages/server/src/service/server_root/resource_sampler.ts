// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { containerMemoryLimit } from "../../config";
import { cpuLimit } from "../../settings";

import type { components } from "../../api";

/** `/status` `resourceUsage`: this process's memory and CPU over three windows. */
export type ResourceUsage = components["schemas"]["ResourceUsage"];

/** How often the sampler reads RSS and CPU time. Fixed: a tick costs about a microsecond. */
export const SAMPLE_INTERVAL_MS = 5_000;

/** The window lengths reported, in seconds: 1 m, 10 m and 1 h. */
export const WINDOW_SECONDS = [60, 600, 3600] as const;

/** Samples a ring holds: one hour at {@link SAMPLE_INTERVAL_MS}. */
export const RING_CAPACITY = 720;

/** One window of a {@link SampleRing}: the time it covers, its average and its peak. */
export interface RingWindow {
   coveredSeconds: number;
   avg: number;
   peak: number;
}

/**
 * The last {@link RING_CAPACITY} samples, each with the seconds it covers (the
 * time since the sample before it), oldest overwritten first.
 */
export class SampleRing {
   private readonly values: Float64Array;
   private readonly spans: Float64Array;
   private next = 0;
   private size = 0;

   constructor(capacity: number = RING_CAPACITY) {
      this.values = new Float64Array(capacity);
      this.spans = new Float64Array(capacity);
   }

   get length(): number {
      return this.size;
   }

   push(value: number, spanSeconds: number): void {
      this.values[this.next] = value;
      this.spans[this.next] = spanSeconds;
      this.next = (this.next + 1) % this.values.length;
      this.size = Math.min(this.size + 1, this.values.length);
   }

   /**
    * The newest samples that cover `seconds`: the time they cover (capped at
    * `seconds`, less while the ring holds less), their average weighted by the
    * time each covers, and their largest value. Undefined while the ring is
    * empty. The oldest sample counted is weighted only by the part of its span
    * inside the window.
    */
   window(seconds: number): RingWindow | undefined {
      if (this.size === 0) return undefined;
      const capacity = this.values.length;
      let covered = 0;
      let weighted = 0;
      let peak = -Infinity;
      for (let i = 0; i < this.size && covered < seconds; i++) {
         const at = (this.next - 1 - i + capacity) % capacity;
         const weight = Math.min(this.spans[at], seconds - covered);
         covered += weight;
         weighted += this.values[at] * weight;
         if (this.values[at] > peak) peak = this.values[at];
      }
      return {
         coveredSeconds: covered,
         avg: covered > 0 ? weighted / covered : 0,
         peak,
      };
   }
}

/** CPU time used by this process, in microseconds, as `process.cpuUsage()` reports it. */
export interface CpuTime {
   user: number;
   system: number;
}

/** What the sampler reads; each is injectable for tests. */
export interface ResourceSamplerProbes {
   /** The process's resident set size, in bytes. */
   rss?: () => number;
   /** The process's CPU time so far, every thread included. */
   cpuUsage?: () => CpuTime;
   /** A monotonic clock in ms (`performance.now()`), for each sample's span. */
   now?: () => number;
   /** The wall clock in ms, for `sampledAt`. */
   wallNow?: () => number;
   /** The memory limit and where it came from; read once. */
   memoryLimit?: () => { bytes: number; source: "cgroup" | "host" };
   /** The CPU limit in cores and where it came from; read once. */
   cpuLimit?: () => { cores: number; source: "cgroup" | "host" };
}

/**
 * Samples this process's RSS and CPU every {@link SAMPLE_INTERVAL_MS} on its
 * own unref'd timer, independent of the memory governor, and keeps the
 * `/status` `resourceUsage` block computed from the last tick, so a status
 * read does no work. RSS is what the governor throttles on; CPU is
 * `process.cpuUsage()` (getrusage), which counts DuckDB's native threads.
 */
export class ResourceSampler {
   private readonly rss: () => number;
   private readonly cpuUsage: () => CpuTime;
   private readonly now: () => number;
   private readonly wallNow: () => number;
   private readonly memoryLimit: { bytes: number; source: "cgroup" | "host" };
   private readonly cpuLimit: { cores: number; source: "cgroup" | "host" };
   private readonly memory = new SampleRing();
   private readonly cpu = new SampleRing();
   private timer: ReturnType<typeof setInterval> | null = null;
   private lastAt: number;
   private lastCpu: CpuTime;
   private snapshot: ResourceUsage | undefined;

   constructor(
      /** The governor's high-water mark, reported only while it runs. */
      private readonly highWaterBytes?: number,
      probes: ResourceSamplerProbes = {},
   ) {
      this.rss = probes.rss ?? (() => process.memoryUsage.rss());
      this.cpuUsage = probes.cpuUsage ?? (() => process.cpuUsage());
      this.now = probes.now ?? (() => performance.now());
      this.wallNow = probes.wallNow ?? (() => Date.now());
      this.memoryLimit = (probes.memoryLimit ?? containerMemoryLimit)();
      this.cpuLimit = (probes.cpuLimit ?? (() => cpuLimit()))();
      this.lastAt = this.now();
      this.lastCpu = this.cpuUsage();
   }

   /** Starts the timer; the first block is ready after one interval. */
   start(): void {
      if (this.timer) return;
      this.lastAt = this.now();
      this.lastCpu = this.cpuUsage();
      this.timer = setInterval(() => this.sample(), SAMPLE_INTERVAL_MS);
      // Never keeps the process alive.
      this.timer.unref?.();
   }

   stop(): void {
      if (!this.timer) return;
      clearInterval(this.timer);
      this.timer = null;
   }

   /** The block from the last tick; undefined before the first. */
   current(): ResourceUsage | undefined {
      return this.snapshot;
   }

   /**
    * One tick: reads RSS and the CPU time since the last tick, and recomputes
    * the block. A late tick covers the whole time since the one before it.
    */
   sample(): void {
      const at = this.now();
      const spanSeconds = (at - this.lastAt) / 1000;
      if (!(spanSeconds > 0)) return;
      let rss: number;
      let cpu: CpuTime;
      try {
         rss = this.rss();
         cpu = this.cpuUsage();
      } catch {
         // A failed read leaves the last block in place.
         return;
      }
      const cpuSeconds =
         (cpu.user - this.lastCpu.user + cpu.system - this.lastCpu.system) /
         1e6;
      this.lastAt = at;
      this.lastCpu = cpu;
      this.memory.push(rss, spanSeconds);
      this.cpu.push(Math.max(0, cpuSeconds) / spanSeconds, spanSeconds);
      this.snapshot = this.compute(rss);
   }

   private compute(rss: number): ResourceUsage {
      const memoryWindows = WINDOW_SECONDS.map((seconds) => {
         const w = this.memory.window(seconds) as RingWindow;
         return Object.freeze({
            seconds,
            coveredSeconds: Math.round(w.coveredSeconds),
            avgBytes: Math.round(w.avg),
            peakBytes: Math.round(w.peak),
         });
      });
      const cpuWindows = WINDOW_SECONDS.map((seconds) => {
         const w = this.cpu.window(seconds) as RingWindow;
         return Object.freeze({
            seconds,
            coveredSeconds: Math.round(w.coveredSeconds),
            avgCores: w.avg,
            peakCores: w.peak,
         });
      });
      const memory: ResourceUsage["memory"] = {
         currentBytes: Math.round(rss),
         limitBytes: this.memoryLimit.bytes,
         limitSource: this.memoryLimit.source,
         windows: Object.freeze(
            memoryWindows,
         ) as ResourceUsage["memory"]["windows"],
      };
      if (this.highWaterBytes !== undefined) {
         memory.highWaterBytes = this.highWaterBytes;
      }
      return Object.freeze({
         sampledAt: this.wallNow(),
         sampleIntervalSeconds: SAMPLE_INTERVAL_MS / 1000,
         memory: Object.freeze(memory),
         cpu: Object.freeze({
            limitCores: this.cpuLimit.cores,
            limitSource: this.cpuLimit.source,
            windows: Object.freeze(
               cpuWindows,
            ) as ResourceUsage["cpu"]["windows"],
         }),
      });
   }
}
