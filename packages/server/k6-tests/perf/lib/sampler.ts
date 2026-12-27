// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Samples the server while a k6 run drives it, under Bun: once a second, the
// server process's RSS (from `ps`, so it works on any release) and a set of
// Publisher's own /metrics gauges (memory, event-loop delay, query slots,
// database session pools, DuckDB instances). A gauge a release does not export
// is simply absent from its samples. Also reads counter deltas across a run.

import { serverRssBytes } from "./server.ts";

/** Gauges sampled each second; every series of a family is summed. */
export const SAMPLED_GAUGES = [
   "publisher_process_rss_bytes",
   "publisher_heap_used_bytes",
   "publisher_load_worker_heap_used_bytes",
   "publisher_memory_native_bytes",
   "publisher_event_loop_lag_p99_ms",
   "publisher_event_loop_lag_max_ms",
   "publisher_query_active_slots",
   "publisher_db_sessions_in_use",
   "publisher_db_sessions_waiting",
   "publisher_db_sessions_cap_effective",
   "publisher_duckdb_instances",
   "publisher_memory_backpressure_active",
] as const;

/** Counters reported as a delta over the run (rejections and saturation). */
export const COUNTERS = [
   "http_server_requests_total",
   "publisher_db_sessions_exhausted_total",
   "publisher_query_concurrency_rejections_total",
   "publisher_query_admission_rejections_total",
   "publisher_package_admission_rejections_total",
   "publisher_memory_backpressure_activations_total",
   "publisher_query_timeout_total",
] as const;

export interface Stat {
   n: number;
   min: number;
   max: number;
   mean: number;
   first: number;
   last: number;
}

export interface SampleSummary {
   /** `server_rss_bytes` (from ps) plus each gauge the server exported. */
   gauges: Record<string, Stat>;
   counters: Record<string, number>;
}

/**
 * Sum of every sample of `family` in a Prometheus text exposition, or
 * undefined when the server does not export it. Matches the family exactly,
 * so `_bucket`/`_sum`/`_count` series of a histogram never leak in.
 */
export function promSum(text: string, family: string): number | undefined {
   let found = false;
   let sum = 0;
   for (const line of text.split("\n")) {
      if (!line.startsWith(family)) continue;
      const rest = line.slice(family.length);
      if (rest[0] !== "{" && rest[0] !== " ") continue;
      const value = Number(line.slice(line.lastIndexOf(" ") + 1));
      if (Number.isFinite(value)) {
         sum += value;
         found = true;
      }
   }
   return found ? sum : undefined;
}

export function counterDeltas(
   before: string,
   after: string,
): Record<string, number> {
   const out: Record<string, number> = {};
   for (const c of COUNTERS) {
      const a = promSum(after, c);
      if (a === undefined) continue;
      out[c] = a - (promSum(before, c) ?? 0);
   }
   return out;
}

function summarize(values: number[]): Stat {
   return {
      n: values.length,
      min: Math.min(...values),
      max: Math.max(...values),
      mean: values.reduce((a, b) => a + b, 0) / values.length,
      first: values[0]!,
      last: values.at(-1)!,
   };
}

export class Sampler {
   private series = new Map<string, number[]>();
   private timer: ReturnType<typeof setInterval> | undefined;
   private inFlight: Promise<void> = Promise.resolve();

   constructor(
      private readonly baseUrl: string,
      private readonly pid: number,
      private readonly intervalMs = 1000,
      /** Called once per sample too (the catalog store's connections, say). */
      private readonly extra?: () => Promise<void>,
   ) {}

   private add(name: string, v: number | undefined): void {
      if (v === undefined || !Number.isFinite(v)) return;
      const s = this.series.get(name) ?? [];
      s.push(v);
      this.series.set(name, s);
   }

   async sampleOnce(): Promise<void> {
      try {
         this.add("server_rss_bytes", serverRssBytes(this.pid));
      } catch {
         // ps failing is a missing sample too.
      }
      try {
         const text = await (await fetch(`${this.baseUrl}/metrics`)).text();
         for (const g of SAMPLED_GAUGES) this.add(g, promSum(text, g));
      } catch {
         // A scrape that fails under load is a missing sample, not a failed run.
      }
      try {
         await this.extra?.();
      } catch {
         // Likewise.
      }
   }

   start(): void {
      // Never overlap scrapes, and never queue them: a tick that finds a
      // sample still in flight is skipped. Queuing would scrape a server
      // whose scrape outlasts the interval back to back, so the sampler,
      // not the load, would decide what the run measures. sampleOnce never
      // rejects (a failed scrape is a missing sample), so `busy` clears.
      let busy = false;
      const tick = () => {
         if (busy) {
            this.skippedTicks++;
            return;
         }
         busy = true;
         this.inFlight = this.sampleOnce().finally(() => {
            busy = false;
         });
      };
      tick();
      this.timer = setInterval(tick, this.intervalMs);
   }

   /** Ticks skipped because the previous sample was still in flight. */
   skippedTicks = 0;

   async stop(): Promise<Record<string, Stat>> {
      if (this.timer) clearInterval(this.timer);
      await this.inFlight;
      const out: Record<string, Stat> = {};
      for (const [k, v] of this.series) if (v.length > 0) out[k] = summarize(v);
      return out;
   }
}
