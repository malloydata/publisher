// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { createHistogram } from "node:perf_hooks";

const SAMPLE_INTERVAL_MS = 20;

export interface EventLoopLagReading {
   p50: number;
   p99: number;
   max: number;
}

/**
 * How late a 20 ms timer runs, in milliseconds, since the last {@link read}.
 *
 * Not `monitorEventLoopDelay`: under Bun every call returns the same histogram,
 * so OpenTelemetry's runtime-node instrumentation, which resets its own at each
 * scrape, emptied this one before it was read. Under Node, a reset there drops
 * the next interval, and with it a block that began just after a scrape.
 */
export class EventLoopLag {
   private readonly histogram = createHistogram();
   private lastSampleAt: number;

   constructor(private readonly now: () => number = () => performance.now()) {
      this.lastSampleAt = this.now();
   }

   /** Samples until the process exits, without keeping it alive. */
   start(): this {
      setInterval(() => this.sample(), SAMPLE_INTERVAL_MS).unref();
      return this;
   }

   sample(): void {
      const now = this.now();
      this.record(now - this.lastSampleAt - SAMPLE_INTERVAL_MS);
      this.lastSampleAt = now;
   }

   /**
    * The window's lag, then a new window. A sample already overdue counts here,
    * and `lastSampleAt` is left alone, so a block that spans a read is reported
    * at its full length by the next one too.
    */
   read(): EventLoopLagReading {
      const overdue = this.now() - this.lastSampleAt - SAMPLE_INTERVAL_MS;
      if (overdue > 0) this.record(overdue);
      const reading = {
         p50: this.histogram.percentile(50) / 1e6,
         p99: this.histogram.percentile(99) / 1e6,
         max: this.histogram.max / 1e6,
      };
      this.histogram.reset();
      return reading;
   }

   /** The histogram holds whole nanoseconds, from 1. */
   private record(lagMs: number): void {
      this.histogram.record(Math.max(1, Math.round(lagMs * 1e6)));
   }
}
