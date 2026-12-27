// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { Request, Response } from "express";
import { getPrometheusMetricsHandler } from "./instrumentation";

const BLOCK_MS = 1000;
// The block can start up to one 20 ms interval after the last sample; the rest
// is the histogram's rounding. A slow runner only makes the lag longer.
const LEAST_LAG_MS = 950;

function blockLoop(): void {
   const end = performance.now() + BLOCK_MS;
   while (performance.now() < end);
}

function scrape(): Promise<string> {
   return new Promise((resolve) => {
      getPrometheusMetricsHandler()(
         {} as Request,
         { setHeader() {}, end: resolve } as unknown as Response,
      );
   });
}

async function scrapedMaxLag(): Promise<number> {
   const line = (await scrape())
      .split("\n")
      .find((l) => l.startsWith("publisher_event_loop_lag_max_ms"));
   return Number(line?.split(" ")[1]);
}

/**
 * Through the real SDK, because the fault was in what else it registers:
 * OpenTelemetry's own event-loop metrics share Bun's one delay histogram.
 */
describe("publisher_event_loop_lag_max_ms", () => {
   it("reports a long block at its length", async () => {
      await scrape();
      await Bun.sleep(100);
      blockLoop();
      await Bun.sleep(100);
      expect(await scrapedMaxLag()).toBeGreaterThan(LEAST_LAG_MS);
   });

   it("reports a block when the scrape comes before the next sample", async () => {
      await scrape();
      await Bun.sleep(100);
      blockLoop();
      expect(await scrapedMaxLag()).toBeGreaterThan(LEAST_LAG_MS);
   });
});
