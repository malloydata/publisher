// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it, spyOn } from "bun:test";
import type { Request, Response } from "express";
import v8 from "v8";
import { getPrometheusMetricsHandler } from "./instrumentation";

function scrape(): Promise<string> {
   return new Promise((resolve) => {
      getPrometheusMetricsHandler()(
         {} as Request,
         { setHeader() {}, end: resolve } as unknown as Response,
      );
   });
}

/** Through the real SDK: what matters is what a scrape of the server calls. */
describe("OpenTelemetry's runtime metrics under Bun", () => {
   it("a scrape never reads the heap statistics, which count every live object", async () => {
      const spaces = spyOn(v8, "getHeapSpaceStatistics");
      const heap = spyOn(v8, "getHeapStatistics");
      try {
         const text = await scrape();
         expect(spaces).not.toHaveBeenCalled();
         expect(heap).not.toHaveBeenCalled();
         expect(text).not.toContain("v8js_memory_heap_");
      } finally {
         spaces.mockRestore();
         heap.mockRestore();
      }
   });

   it("the event loop metrics of the same instrumentation stay", async () => {
      await scrape();
      // It reports the delay once it has five samples, one every 10 ms.
      await Bun.sleep(300);
      const text = await scrape();
      expect(text).toContain("nodejs_eventloop_delay_max");
      expect(text).toContain("nodejs_eventloop_utilization");
   });
});
