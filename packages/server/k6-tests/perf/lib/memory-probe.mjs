// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// TEST-ONLY. A module loaded-version-memory.ts loads into the server it
// measures, under Bun (--preload) or Node (--import with --expose-gc). Inert
// unless M0_PROBE_PORT is set, which only that script sets.
//
//   GET /nogc   memory as it stands, garbage included
//   GET /gc     the same after a full collection on the main thread
//
// heap-probe.ts asks more of the engine (object counts), but only under Bun,
// and it always collects.

import http from "node:http";
import v8 from "node:v8";
import { isMainThread } from "node:worker_threads";

const port = Number(process.env.M0_PROBE_PORT ?? "");
if (isMainThread && port > 0) {
   const isBun = process.versions.bun !== undefined;
   // As the server's heap gauge reads it (src/heap_used.ts): under Bun,
   // process.memoryUsage().heapUsed lags to the last collection.
   const { heapSize } = isBun ? await import("bun:jsc") : {};
   const collect = isBun ? () => globalThis.Bun.gc(true) : globalThis.gc;
   http
      .createServer(async (req, res) => {
         if (req.url === "/gc") {
            // Twice, a turn apart: the first runs finalizers that free more.
            for (let i = 0; i < 2; i++) {
               collect();
               await new Promise((r) => setTimeout(r, 100));
            }
         }
         res.setHeader("content-type", "application/json");
         res.end(
            JSON.stringify({
               // As the memory governor and the RSS gauge read it.
               rssBytes: process.memoryUsage.rss(),
               heapBytes: heapSize?.() ?? process.memoryUsage().heapUsed,
               // Bun has no such ceiling, and asking it walks the heap.
               heapLimitBytes: isBun
                  ? undefined
                  : v8.getHeapStatistics().heap_size_limit,
            }),
         );
      })
      .listen(port, "127.0.0.1")
      .unref();
}
