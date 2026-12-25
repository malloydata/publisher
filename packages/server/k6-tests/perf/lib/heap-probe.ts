// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// TEST-ONLY. A `bun --preload` module M0 (m0.ts) loads into the server it
// measures, through BUN_OPTIONS. Inert unless M0_PROBE_PORT is set, which only
// the harness sets. `GET /` collects garbage on the server's main thread and
// answers what is left: what the loaded versions retain, without the garbage a
// load leaves behind, which the server's own gauges cannot tell apart.

import { heapStats } from "bun:jsc";
import { isMainThread } from "worker_threads";

export interface HeapProbe {
   /**
    * RSS as the server's own gauges and memory governor read it. On macOS Bun
    * answers the process's footprint, which can be below the live heap; the
    * report uses `ps` instead.
    */
   rssBytes: number;
   /** The main thread's heap after a full collection, `externalBytes` included. */
   heapBytes: number;
   /** Memory outside the heap its objects own (buffers, strings' text), as the engine is told of it. */
   externalBytes: number;
   objects: number;
   /** The most numerous object types. */
   types: Record<string, number>;
   gcMs: number;
}

const port = Number(process.env.M0_PROBE_PORT ?? "");
if (isMainThread && port > 0) {
   Bun.serve({
      port,
      hostname: "127.0.0.1",
      idleTimeout: 255,
      async fetch() {
         const start = performance.now();
         // Twice, a turn apart: the first runs finalizers that free more.
         for (let i = 0; i < 2; i++) {
            Bun.gc(true);
            await Bun.sleep(100);
         }
         const gcMs = performance.now() - start - 200;
         const stats = heapStats();
         const probe: HeapProbe = {
            rssBytes: process.memoryUsage.rss(),
            heapBytes: stats.heapSize,
            externalBytes: stats.extraMemorySize,
            objects: stats.objectCount,
            types: Object.fromEntries(
               Object.entries(stats.objectTypeCounts)
                  .sort((a, b) => b[1] - a[1])
                  .slice(0, 12),
            ),
            gcMs,
         };
         return Response.json(probe);
      },
   }).unref();
}
