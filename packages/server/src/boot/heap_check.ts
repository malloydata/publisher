// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { publisherMeter } from "../telemetry";
import v8, { type HeapInfo } from "v8";

import { heapUsedBytes } from "../heap_used";
import { logger } from "../logger";
import { assertTestSeam } from "../test_seam";

/** Structural, so tests can pass a plain stub. */
interface HeapCheckLogger {
   warn: (...args: unknown[]) => unknown;
   info: (...args: unknown[]) => unknown;
}

/**
 * Heap gauges, so dashboards can show the heap beside
 * `PackageMemoryGovernor`'s RSS series. Installed from
 * `checkHeapConfiguration`, after the OTel SDK is up: instruments created
 * earlier bind to a NoOp meter.
 *
 * Every JS thread has a heap of its own, so the heap in use is the main
 * thread's plus the package-load workers' (#2454).
 *
 * A scrape never calls `v8.getHeapStatistics()` on this thread: under Bun it
 * counts every live object, about 0.6 s at a 1.3 GiB heap, stalling every
 * request for the length of the scrape. The ceiling is fixed for the life of
 * the process, so it is read once, here; the main thread's heap in use comes
 * from {@link heapUsedBytes}, which costs the same at any heap size under both
 * runtimes.
 */
let heapGaugesInstalled = false;
function installHeapGauges(
   heapSizeLimitBytes: number,
   loadWorkerHeapUsedBytes: () => Promise<number>,
): void {
   if (heapGaugesInstalled) return;
   heapGaugesInstalled = true;
   const meter = publisherMeter();
   // Both gauges below read the workers in one scrape: one read serves both.
   let workersRead: Promise<number> | undefined;
   const workers = (): Promise<number> =>
      (workersRead ??= loadWorkerHeapUsedBytes()
         .catch(() => 0)
         .finally(() => {
            workersRead = undefined;
         }));
   meter
      .createObservableGauge("publisher_heap_size_limit_bytes", {
         description:
            "V8 heap_size_limit (--max-old-space-size), read once at startup. Compare with PUBLISHER_MEMORY_MAX_BYTES.",
         unit: "By",
      })
      .addCallback((observation) => {
         observation.observe(heapSizeLimitBytes);
      });
   meter
      .createObservableGauge("publisher_heap_used_bytes", {
         description:
            "JS heap in use across the process's threads: the main thread's plus the package-load workers' (publisher_load_worker_heap_used_bytes). Watch this alongside publisher_process_rss_bytes; the two diverge under native-allocator pressure (DuckDB, etc.).",
         unit: "By",
      })
      .addCallback(async (observation) => {
         const inWorkers = await workers();
         observation.observe(heapUsedBytes() + inWorkers);
      });
   meter
      .createObservableGauge("publisher_load_worker_heap_used_bytes", {
         description:
            "JS heap in use in the package-load workers, a part of publisher_heap_used_bytes; the rest is the main thread's, which holds the loaded packages' models. A worker that is compiling counts at its last reading.",
         unit: "By",
      })
      .addCallback(async (observation) => {
         observation.observe(await workers());
      });
}

/** Test-only: lets a re-installation capture into a fresh MeterProvider. */
export function resetHeapTelemetryForTesting(): void {
   assertTestSeam("resetHeapTelemetryForTesting");
   heapGaugesInstalled = false;
}

/**
 * Smallest V8 heap ceiling at which the default row/byte caps are
 * comfortably survivable: below it, one buffered query at the 50 MB byte cap
 * can OOM the process before back-pressure trips.
 */
const MIN_RECOMMENDED_HEAP_BYTES = 2 * 1024 * 1024 * 1024;

/** Test seam: ES modules cannot be stubbed, so the dependencies are injectable. */
export interface CheckHeapOptions {
   getHeapStatistics?: () => Pick<HeapInfo, "heap_size_limit">;
   log?: HeapCheckLogger;
   /** The JS heap the package-load workers hold, for the gauges; none when absent. */
   loadWorkerHeapUsedBytes?: () => Promise<number>;
}

/**
 * Warn once at startup when the heap ceiling is below
 * {@link MIN_RECOMMENDED_HEAP_BYTES}. A warning, not an exit: small pods (CI,
 * local dev) are legitimate, and per-request caps already bound memory.
 */
export function checkHeapConfiguration(options: CheckHeapOptions = {}): {
   heapSizeLimitBytes: number;
   warned: boolean;
} {
   const getStats = options.getHeapStatistics ?? v8.getHeapStatistics;
   const log = options.log ?? logger;
   const stats = getStats();
   const heapSizeLimitBytes = stats.heap_size_limit;
   installHeapGauges(
      heapSizeLimitBytes,
      options.loadWorkerHeapUsedBytes ?? (async () => 0),
   );
   const limitMiB = Math.round(heapSizeLimitBytes / (1024 * 1024));
   const recommendedMiB = Math.round(
      MIN_RECOMMENDED_HEAP_BYTES / (1024 * 1024),
   );

   if (heapSizeLimitBytes < MIN_RECOMMENDED_HEAP_BYTES) {
      log.warn(
         `V8 heap_size_limit is ${limitMiB} MiB, below the recommended ${recommendedMiB} MiB. ` +
            `Pass --max-old-space-size=${recommendedMiB} (or higher) on the node process to keep ` +
            `the row/byte caps (PUBLISHER_QUERY_MAX_ROWS / PUBLISHER_QUERY_MAX_RESPONSE_BYTES) within ` +
            `safe margin. With a smaller heap, a single large query can OOM the pod before the ` +
            `memory governor's back-pressure has a chance to trip.`,
         {
            heapSizeLimitBytes,
            recommendedHeapSizeBytes: MIN_RECOMMENDED_HEAP_BYTES,
         },
      );
      return { heapSizeLimitBytes, warned: true };
   }

   log.info(
      `V8 heap_size_limit is ${limitMiB} MiB (>= recommended ${recommendedMiB} MiB).`,
      { heapSizeLimitBytes },
   );
   return { heapSizeLimitBytes, warned: false };
}
