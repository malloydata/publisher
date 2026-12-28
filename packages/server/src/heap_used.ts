// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { createRequire } from "module";

/**
 * The JS heap in use, in bytes, at a cost that does not grow with the heap.
 *
 * Not `v8.getHeapStatistics()`: under Bun it counts every live object on the
 * main thread, about 0.6 s at a 1.3 GiB heap. Under Bun this reads
 * `heapSize()` from `bun:jsc`, which matches `used_heap_size` at a small
 * fraction of its cost; not `process.memoryUsage().heapUsed`, which under
 * Bun lags to the last collection and can read from about half to nearly
 * twice the live heap. Under Node, `heapUsed` is current and cheap. `bun:jsc` is
 * loaded only under Bun.
 */
export const heapUsedBytes: () => number = process.versions.bun
   ? (createRequire(import.meta.url)("bun:jsc") as { heapSize: () => number })
        .heapSize
   : () => process.memoryUsage().heapUsed;

/**
 * Collect all garbage now, under Bun only. Bun may not collect while little is allocated,
 * so a server that refuses all work keeps what it no longer needs. It stops the thread
 * while it runs: 232 to 594 ms under load on Linux with 2 GiB of memory, and 36 to 86 ms
 * on a Mac with twelve very large packages loaded. Node needs a flag for it, and collects
 * an idle heap by itself within about a minute.
 */
export const collectGarbage: () => void = process.versions.bun
   ? () =>
        (globalThis as unknown as { Bun: { gc(sync: boolean): void } }).Bun.gc(
           true,
        )
   : () => {};
