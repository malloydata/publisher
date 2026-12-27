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
