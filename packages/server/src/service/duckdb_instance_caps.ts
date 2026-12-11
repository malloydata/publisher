// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The `memory_limit` an open DuckDB instance runs under when something set
 * it after the instance opened: an admin load's session (`admin.memoryLimit`)
 * or an operator's setupSQL. duckdb_memory_budget.ts sums such an instance at
 * this cap rather than its owner's. A leaf, so the instance-sharing module
 * and the budget module can both use it.
 */

import { duckDBByteSize } from "../config";

const instanceOwnCaps = new WeakMap<object, number>();

/**
 * Record that the native `instance` now runs under `memoryLimit`, a DuckDB
 * size as written (`1.5GB`) or as DuckDB renders it (`3.0 GiB`). A size that
 * does not parse records nothing.
 */
export function recordDuckDBInstanceMemoryLimit(
   instance: object | undefined,
   memoryLimit: string,
): void {
   if (!instance) return;
   try {
      instanceOwnCaps.set(instance, duckDBByteSize(memoryLimit));
   } catch {
      // Not a size: the instance keeps its owner's cap in the sum.
   }
}

/** The cap recorded for the native `instance`, if any. */
export function duckDBInstanceOwnCap(instance: object): number | undefined {
   return instanceOwnCaps.get(instance);
}
