// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The `memory_limit` an open DuckDB instance runs under when something set
 * it after the instance opened: the session funnel, an admin load's session
 * (`admin.memoryLimit`) or an operator's setupSQL. duckdb_memory_budget.ts
 * sums such an instance at this cap rather than its owner's. The last write
 * wins, as `SET memory_limit` does on the instance. A leaf, so the
 * instance-sharing, session-setup and budget modules can all use it.
 */

import { detectedMemoryBytes, duckDBByteSize } from "../../config";

const instanceOwnCaps = new WeakMap<object, number>();

/**
 * DuckDB's unlimited `-1` reads back as 16383.9 PiB: anything from 1 PiB up
 * is taken as that sentinel. No finite limit near it is meaningful.
 */
const UNLIMITED_FROM_BYTES = 2 ** 50;

/**
 * The cap an instance is summed at: its limit as DuckDB holds it, which may
 * exceed the memory it detects (DuckDB takes `100TiB`); the unlimited
 * sentinel counts as all the memory DuckDB detects.
 */
function effectiveCap(bytes: number): number {
   return bytes >= UNLIMITED_FROM_BYTES ? detectedMemoryBytes() : bytes;
}

function record(instance: object | undefined, bytes: number): void {
   if (!instance || !Number.isFinite(bytes) || bytes <= 0) return;
   instanceOwnCaps.set(instance, effectiveCap(bytes));
}

/**
 * Record that the native `instance` now runs under `memoryLimit`, a DuckDB
 * size as Publisher wrote it (`1.5GB`). A size that does not parse records
 * nothing.
 */
export function recordDuckDBInstanceMemoryLimit(
   instance: object | undefined,
   memoryLimit: string,
): void {
   try {
      record(instance, duckDBByteSize(memoryLimit));
   } catch {
      // Not a size: the instance keeps its owner's cap in the sum.
   }
}

const RENDERED_UNITS: Record<string, number> = {
   bytes: 1,
   KiB: 2 ** 10,
   MiB: 2 ** 20,
   GiB: 2 ** 30,
   TiB: 2 ** 40,
   PiB: 2 ** 50,
};

/**
 * An upper bound, in bytes, on a limit as `current_setting('memory_limit')`
 * renders it: one decimal, truncated (`3GB` reads `2.7 GiB`), so the next
 * tenth of the unit; DuckDB's unlimited `-1` reads `16383.9 PiB`. Undefined
 * for text that is not one. Pure.
 */
export function renderedMemoryLimitUpperBound(
   rendered: string,
): number | undefined {
   const match = /^(\d+(?:\.\d+)?)\s*(bytes|KiB|MiB|GiB|TiB|PiB)$/.exec(
      rendered.trim(),
   );
   if (!match) return undefined;
   const unit = RENDERED_UNITS[match[2]];
   const tenth = match[2] === "bytes" ? 0 : 0.1;
   return Math.ceil((Number(match[1]) + tenth) * unit);
}

/** Record a limit read back from DuckDB ({@link renderedMemoryLimitUpperBound}). */
export function recordRenderedDuckDBInstanceMemoryLimit(
   instance: object | undefined,
   rendered: string,
): void {
   const bytes = renderedMemoryLimitUpperBound(rendered);
   if (bytes !== undefined) record(instance, bytes);
}

/**
 * Native instances Publisher holds outside db-duckdb's cache, so outside the
 * open-instance counts (the SQL parser, the memory janitor), with the
 * `memory_limit` each opened with. Held weakly: a parser replaced after a
 * fatal error is never closed (closing under an in-flight parse crashes the
 * process), and once nothing else holds it the runtime frees it, and its
 * cap leaves the sum with it.
 */
const heldInstances = new Set<{ instance: WeakRef<object>; bytes: number }>();

/** Record that Publisher holds the native `instance`, opened with `memoryLimit`. */
export function registerHeldDuckDBInstance(
   instance: object,
   memoryLimit: string,
): void {
   try {
      heldInstances.add({
         instance: new WeakRef(instance),
         bytes: effectiveCap(duckDBByteSize(memoryLimit)),
      });
   } catch {
      // Not a size: counted at nothing rather than guessed.
   }
}

/** The caps of the native instances Publisher still holds outside db-duckdb's cache. */
export function heldDuckDBInstanceCaps(): number[] {
   const caps: number[] = [];
   for (const held of heldInstances) {
      if (held.instance.deref() === undefined) heldInstances.delete(held);
      else caps.push(held.bytes);
   }
   return caps;
}

/** The cap recorded for the native `instance`, if any. */
export function duckDBInstanceOwnCap(instance: object): number | undefined {
   return instanceOwnCaps.get(instance);
}
