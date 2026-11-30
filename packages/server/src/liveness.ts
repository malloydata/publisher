// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Whether a DuckDB instance has failed in a way the process cannot recover
 * from, which `/health/liveness` reports so the pod is restarted.
 *
 * A leaf (it imports only the logger) so the DuckDB modules can mark a fault
 * and `health` read it without a cycle.
 */

import { logger } from "./logger";

/** What made the process unrecoverable: too many abandoned instances, a file instance abandoned, a drain that never ended, or a store that could not reopen. */
export type UnrecoverableSource =
   | "abandoned_cap"
   | "file_instance"
   | "drain_overdue"
   | "store";

const marked = new Set<UnrecoverableSource>();

/** Fail liveness for good. Idempotent per source, and logged once per source, naming the instance that tipped it where one is known. */
export function markUnrecoverable(
   source: UnrecoverableSource,
   instance?: number,
): void {
   if (marked.has(source)) return;
   marked.add(source);
   // The source and instance only, never a DuckDB error message, which can quote a value.
   logger.error("A DuckDB instance cannot be recovered; liveness now fails", {
      code: "duckdb_instance_unrecoverable",
      source,
      instance,
   });
}

/** Whether any source marked the process unrecoverable. */
export function livenessFault(): boolean {
   return marked.size > 0;
}

export function resetLivenessForTests(): void {
   marked.clear();
}
