// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What the whole process could not recover from: the store. `/health/liveness`
 * fails on it, so the pod restarts. A connection only a restart reopens is not
 * here: strict liveness reads the held-down connections
 * (duckdb_instance_sharing.ts), the same record `/status` lists.
 *
 * A leaf (it imports only the logger) so the store can mark a fault and
 * `health` read it without a cycle.
 */

import { logger } from "./logger";

/** What could not be recovered. */
export type UnrecoverableSource = "store";

/** Whose fault it is: the whole process. */
export type UnrecoverableScope = "process";

let storeUnrecoverable = false;

/** Mark the store unrecoverable for good. Idempotent, and logged once. */
export function markUnrecoverable(source: UnrecoverableSource): void {
   if (storeUnrecoverable) return;
   storeUnrecoverable = true;
   // The source only, never a DuckDB error message, which can quote a value.
   logger.error(
      "Publisher's own database cannot be recovered; liveness now fails",
      { code: "duckdb_instance_unrecoverable", source, scope: "process" },
   );
}

export function unrecoverableScope(): UnrecoverableScope | undefined {
   return storeUnrecoverable ? "process" : undefined;
}

export function resetLivenessForTests(): void {
   storeUnrecoverable = false;
}
