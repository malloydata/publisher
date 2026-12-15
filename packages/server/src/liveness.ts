// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Whether the store, the one fault that takes the whole process down, could
 * not be recovered: `/health/liveness` fails on it, so the pod restarts. A
 * connection only a restart reopens is not here: strict liveness reads the
 * same list `/status` reports (`unrecoverable`, environment_store.ts).
 *
 * A leaf (it imports only the logger) so the store can mark a fault and
 * `health` read it without a cycle.
 */

import { logger } from "./logger";
import { assertTestSeam } from "./test_seam";

let storeUnrecoverable = false;

/** Mark the store unrecoverable for good. Idempotent, and logged once. */
export function markStoreUnrecoverable(): void {
   if (storeUnrecoverable) return;
   storeUnrecoverable = true;
   // A code only, never a DuckDB error message, which can quote a value.
   logger.error(
      "Publisher's own database cannot be recovered; liveness now fails",
      {
         code: "store_unrecoverable",
         source: "store",
         scope: "process",
      },
   );
}

export function isStoreUnrecoverable(): boolean {
   return storeUnrecoverable;
}

export function resetLivenessForTests(): void {
   assertTestSeam("resetLivenessForTests");
   storeUnrecoverable = false;
}
