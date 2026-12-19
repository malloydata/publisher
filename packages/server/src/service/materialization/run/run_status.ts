// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A run's state machine as data: which statuses are terminal, which moves
 * between statuses are admitted, and how a thrown run is classified. Pure;
 * the lifecycle writes the transitions it admits.
 */

import type { MaterializationStatus } from "../domain/types";

/**
 * The reason a run's abort carries when the server's shutdown aborted it,
 * rather than a stop, a retirement or a lapsed lease. An abort keeps its
 * first reason, so a run stopped before the shutdown stays stopped.
 */
export class ShutdownInterruptError extends Error {
   constructor() {
      super("the server shut down");
      this.name = "ShutdownInterruptError";
   }
}

/** Whether `signal` was aborted by the server's shutdown, and by nothing before it. */
export function interruptedByShutdown(
   signal: AbortSignal | undefined,
): boolean {
   return (
      signal?.aborted === true &&
      signal.reason instanceof ShutdownInterruptError
   );
}

/**
 * Classify a thrown build error as cancelled (cooperative abort) or failed.
 * A run the shutdown interrupted failed: no one asked for it to stop.
 */
export function outcomeFor(
   signal: AbortSignal | undefined,
): "failed" | "cancelled" {
   return signal?.aborted && !interruptedByShutdown(signal)
      ? "cancelled"
      : "failed";
}

export { isActiveRun } from "../domain/types";

/**
 * Allowed status transitions: PENDING → MANIFEST_ROWS_READY (tables built) →
 * MANIFEST_FILE_READY, and any active status to FAILED or CANCELLED. A
 * terminal status (`TERMINAL_RUN_STATUSES`, domain/types.ts) moves nowhere;
 * run_status.spec.ts holds the two to agreement.
 */
export const VALID_TRANSITIONS: Record<
   MaterializationStatus,
   MaterializationStatus[]
> = {
   PENDING: ["MANIFEST_ROWS_READY", "FAILED", "CANCELLED"],
   MANIFEST_ROWS_READY: ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"],
   MANIFEST_FILE_READY: [],
   FAILED: [],
   CANCELLED: [],
};
