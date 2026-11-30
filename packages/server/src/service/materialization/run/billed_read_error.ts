// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The failure of a `storage=` build whose warehouse read ran and was billed
 * and whose rows were not captured ({@link BilledReadNotCapturedError}):
 * thrown by the BigQuery passthrough, classed `billed_read_lost` by the run's
 * telemetry. A leaf, so the two never import each other.
 */

/**
 * A build failed AFTER its warehouse read had run and been billed.
 *
 * Everything else this path throws happens before anything is charged. Here the
 * rows live in an anonymous table the build could not locate, so a retry pays
 * for the same read twice: treat it as an operator decision, not something to
 * re-drive automatically. Without the job record there are no rows to capture,
 * so this fails the build rather than degrading to "no cost".
 */
export class BilledReadNotCapturedError extends Error {
   constructor(message: string, options?: { cause?: unknown }) {
      super(message, options);
      this.name = "BilledReadNotCapturedError";
   }
}
