// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * How often, and how far apart, work a transient database error stopped is
 * tried again in the background: a first load, a version's rebind from the
 * store, a manifest bind, and the read of an upstream table a refresh could
 * not read (see `transient_database_errors.ts` for what is transient). Each
 * wait doubles from {@link TransientRetryPolicy.firstDelayMs} up to
 * {@link TransientRetryPolicy.maxDelayMs}, with jitter so the packages one
 * outage stopped do not all come back at the same instant.
 *
 * Bounded, so a misconfiguration that reads as transient (a wrong port is
 * `ECONNREFUSED`) stops being retried and is reported with the attempts it
 * took and its last error.
 */
export interface TransientRetryPolicy {
   /** Attempts in all, the first included. */
   maxAttempts: number;
   firstDelayMs: number;
   maxDelayMs: number;
}

const DEFAULT_POLICY: TransientRetryPolicy = {
   maxAttempts: 5,
   firstDelayMs: 2_000,
   maxDelayMs: 60_000,
};

/**
 * Attempts at reading an upstream table a refresh could not read. More than
 * a load's, since each is one schema read and the stored tables keep serving
 * meanwhile; after the last, the next reload or rebind reads it again.
 */
export const UPSTREAM_REREAD_ATTEMPTS = 10;

let override: Partial<TransientRetryPolicy> | undefined;

export function transientRetryPolicy(): TransientRetryPolicy {
   return { ...DEFAULT_POLICY, ...override };
}

/** Visible for tests: shorter waits or fewer attempts; undefined restores. */
export function setTransientRetryPolicyForTesting(
   policy: Partial<TransientRetryPolicy> | undefined,
): void {
   override = policy;
}

/** The wait before attempt `attempt + 1`, after `attempt` failed (1-based). */
export function transientRetryDelayMs(attempt: number): number {
   const { firstDelayMs, maxDelayMs } = transientRetryPolicy();
   const ceiling = Math.min(
      maxDelayMs,
      firstDelayMs * 2 ** Math.max(0, attempt - 1),
   );
   return ceiling / 2 + Math.random() * (ceiling / 2);
}
