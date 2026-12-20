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
 * Retried until {@link TransientRetryPolicy.windowMs} has passed since the
 * first failure (5 minutes: long enough for a Postgres restart or a
 * failover), then given up, so a misconfiguration that reads as transient
 * (a wrong port is `ECONNREFUSED`) stops being retried and is reported with
 * the attempts it took and its last error.
 */

import { assertTestSeam } from "../../test_seam";
import { outsideAnyLoad } from "../sessions/package_load_deadline";
export interface TransientRetryPolicy {
   firstDelayMs: number;
   maxDelayMs: number;
   /** How long after the first failure a failure is final. */
   windowMs: number;
   /** The clock the window is read on. */
   now: () => number;
}

const DEFAULT_POLICY: TransientRetryPolicy = {
   firstDelayMs: 2_000,
   maxDelayMs: 60_000,
   windowMs: 5 * 60_000,
   now: () => Date.now(),
};

let override: Partial<TransientRetryPolicy> | undefined;

export function transientRetryPolicy(): TransientRetryPolicy {
   return { ...DEFAULT_POLICY, ...override };
}

/** Visible for tests: shorter waits, a shorter window, a clock; undefined restores. */
export function setTransientRetryPolicyForTesting(
   policy: Partial<TransientRetryPolicy> | undefined,
): void {
   assertTestSeam("setTransientRetryPolicyForTesting");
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

/**
 * Where one piece of work a transient error stopped stands: how many
 * attempts failed, the last one's error, and whether the retry window has
 * passed (`exhausted`), after which nothing is retried in the background and
 * the failure is reported (`/status` `loadErrors`, `transient: true`).
 */
export interface TransientFailure {
   attempts: number;
   /** When the first attempt failed, on the policy's clock. */
   firstFailedAt: number;
   /** The last attempt's error, redacted. */
   lastError: string;
   /** The last attempt's error itself, which a read in the backoff answers. */
   lastErrorObject: unknown;
   /** When the last attempt failed. */
   failedAt: string;
   exhausted: boolean;
}

/** A transient failure with its background retry's timer, while one is armed. */
export type TransientRetryEntry = TransientFailure & {
   timer?: ReturnType<typeof setTimeout>;
};

/**
 * Where the records live: a map of the retries' own, or the environment's
 * version slots (docs/design/server-domain.md §1.5), each holding its work's.
 */
export interface TransientRetryStore {
   get(key: string): TransientRetryEntry | undefined;
   set(key: string, entry: TransientRetryEntry): void;
   delete(key: string): void;
   entries(): Iterable<[string, TransientRetryEntry]>;
}

/**
 * The transient failures of one environment's work, by key (a first load,
 * a version's rebind, a manifest bind), each with its background retry.
 * Owns the timers: {@link close} stops every one, and none is armed after.
 */
export class TransientRetries {
   private closed = false;

   constructor(
      private readonly redact: (message: string) => string,
      private readonly entries: TransientRetryStore = new Map(),
   ) {}

   /**
    * Record that `key`'s latest attempt failed with the transient `error`.
    * Within the retry window, `retry` runs after the backoff (it starts the
    * next attempt, which reports back here); once the window has passed,
    * the record is exhausted and kept until {@link succeeded} or
    * {@link forget}.
    */
   failed(key: string, error: unknown, retry: () => void): TransientFailure {
      const previous = this.entries.get(key);
      if (previous?.timer) clearTimeout(previous.timer);
      const policy = transientRetryPolicy();
      const now = policy.now();
      const attempts = (previous?.attempts ?? 0) + 1;
      const firstFailedAt = previous?.firstFailedAt ?? now;
      const exhausted = now - firstFailedAt >= policy.windowMs;
      const entry: TransientRetryEntry = {
         attempts,
         firstFailedAt,
         lastError: this.redact(
            error instanceof Error ? error.message : String(error),
         ),
         lastErrorObject: error,
         failedAt: new Date().toISOString(),
         exhausted,
      };
      if (!exhausted && !this.closed) {
         // Outside the failed attempt's load: the retry is a load of its
         // own, with a fresh deadline, never the expired or aborted one.
         const timer = outsideAnyLoad(() =>
            setTimeout(() => {
               if (this.entries.get(key) !== entry) return;
               entry.timer = undefined;
               retry();
            }, transientRetryDelayMs(attempts)),
         );
         timer.unref?.();
         entry.timer = timer;
      }
      this.entries.set(key, entry);
      return entry;
   }

   /** `key`'s work succeeded, or failed for a reason that is not transient. */
   succeeded(key: string): void {
      this.forget(key);
   }

   forget(key: string): void {
      const entry = this.entries.get(key);
      if (entry?.timer) clearTimeout(entry.timer);
      this.entries.delete(key);
   }

   get(key: string): TransientFailure | undefined {
      return this.entries.get(key);
   }

   /** Whether a background retry of `key` is armed now. */
   pending(key: string): boolean {
      return this.entries.get(key)?.timer !== undefined;
   }

   /** Every exhausted record, by key. */
   exhausted(): [string, TransientFailure][] {
      return [...this.entries.entries()].filter(([, entry]) => entry.exhausted);
   }

   close(): void {
      this.closed = true;
      for (const [key] of [...this.entries.entries()]) this.forget(key);
   }
}
