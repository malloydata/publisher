// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The describe's time budget. A describe runs at load, so an origin that
 * never answers (a blackholed host, a lock it waits on, a dry run that
 * hangs) must not hold the load: past its budget the describe gives up, and
 * the extract is refused as an unreachable origin.
 */

/** How long a describe waits on its origin unless told otherwise. */
export const DEFAULT_DESCRIBE_TIMEOUT_MS = 30_000;

/**
 * How long a compile check (`compile_model`) waits on an origin to describe
 * an extract its text adds or changes: an editor waits on it, so past this
 * the extract is refused as an unreachable origin for that check, as a load
 * refuses one past {@link DEFAULT_DESCRIBE_TIMEOUT_MS}.
 */
export const WHAT_IF_DESCRIBE_TIMEOUT_MS = 5_000;

/**
 * How many extracts a load (or a compile check) describes at once. Each
 * describe's deadline starts when it starts, never while it waits its turn,
 * so a compile check against N origins that all hang takes about
 * ceil(N / 4) × {@link WHAT_IF_DESCRIBE_TIMEOUT_MS} of wall time.
 */
export const LOAD_DESCRIBE_CONCURRENCY = 4;

/** The describe ran out of time: `what` had not answered. */
export class DescribeTimeoutError extends Error {
   constructor(what: string, ms: number) {
      super(`${what} did not answer within the describe's ${ms} ms timeout`);
      this.name = "DescribeTimeoutError";
   }
}

/** A deadline every call of one describe shares. */
export class DescribeDeadline {
   private readonly at: number;

   constructor(readonly ms: number) {
      this.at = Date.now() + ms;
   }

   /** Milliseconds left before the deadline; 0 once it has passed. */
   remaining(): number {
      return Math.max(0, this.at - Date.now());
   }

   /**
    * The time left for `what`, at least 1 ms; a {@link DescribeTimeoutError}
    * naming it when the deadline has already passed, so nothing is issued
    * after it.
    */
   left(what: string): number {
      const ms = this.remaining();
      if (ms <= 0) throw new DescribeTimeoutError(what, this.ms);
      return ms;
   }

   /**
    * A rejection handler that answers `fallback` for a failed read, which
    * the caller judges, and rethrows running out of time, which it does not.
    */
   orElse<T>(fallback: T): (err: unknown) => T {
      return (err) => {
         if (err instanceof DescribeTimeoutError) throw err;
         return fallback;
      };
   }

   /**
    * `work`, or a {@link DescribeTimeoutError} naming `what` once the
    * deadline passes. The work is not cancelled; its late outcome is
    * ignored.
    */
   bound<T>(what: string, work: Promise<T>): Promise<T> {
      work.catch(() => undefined);
      const left = this.remaining();
      let timer: ReturnType<typeof setTimeout> | undefined;
      const late = new Promise<never>((_, reject) => {
         timer = setTimeout(
            () => reject(new DescribeTimeoutError(what, this.ms)),
            left,
         );
      });
      return Promise.race([work, late]).finally(() => clearTimeout(timer));
   }
}
