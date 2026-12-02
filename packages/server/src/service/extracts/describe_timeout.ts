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

   /**
    * `work`, or a {@link DescribeTimeoutError} naming `what` once the
    * deadline passes. The work is not cancelled; its late outcome is
    * ignored.
    */
   bound<T>(what: string, work: Promise<T>): Promise<T> {
      work.catch(() => undefined);
      const left = Math.max(0, this.at - Date.now());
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
