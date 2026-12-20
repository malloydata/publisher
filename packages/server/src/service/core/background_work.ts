// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { errorCodeOf } from "../../error_code";
import { logger } from "../../logger";
import { locks } from "../locks";

/**
 * Package work that holds no query slot and no package-load entry: dry-run
 * publishes, build-plan re-derivations and manifest binds (which can
 * recompile a package's models). The memory governor's stuck rule reads the
 * count, so a process doing any of it is never taken for idle.
 */
let running = 0;

/** How many pieces of background package work are running now. */
export function backgroundWorkInFlight(): number {
   return running;
}

/** Run `fn` counted as background work until it settles, however it settles. */
export async function trackBackgroundWork<T>(fn: () => Promise<T>): Promise<T> {
   running += 1;
   try {
      return await fn();
   } finally {
      running -= 1;
   }
}

/**
 * Run `fn` once `after` settles successfully, counted as background work
 * while it runs (never while it waits): the spawn for work that must wait
 * for initialization, such as a reclaim the boot leaves owed. A failure of
 * `after` runs nothing; a failure of `fn` is logged
 * by its code (never its message or stack).
 */
export function trackBackgroundWorkAfter(
   after: Promise<unknown>,
   fn: () => Promise<unknown>,
): void {
   locks.detach(() =>
      after.then(
         () =>
            trackBackgroundWork(fn).catch((error: unknown) =>
               logger.warn("Background work failed", {
                  code: errorCodeOf(error),
               }),
            ),
         () => undefined,
      ),
   );
}
