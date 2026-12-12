// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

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
