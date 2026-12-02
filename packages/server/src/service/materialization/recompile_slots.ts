// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The process-wide limit on served-copy recompiles an invalidation starts
 * (`BindingLifecycle.recompileServedCopies`). One storage-destination change
 * or DuckLake reopen invalidates every package and cached version at once;
 * each recompiles its judged models' copies, so without a limit they would
 * all compile together. A bind's own commit is not limited here: it is
 * already one package at a time, and a query waits on it.
 */

import { Semaphore } from "async-mutex";

/** How many packages' served copies an invalidation recompiles at once. */
export const RECOMPILE_CONCURRENCY = 2;

const slots = new Semaphore(RECOMPILE_CONCURRENCY);

/** Run `recompile` once a slot is free, freeing it however it ends. */
export function withRecompileSlot<T>(recompile: () => Promise<T>): Promise<T> {
   return slots.runExclusive(recompile);
}
