// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * When a package's own DuckDB instance closes: once nothing has used it for a while.
 * The version stays in memory for good, so nothing else closes it. The next lookup
 * opens another.
 */

import { AsyncLocalStorage } from "node:async_hooks";

const IDLE_MS = 5 * 60_000;

/**
 * Runs `fn` in no query's async context. A timer keeps the context that it is set in, and
 * with it the compiled model of the query, which no memory limit would count.
 */
const outsideQueries = AsyncLocalStorage.snapshot();

export class IdleClose {
   #timer?: ReturnType<typeof setTimeout>;

   constructor(
      private readonly parts: {
         /** Whether it runs something, or holds what exists nowhere else. */
         isNeeded(): boolean;
         close(): void;
      },
   ) {}

   /** Something looks the instance up, or calls it. */
   used(): void {
      clearTimeout(this.#timer);
      this.#timer = outsideQueries(() =>
         setTimeout(() => {
            if (this.parts.isNeeded()) this.used();
            else this.parts.close();
         }, IDLE_MS),
      );
      this.#timer.unref();
   }
}
