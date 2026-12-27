// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * When a package's own DuckDB instance closes: once nothing has used it for a while.
 * The version stays in memory for good, so nothing else closes it. The next lookup
 * opens another.
 */

const IDLE_MS = 5 * 60_000;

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
      this.#timer = setTimeout(() => {
         if (this.parts.isNeeded()) this.used();
         else this.parts.close();
      }, IDLE_MS);
      this.#timer.unref();
   }
}
