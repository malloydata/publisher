// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The tries to capture one version that has no whole contract yet: when a
 * query may start the next one, and what its refused files answer until one
 * succeeds. No timer starts a try.
 *
 * In memory only, so a restart begins again: the first load after it tries,
 * and until that ends a refused file answers fixed words.
 */

import type { MissingInput } from "./capture";

const FIRST_WAIT_MS = 60_000;
const LONGEST_WAIT_MS = 24 * 60 * 60_000;

export class CaptureTries {
   #begun = 0;
   /** From when a query may start a try, in epoch milliseconds. */
   #next = 0;
   #missing: readonly MissingInput[] = [];

   /**
    * A try begins, whoever asked for it. The wait before a query may start
    * another is one minute, then twice the last, up to a day.
    */
   begin(now: Date): void {
      const wait = Math.min(FIRST_WAIT_MS * 2 ** this.#begun, LONGEST_WAIT_MS);
      this.#begun++;
      this.#next = now.getTime() + wait;
   }

   /** Whether a query at `now` starts a try. It then has begun: of many queries at once, one starts it. */
   beginForQuery(now: Date): boolean {
      if (now.getTime() < this.#next) return false;
      this.begin(now);
      return true;
   }

   /** A query may start a try at once: what the last could not read may be there now. */
   mayBeginNow(): void {
      this.#begun = 0;
      this.#next = 0;
   }

   /** A try ended with no whole capture, for want of `missing`. */
   ended(missing: readonly MissingInput[]): void {
      this.#missing = missing;
   }

   /** What the last try could not read. Empty after a restart, until one ends. */
   get missing(): readonly MissingInput[] {
      return this.#missing;
   }
}
