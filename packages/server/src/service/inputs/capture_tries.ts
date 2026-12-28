// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The tries to capture one version that has no whole contract yet: when a
 * query may start the next one, and what its refused files answer until one
 * succeeds. After a start, `HeldVersions.captureAway` tries by itself for a while.
 *
 * In memory only, so a restart begins again: the first load after it tries,
 * and until that ends a refused file answers fixed words.
 */

import type { MissingInput } from "./capture";

const FIRST_WAIT_MS = 60_000;
const LONGEST_WAIT_MS = 24 * 60 * 60_000;
/** Where a database did not answer: it may at any time, without an edit. */
const LONGEST_WAIT_AWAY_MS = 5 * 60_000;

export class CaptureTries {
   #begun = 0;
   #begunAt = 0;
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
      this.#begunAt = now.getTime();
      this.#next = now.getTime() + wait;
   }

   /** Whether a query at `now` starts a try. It then has begun: of many queries at once, one starts it. */
   beginForQuery(now: Date): boolean {
      if (now.getTime() < this.#next) return false;
      this.begin(now);
      return true;
   }

   /** The try that began last found a database away: a query waits 5 minutes at most. */
   foundAway(): void {
      this.#next = Math.min(this.#next, this.#begunAt + LONGEST_WAIT_AWAY_MS);
   }

   /** The next try begins in `ms`, by itself or by a query then. */
   nextIn(ms: number, now: Date): void {
      this.#next = now.getTime() + ms;
   }

   secondsToNext(now: Date): number {
      return Math.max(0, Math.ceil((this.#next - now.getTime()) / 1000));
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
