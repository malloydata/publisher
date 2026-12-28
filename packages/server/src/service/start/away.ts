// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { logger } from "../../logger";

/** For how long, in all, one round asks a connection how it compares strings. */
const STRINGS_BUDGET_MS = 15_000;

interface Budget {
   end: AbortController;
   leftMs: number;
   /** How many ask now. The time that any does is spent once. */
   asking: number;
   stop(): void;
}

/**
 * The connections, by environment and name, that did not answer a bind of one
 * round. The others of the round do not wait for them again, also where only the
 * one table that was asked for did not answer: a start waits for none for long.
 */
export class Away {
   /** With whether an answer may come soon. */
   readonly #names = new Map<string, boolean>();
   readonly #budgets = new Map<string, Budget>();

   constructor(private readonly stringsMs = STRINGS_BUDGET_MS) {}

   get size(): number {
      return this.#names.size;
   }
   has(connection: string): boolean {
      return this.#names.has(connection);
   }
   /** Whether it had no room, or did not answer in time, rather than failed. */
   isForNow(connection: string): boolean {
      return this.#names.get(connection) === true;
   }
   add(connection: string, isForNow: boolean): void {
      this.#names.set(connection, isForNow);
   }

   /**
    * What `ask` gives, which asks `connection` how it compares strings. Undefined once
    * the round has asked it for as long as it may. Its signal ends it at that moment.
    */
   async strings<T>(
      connection: string,
      ask: (signal: AbortSignal) => Promise<T>,
   ): Promise<T | undefined> {
      let budget = this.#budgets.get(connection);
      if (!budget) {
         budget = {
            end: new AbortController(),
            leftMs: this.stringsMs,
            asking: 0,
            stop: () => {},
         };
         this.#budgets.set(connection, budget);
      }
      const { signal } = budget.end;
      if (this.has(connection) || signal.aborted) return undefined;
      if (budget.asking++ === 0) this.#spend(connection, budget);
      try {
         return await ask(signal);
      } finally {
         if (--budget.asking === 0) budget.stop();
      }
   }

   #spend(connection: string, budget: Budget): void {
      const began = performance.now();
      const timer = setTimeout(() => {
         logger.warn(
            "A connection did not say in time how it compares strings; a later try asks again",
            { connection: JSON.parse(connection), waitedMs: this.stringsMs },
         );
         budget.end.abort(new Error("It did not answer in time."));
      }, budget.leftMs);
      budget.stop = () => {
         clearTimeout(timer);
         budget.leftMs -= performance.now() - began;
      };
   }
}
