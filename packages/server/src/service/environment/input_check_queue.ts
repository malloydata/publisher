// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The queue the background checks of versions' inputs run through
 * (docs/inputs.md, §4): which versions wait, and how many are checked at
 * once, in all and per connection, so versions reading a connection that
 * does not answer leave the others a place. In arrival order among those
 * that can start. It takes no lock, and nothing in it outlives the process:
 * a restart checks each version once it is loaded.
 */

import { trackBackgroundWork } from "../core/background_work";

interface WaitingCheck {
   /** The connections it reads, asked each time it could start. */
   connections: () => ReadonlySet<string>;
   /** Never rejects. */
   run: () => Promise<void>;
}

export class InputCheckQueue {
   readonly #waiting = new Map<string, WaitingCheck>();
   readonly #reading = new Map<string, number>();
   #running = 0;

   constructor(readonly limits: { total: number; perConnection: number }) {}

   isWaiting(key: string): boolean {
      return this.#waiting.has(key);
   }

   /** Queue a check under `key`; one already waiting under it stands for both. */
   add(key: string, check: WaitingCheck): void {
      if (this.#waiting.has(key)) return;
      this.#waiting.set(key, check);
      // Never inside the caller, which may still be installing the copy.
      void Promise.resolve().then(() => this.#startNext());
   }

   #startNext(): void {
      for (const [key, check] of this.#waiting) {
         if (this.#running >= this.limits.total) return;
         const connections = [...check.connections()];
         if (
            connections.some(
               (name) =>
                  (this.#reading.get(name) ?? 0) >= this.limits.perConnection,
            )
         ) {
            continue;
         }
         this.#waiting.delete(key);
         this.#hold(connections, 1);
         // Counted as work only now: one that waits holds nothing.
         void trackBackgroundWork(check.run).finally(() => {
            this.#hold(connections, -1);
            this.#startNext();
         });
      }
   }

   #hold(connections: readonly string[], by: 1 | -1): void {
      this.#running += by;
      for (const name of connections) {
         const reading = (this.#reading.get(name) ?? 0) + by;
         if (reading === 0) this.#reading.delete(name);
         else this.#reading.set(name, reading);
      }
   }
}
