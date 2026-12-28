// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** A {@link CheckClock} that a spec moves by hand. */

import type { CheckClock } from "../service/inputs/connection_checks";

export class HeldClock implements CheckClock {
   /** Timers not yet due or called off. */
   timers: { at: number; then: () => void }[] = [];
   constructor(public ms = 0) {}

   now(): Date {
      return new Date(this.ms);
   }
   after(ms: number, then: () => void): () => void {
      const timer = { at: this.ms + ms, then };
      this.timers.push(timer);
      return () => void (this.timers = this.timers.filter((t) => t !== timer));
   }
   /** Moves the time on, and lets what is due run. */
   async pass(ms: number): Promise<void> {
      this.ms += ms;
      const due = this.timers.filter((t) => t.at <= this.ms);
      this.timers = this.timers.filter((t) => t.at > this.ms);
      for (const timer of due) timer.then();
      await settled();
   }
}

/** Once every promise that waits for nothing else has gone on. */
export const settled = (): Promise<void> =>
   new Promise((resolve) => setTimeout(resolve, 0));
