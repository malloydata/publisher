// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { logger } from "../../logger";

/**
 * Runs jobs one at a time, in the order they were queued.
 *
 * The embedding provider's rate limit belongs to the whole process, and a
 * restart loads every package at nearly the same moment, so all embedding
 * syncs share one queue (RetrievalRegistry.embeddingSyncQueue). A job that
 * throws is logged and does not stop the jobs behind it.
 */
export class SerialQueue {
   private tail: Promise<void> = Promise.resolve();
   private waiting = 0;
   private active = 0;

   /** Queue `job`. The returned promise settles when the job has finished. */
   enqueue(job: () => Promise<void>): Promise<void> {
      this.waiting++;
      const run = this.tail
         .then(async () => {
            this.active++;
            try {
               await job();
            } finally {
               this.active--;
            }
         })
         .catch((error: unknown) => {
            logger.warn("[Embedding sync] A queued sync job failed", {
               error: error instanceof Error ? error.message : String(error),
            });
         })
         .finally(() => {
            this.waiting--;
         });
      this.tail = run;
      return run;
   }

   /**
    * Jobs running now (0 or 1): what the memory governor's stuck rule reads,
    * so a long index build is not taken for an idle process.
    */
   get running(): number {
      return this.active;
   }

   /** Jobs queued or running. */
   get size(): number {
      return this.waiting;
   }

   /** Settles when everything queued so far has finished. */
   idle(): Promise<void> {
      return this.tail;
   }
}
