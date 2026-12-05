// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package's extract plan (`PlannedExtract`) as its loads make it: each
 * planning bounded, as a status read is, so a hung origin or destination
 * cannot stall the load. A planning that outlasts its bound leaves the plan
 * pending, not empty: reading it then throws BuildPlanRefreshingError (503,
 * Retry-After), so an orchestrated build's extract instructions, a
 * standalone run and `/build-plan` all retry rather than read the package
 * as declaring no extract. Only the latest planning lands.
 */

import { BuildPlanRefreshingError } from "../../errors";
import type { PlannedExtract } from "../materialization/domain/extract_generation";

/** How long a load waits on planning its extracts, as a status read waits (extract_status_cache.ts). */
export const EXTRACT_PLAN_TIMEOUT_MS = 10_000;

export class ExtractPlanState {
   private plan: readonly PlannedExtract[] = [];
   /** The last planning started; only its plan lands. */
   private seq = 0;
   /** Set while the latest planning outlasts its bound, until it settles. */
   private pending = false;

   constructor(
      private readonly packageName: () => string,
      /** Why a planning failed: its error, as it fails or settles late. */
      private readonly failed: (error: unknown) => void,
      private readonly timeoutMs: number = EXTRACT_PLAN_TIMEOUT_MS,
   ) {}

   /**
    * The plan; while the latest planning outlasts its bound, a
    * BuildPlanRefreshingError. A planning that failed leaves the plan it
    * replaced.
    */
   current(): readonly PlannedExtract[] {
      if (this.pending) {
         throw new BuildPlanRefreshingError(
            `The extract plan of package ${this.packageName()} is still being made: its origin or destination is slow to answer. Retry shortly.`,
         );
      }
      return this.plan;
   }

   /**
    * Plan again with `plan`, waiting at most the bound; past it the plan is
    * pending until this planning settles, unless a later one started.
    */
   async refresh(
      plan: () => Promise<readonly PlannedExtract[]>,
   ): Promise<void> {
      const seq = ++this.seq;
      const latest = () => seq === this.seq;
      let settled = false;
      const planned = Promise.resolve()
         .then(plan)
         .then(
            (made) => {
               settled = true;
               if (!latest()) return;
               this.plan = made;
               this.pending = false;
            },
            (error: unknown) => {
               settled = true;
               if (latest()) this.pending = false;
               this.failed(error);
            },
         );
      let timer: ReturnType<typeof setTimeout> | undefined;
      const bound = new Promise<"timeout">((resolve) => {
         timer = setTimeout(() => resolve("timeout"), this.timeoutMs);
         timer.unref?.();
      });
      try {
         const outcome = await Promise.race([planned, bound]);
         if (outcome === "timeout" && !settled && latest()) this.pending = true;
      } finally {
         clearTimeout(timer);
      }
   }
}
