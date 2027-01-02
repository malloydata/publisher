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

import { AsyncLocalStorage } from "async_hooks";
import { BuildPlanRefreshingError } from "../../errors";
import { within } from "../core/deadline";
import type { PlannedExtract } from "./domain/extract_generation";

/** Work started inside a request that outlives it runs in none of the request's scopes. */
const outside = AsyncLocalStorage.snapshot();

/** How long after an undecided plan the next is tried, doubling to the most. */
const AGAIN_AFTER_MS = 5_000;
const AGAIN_AT_MOST_MS = 60_000;

/** How long a load waits on planning its extracts, as a status read waits (extract_status_cache.ts). */
const EXTRACT_PLAN_TIMEOUT_MS = 10_000;

export class ExtractPlanState {
   private plan: readonly PlannedExtract[] = [];
   /** The last planning started; only its plan lands. */
   private seq = 0;
   /** Set while the latest planning outlasts its bound, until it settles. */
   private pending = false;
   /** Whether a plan has landed, and whether the last planning failed. */
   private landed = false;
   private hasFailed = false;
   /** When {@link again} may next plan, and how long it then waits. */
   private againAt = 0;
   private againAfterMs = AGAIN_AFTER_MS;
   /** The planning under way that leaves the plan in force until it lands. */
   private underway: Promise<void> | undefined;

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

   /** The last plan that landed, also while a later one is made. */
   get last(): readonly PlannedExtract[] | undefined {
      return this.landed ? this.plan : undefined;
   }

   /**
    * Whether a load's or a refresh's planning failed and none landed since:
    * the plan in force, if any, is of before.
    */
   get lastFailed(): boolean {
      return this.hasFailed;
   }

   /** Whether the latest planning outran its bound and goes on. */
   get isPending(): boolean {
      return this.pending;
   }

   /** Whether the plan in force is the last one started, and leaves nothing open. */
   get isDecided(): boolean {
      return (
         this.landed &&
         !this.hasFailed &&
         !this.pending &&
         !this.plan.some((p) => p.refusal?.undecided)
      );
   }

   /** Whether no plan is in force because its planning failed. */
   get failedFirst(): boolean {
      return this.hasFailed && !this.landed;
   }

   /**
    * Plan again with `plan` in the background, one at a time and ever less
    * often: what a plan left undecided, or a planning that failed, ends
    * without a load. The plan in force stays until this one lands.
    */
   again(
      plan: () => Promise<readonly PlannedExtract[]>,
      landed: () => Promise<void> = async () => {},
   ): void {
      if (this.pending || this.underway || Date.now() < this.againAt) return;
      this.againAt = Infinity;
      void this.start(plan, landed).finally(() => {
         this.againAt = Date.now() + this.againAfterMs;
         this.againAfterMs = Math.min(this.againAfterMs * 2, AGAIN_AT_MOST_MS);
      });
   }

   /**
    * What the plan leaves undecided, or a planning that failed left as it was,
    * planned again before a run, which waits at most the bound. Past it the
    * plan stays in force, so the run goes on without what is undecided. A
    * planning that is under way is the one waited for.
    */
   async settle(
      plan: () => Promise<readonly PlannedExtract[]>,
      landed: () => Promise<void>,
   ): Promise<void> {
      if (this.pending) return;
      if (this.isDecided) return;
      const planning = this.underway ?? this.start(plan, landed);
      await within(planning, this.timeoutMs, () => undefined, { unref: true });
   }

   private start(
      plan: () => Promise<readonly PlannedExtract[]>,
      landed: () => Promise<void>,
   ): Promise<void> {
      const seq = ++this.seq;
      const planning: Promise<void> = outside(async () => {
         const made = await plan();
         if (seq !== this.seq) return;
         this.land(made);
         void landed().catch(this.failed);
      })
         .catch(this.failed)
         .finally(() => {
            if (this.underway === planning) this.underway = undefined;
         });
      this.underway = planning;
      return planning;
   }

   private land(made: readonly PlannedExtract[]): void {
      this.plan = made;
      this.landed = true;
      this.hasFailed = false;
   }

   /**
    * Plan again with `plan`, waiting at most the bound; past it the plan is
    * pending until this planning settles, unless a later one started.
    */
   async refresh(
      plan: () => Promise<readonly PlannedExtract[]>,
      /** Called once this planning's plan is in force, within the bound or after it. */
      landed: () => void = () => {},
   ): Promise<void> {
      const seq = ++this.seq;
      // It is of the package as it was.
      this.underway = undefined;
      const latest = () => seq === this.seq;
      let settled = false;
      const planned = Promise.resolve()
         .then(plan)
         .then(
            (made) => {
               settled = true;
               if (!latest()) return;
               this.land(made);
               this.pending = false;
               landed();
            },
            (error: unknown) => {
               settled = true;
               if (latest()) {
                  this.pending = false;
                  this.hasFailed = true;
               }
               this.failed(error);
            },
         );
      const outcome = await within(planned, this.timeoutMs, () => "timeout", {
         unref: true,
      });
      if (outcome === "timeout" && !settled && latest()) this.pending = true;
   }
}
