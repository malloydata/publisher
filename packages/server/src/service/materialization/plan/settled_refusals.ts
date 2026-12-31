// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The plan's refusal records as they leave the planner: each says what a query
 * on its source gets under the declared fallback (domain/never_live.ts).
 *
 * Pure: it returns a new plan and changes none.
 */

import { heldMessage, heldRefused } from "../domain/never_live";
import type { BuildPlan } from "../domain/types";

/**
 * `plan` with what each refusal record says made true: a held one's message says that
 * its queries are never answered live, in place of its finding's words, which say that
 * they are; and `neverLive` is on none that is answered live though declared `refuse`.
 */
export function settledRefusals<
   P extends Pick<BuildPlan, "refusedSources"> | null,
>(plan: P, heldRollups: Readonly<Record<string, unknown>>): P {
   if (!plan?.refusedSources) return plan;
   const refusedSources = Object.fromEntries(
      Object.entries(plan.refusedSources).map(([id, refused]) => {
         if (refused.reason === "connection_cannot_hold_table") {
            const { neverLive: _live, ...rest } = refused;
            return [id, rest];
         }
         return [
            id,
            heldRefused(refused, Object.hasOwn(heldRollups, id))
               ? { ...refused, message: heldMessage(refused) }
               : refused,
         ];
      }),
   );
   return { ...plan, refusedSources };
}
