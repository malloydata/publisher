// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The origin-state rule (settled 29; `docs/extracts.md`, Findings): a
 * load-time finding that comes from the origin's state rather than the
 * author's text does not refuse an extract that has a generation bound at
 * its current address in the manifest bound at (re)load. The extract stays
 * `bound`, keeps serving that generation with `finding` set and a package
 * warning naming it, and the next build fails without changing what serves.
 * With no generation bound it refuses the extract. Every other finding
 * refuses the extract whatever is bound.
 *
 * Five codes are origin-state, all from the load-time describe: an origin
 * that cannot be reached, a column retyped to a type no stored type holds, a
 * numeric that lost its fixed scale, and text recollated to compare
 * differently, acknowledgeably or not. `extract-precision-lost` is not
 * among them: it is a build failure, never a load finding
 * (snowflake_extract_read.ts).
 *
 * Owned by phase 1 (#2197), whose binder applies it at (re)load; it is here
 * only until #2197 carries it, and is the one implementation either should
 * call.
 *
 * Pure.
 */

import type { ExtractFinding, ExtractFindingCode } from "./extract_findings";

/** The load-time finding codes that can come from the origin's state. */
export const ORIGIN_STATE_CODES: ReadonlySet<ExtractFindingCode> = new Set([
   "extract-origin-unreachable",
   "extract-type-unmapped",
   "extract-numeric-unconstrained",
   "extract-collation-unacknowledged",
   "extract-collation-unsupported",
]);

/** What an extract carrying a load-time `finding` does. */
export type OriginStateVerdict =
   /** Keeps serving its bound generation, `finding` set, with a package warning. */
   | {
        readonly state: "bound";
        readonly finding: ExtractFinding;
        readonly warning: string;
     }
   /** Refused: readers get 409 `EXTRACT_REFUSED`. */
   | { readonly state: "refused"; readonly finding: ExtractFinding };

/**
 * What an extract carrying the load-time `finding` does, given whether a
 * generation is bound at its current address in the manifest bound at
 * (re)load.
 */
export function originStateVerdict(
   finding: ExtractFinding,
   generationBound: boolean,
): OriginStateVerdict {
   if (generationBound && ORIGIN_STATE_CODES.has(finding.code)) {
      return {
         state: "bound",
         finding,
         warning: `[${finding.code}] ${finding.message}: it keeps serving the generation it has, and its next build fails until this is fixed`,
      };
   }
   return { state: "refused", finding };
}
