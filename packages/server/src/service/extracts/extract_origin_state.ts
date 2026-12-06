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
 * among them: it is a build failure, never a load finding.
 *
 * Owned by phase 1 (#2197), whose binder applies it (extract_binding.ts);
 * the one implementation every origin stream calls.
 *
 * Pure.
 */

import type { components } from "../../api";

/** The contract's finding codes (`ExtractFindingCode`). */
export type ExtractFindingCode = components["schemas"]["ExtractFindingCode"];

/** The load-time finding codes that can come from the origin's state. */
export const ORIGIN_STATE_CODES: ReadonlySet<ExtractFindingCode> = new Set([
   "extract-origin-unreachable",
   "extract-origin-incompatible",
   "extract-type-unmapped",
   "extract-numeric-unconstrained",
   "extract-collation-unacknowledged",
   "extract-collation-unsupported",
]);

/** The parts of a finding the rule reads. */
export interface OriginStateFinding {
   readonly code: string;
   readonly message: string;
}

/** What an extract carrying a load-time `finding` does. */
export type OriginStateVerdict<F extends OriginStateFinding> =
   /** Keeps serving its bound generation, `finding` set, with a package warning. */
   | {
        readonly state: "bound";
        readonly finding: F;
        readonly warning: string;
     }
   /** Refused: readers get 409 `EXTRACT_REFUSED`. */
   | { readonly state: "refused"; readonly finding: F };

/**
 * What an extract carrying the load-time `finding` does, given whether a
 * generation is bound at its current address in the manifest bound at
 * (re)load. `warning` is the package warning's text, after its
 * `<file>:<line>: ` prefix.
 */
export function originStateVerdict<F extends OriginStateFinding>(
   finding: F,
   generationBound: boolean,
): OriginStateVerdict<F> {
   if (
      generationBound &&
      ORIGIN_STATE_CODES.has(finding.code as ExtractFindingCode)
   ) {
      return {
         state: "bound",
         finding,
         warning: `[${finding.code}] ${finding.message}: it keeps serving the generation it has, and its next build fails until this is fixed`,
      };
   }
   return { state: "refused", finding };
}
