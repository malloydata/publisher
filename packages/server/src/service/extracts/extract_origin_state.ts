// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The extract outcome rule (`docs/extracts.md`, Findings), for a
 * hand-written extract and a generated one alike, decided at load the same
 * way standalone and hosted:
 *
 * - An author or configuration finding fails the load, whatever is bound.
 * - A finding of the origin's state fails the load when no generation is
 *   bound at the extract's current address in the manifest bound at
 *   (re)load. With one bound, the extract stays `bound`, keeps serving that
 *   generation with `finding` set and a package warning naming it, and the
 *   next build fails without changing what serves.
 * - An origin that cannot be reached never fails the load: with nothing
 *   bound the extract is refused alone (its readers answer 409
 *   `EXTRACT_REFUSED`), and with a generation bound it holds.
 *
 * Six codes are origin-state: an origin that answered without what the
 * query reads, a column retyped to a type no stored type holds, a numeric
 * that lost its fixed scale, text recollated to compare differently,
 * acknowledgeably or not, and a watermark retyped to one an incremental
 * extract cannot bound exactly. `extract-precision-lost` is not among them:
 * it is a build failure, never a load finding.
 *
 * Pure.
 */

import type { components } from "../../api";

/** The contract's finding codes (`ExtractFindingCode`). */
export type ExtractFindingCode = components["schemas"]["ExtractFindingCode"];

/** The load-time finding codes that come from the origin's state: each outlives a bound generation. */
export const ORIGIN_STATE_CODES: ReadonlySet<ExtractFindingCode> = new Set([
   "extract-origin-unreachable",
   "extract-origin-incompatible",
   "extract-type-unmapped",
   "extract-numeric-unconstrained",
   "extract-collation-unacknowledged",
   "extract-collation-unsupported",
   "extract-watermark-unsupported",
]);

/** What a finding at load does to its extract's package load. */
export type LoadOutcome =
   /** The package's load fails. */
   | "fails_load"
   /** The extract keeps serving its bound generation, warned. */
   | "holds"
   /** The extract alone is refused; the package loads. */
   | "refused";

/**
 * What `finding` does at load, given whether a generation is bound at its
 * extract's current address (the module comment). A code this module does
 * not know is an author's finding, and fails the load.
 */
export function loadOutcome(
   finding: OriginStateFinding,
   generationBound: boolean,
): LoadOutcome {
   if (ORIGIN_STATE_CODES.has(finding.code as ExtractFindingCode)) {
      if (generationBound) return "holds";
      return finding.code === "extract-origin-unreachable"
         ? "refused"
         : "fails_load";
   }
   return "fails_load";
}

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
