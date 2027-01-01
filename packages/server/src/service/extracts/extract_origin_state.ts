// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The extract outcome rule (`docs/extracts.md`, Findings), for a
 * hand-written extract and a generated one alike, decided the same way
 * standalone and hosted, by a load or by the check after one. Every code an extract's load reports is about
 * one of two things ({@link LOAD_CODE_SUBJECTS}):
 *
 * - `text`: what the author wrote, or the configuration. It fails the load,
 *   whatever is bound.
 * - `origin_state`: the origin's state now. With no generation bound at the
 *   extract's current address in the manifest bound at (re)load, the
 *   extract alone is refused (its readers answer 409 `SOURCE_REFUSED` with its
 *   own `extract-*` finding) and
 *   the rest of the package loads. With one bound, the extract stays
 *   `bound`, keeps serving that generation with `finding` set and a package
 *   warning naming it. Its next build is never attempted when the finding
 *   is its column prediction's (the build plan marks it refused), and fails
 *   when its origin still cannot be reached or described. A host's manifest
 *   keeps naming the generation; a standalone run of every source that
 *   does not build it writes no entry for it, so it is refused once that
 *   manifest binds while a check still finds the finding, while one of named sources carries its entry forward
 *   unless it builds it. Only a prediction's refusal makes it a build
 *   plan `refusedSources` entry.
 *
 * A code never decided at load ({@link NEVER_AT_LOAD}) is a build's
 * failure, a notice, or a refusal the build plan makes whatever is bound.
 *
 * Pure.
 */

import type { ExtractFindingCode } from "./extract_findings";

/** What a code an extract's load reports is about, which decides what it does. */
type FindingSubject = "origin_state" | "text";

/** The codes no load decides by this rule. */
export const NEVER_AT_LOAD = [
   // A build met a value its column cannot hold: that build's failure.
   "extract-precision-lost",
   // The build plan refused a stored table the extract reads: refused
   // whatever is bound (extract_stored_upstreams.ts).
   "extract-upstream-refused",
   // A build's own failures, each carried as that build's finding.
   "extract-merge-key-not-unique",
   "extract-merge-key-null",
   "extract-generation-unconfirmed",
   "extract-build-conflict",
   "extract-origin-changed",
   // A notice: it refuses nothing.
   "extract-collation-order",
   // A package warning that names another code's refusal; never a finding.
   "extract-refused",
   // A model-text read past what its package binds: a
   // load error line or a statement's 400, never an extract's finding
   // (managed_catalog_scope.ts).
   "extract-read-out-of-scope",
] as const;

type NeverAtLoad = (typeof NEVER_AT_LOAD)[number];

/** The codes a declaration's own checks report, which are not `ExtractFindingCode`s. */
type ExtractDeclarationCode =
   | "extract-and-stored"
   | "extract-bad-value"
   | "extract-destination-unconfigured"
   | "extract-in-notebook"
   | "extract-into-invalid"
   | "extract-invalid"
   | "extract-merge-key-invalid"
   | "extract-not-query"
   | "extract-origin-unconfigured"
   | "extract-refined"
   | "extract-refinement-filters-output"
   | "extract-target-duplicate"
   | "extract-unknown-key"
   | "extract-unparseable"
   | "storage-retired";

/** Every code an extract's load may report. */
type ExtractLoadCode =
   | Exclude<ExtractFindingCode, NeverAtLoad>
   | ExtractDeclarationCode;

/** Every code an extract's load may report, by what it is about. No code is left to a default. */
export const LOAD_CODE_SUBJECTS: Readonly<
   Record<ExtractLoadCode, FindingSubject>
> = {
   "extract-origin-unreachable": "origin_state",
   "extract-origin-incompatible": "origin_state",
   "extract-type-unmapped": "origin_state",
   "extract-numeric-unconstrained": "origin_state",
   "extract-collation-unacknowledged": "origin_state",
   "extract-collation-unsupported": "origin_state",
   "extract-watermark-unsupported": "origin_state",
   "extract-and-stored": "text",
   // A second route written on an `#(extract)` line, which MOTLY reads as a
   // comment: the note-shape check reports it, not the extract reader.
   "extract-bad-value": "text",
   "extract-caller-dependent": "text",
   "extract-connection-identity-incomplete": "text",
   "extract-destination-unconfigured": "text",
   "extract-file-outside-package": "text",
   "extract-in-notebook": "text",
   "extract-into-invalid": "text",
   "extract-invalid": "text",
   "extract-merge-key-invalid": "text",
   "extract-key-not-output": "text",
   "extract-not-query": "text",
   "extract-origin-unconfigured": "text",
   "extract-origin-unsupported": "text",
   "extract-refined": "text",
   "extract-refinement-filters-output": "text",
   "extract-table-unqualified": "text",
   "extract-target-duplicate": "text",
   "storage-retired": "text",
   "extract-unknown-key": "text",
   "extract-unparseable": "text",
};

/**
 * The codes that the configuration of the environment's connections can cause, so an
 * edit of it can end them. `extract-into-invalid` is one only of an `into=` that
 * names a target: its connection is no managed database.
 */
const CONNECTION_CODES: ReadonlySet<string> = new Set<ExtractLoadCode>([
   "extract-connection-identity-incomplete",
   "extract-destination-unconfigured",
   "extract-file-outside-package",
   "extract-into-invalid",
   "extract-origin-unconfigured",
   "extract-origin-unsupported",
   "extract-table-unqualified",
]);

/** Whether an edit of the environment's connections can end each of `findings`. */
export const areOfConnections = (
   findings: readonly { code: string; into?: unknown }[],
): boolean =>
   findings.every(
      ({ code, into }) =>
         CONNECTION_CODES.has(code) &&
         (code !== "extract-into-invalid" || into !== undefined),
   );

/** What `code` is about. A code no table classifies is this server's bug. */
export function subjectOf(code: string): FindingSubject {
   const subject = (LOAD_CODE_SUBJECTS as Record<string, FindingSubject>)[code];
   if (subject === undefined) {
      throw new Error(`extract finding code ${code} is not classified`);
   }
   return subject;
}

/** The load-time finding codes that come from the origin's state. */
export const ORIGIN_STATE_CODES: ReadonlySet<ExtractFindingCode> = new Set(
   (Object.keys(LOAD_CODE_SUBJECTS) as ExtractLoadCode[]).filter(
      (c) => LOAD_CODE_SUBJECTS[c] === "origin_state",
   ) as ExtractFindingCode[],
);

/** What a finding at load does to its extract's package load. */
type LoadOutcome =
   /** The package's load fails. */
   | "fails_load"
   /** The extract keeps serving its bound generation, warned. */
   | "holds"
   /** The extract alone is refused; the package loads. */
   | "refused";

/**
 * What `finding` does at load, given whether a generation is bound at its
 * extract's current address (the module comment).
 */
export function loadOutcome(
   finding: OriginStateFinding,
   generationBound: boolean,
): LoadOutcome {
   if (subjectOf(finding.code) === "text") return "fails_load";
   return generationBound ? "holds" : "refused";
}

/** The parts of a finding the rule reads. */
interface OriginStateFinding {
   readonly code: string;
   readonly message: string;
}

/** What an extract carrying a load-time `finding` does. */
type OriginStateVerdict<F extends OriginStateFinding> =
   /** Keeps serving its bound generation, `finding` set, with a package warning. */
   | {
        readonly state: "bound";
        readonly finding: F;
        readonly warning: string;
     }
   /** Refused: readers get 409 `SOURCE_REFUSED` (its own `extract-*` finding). */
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
         warning: `[${finding.code}] ${finding.message}: it keeps serving the generation it has for now; until this is fixed a build may not replace it, and a standalone run of every source may leave it refused (docs/extracts.md, "Findings")`,
      };
   }
   return { state: "refused", finding };
}
