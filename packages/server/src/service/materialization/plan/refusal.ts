// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The one shape of a planner's refusal, whichever mechanism declared the
 * table, the one table of each mechanism's route and codes, and the one
 * reading of a refusal as a package finding. Every planner that refuses a
 * declaration (`#(materialize)`, `#(rollup)`, a persisted view or named
 * query) returns a {@link PlanRefusal}; the plan reads each through
 * {@link refusalFinding}, and anything that names a mechanism's code reads
 * it through {@link refusalCodesOf}.
 *
 * Pure.
 */

import {
   MATERIALIZE_INVALID_CODE,
   MATERIALIZE_NOT_BUILT_CODE,
   MATERIALIZE_QUERY_INVALID_CODE,
   MATERIALIZE_QUERY_NOT_BUILT_CODE,
   MATERIALIZE_VIEW_INVALID_CODE,
   MATERIALIZE_VIEW_NOT_BUILT_CODE,
   PERSIST_INVALID_CODE,
   PERSIST_NOT_BUILT_CODE,
   PERSIST_QUERY_INVALID_CODE,
   PERSIST_VIEW_INVALID_CODE,
   ROLLUP_INVALID_CODE,
   ROLLUP_NOT_BUILT_CODE,
   type PackageAnnotationFinding,
   type RefusalKey,
} from "../../core/annotations/annotation_reader";
import { type TableOrigin, viewSubject } from "../domain/table_plans";
import type { RefusedReason } from "../domain/types";
import type { DocumentLocation } from "@malloydata/malloy";

/** A refusal record's key. */
export function refusalKey(
   sourceID: string,
   name: string,
   reason: RefusedReason,
   tier: RefusalKey["tier"],
): RefusalKey {
   return { sourceID, name, tier, reason };
}

/** The warning code of a `#@ persist` view that is not built, or not served. */
export const PERSIST_VIEW_NOT_BUILT = "persist-view-not-built";

/** The warning code of a `#@ persist` named query that is not built. */
export const PERSIST_QUERY_NOT_BUILT = "persist-query-not-built";

/** A mechanism's route and its two refusal codes. */
export interface RefusalCodes {
   /** The annotation route its findings are on. */
   route: string;
   /** A valid declaration's code when it is not built (`unservable`). */
   notBuilt: string;
   /** An invalid declaration's code (`malformed`). */
   invalid: string;
}

/**
 * Each mechanism's codes: by its origin, and a view's or a named query's by
 * the spelling its author declared it with too.
 */
const CODES: Readonly<
   Record<
      TableOrigin | "persist" | "materialize view" | "materialize query",
      RefusalCodes
   >
> = {
   persist: {
      route: "@",
      notBuilt: PERSIST_NOT_BUILT_CODE,
      invalid: PERSIST_INVALID_CODE,
   },
   materialize: {
      route: "materialize",
      notBuilt: MATERIALIZE_NOT_BUILT_CODE,
      invalid: MATERIALIZE_INVALID_CODE,
   },
   rollup: {
      route: "rollup",
      notBuilt: ROLLUP_NOT_BUILT_CODE,
      invalid: ROLLUP_INVALID_CODE,
   },
   view: {
      route: "@",
      notBuilt: PERSIST_VIEW_NOT_BUILT,
      invalid: PERSIST_VIEW_INVALID_CODE,
   },
   query: {
      route: "@",
      notBuilt: PERSIST_QUERY_NOT_BUILT,
      invalid: PERSIST_QUERY_INVALID_CODE,
   },
   "materialize view": {
      route: "materialize",
      notBuilt: MATERIALIZE_VIEW_NOT_BUILT_CODE,
      invalid: MATERIALIZE_VIEW_INVALID_CODE,
   },
   "materialize query": {
      route: "materialize",
      notBuilt: MATERIALIZE_QUERY_NOT_BUILT_CODE,
      invalid: MATERIALIZE_QUERY_INVALID_CODE,
   },
};

/**
 * The route and codes of a table `origin` declared: a view's or a query's in
 * the spelling its author wrote (`spelling`), every other mechanism's in its
 * own.
 */
export function refusalCodesOf(
   origin: TableOrigin | "persist",
   spelling?: "materialize",
): RefusalCodes {
   return spelling && (origin === "view" || origin === "query")
      ? CODES[`materialize ${origin}`]
      : CODES[origin];
}

/** The mechanism a `*-not-built` warning code names, if it names one. */
export function originOfNotBuiltCode(code: string): TableOrigin | undefined {
   const found = Object.entries(CODES).find(([, c]) => c.notBuilt === code);
   if (found?.[0] === "persist") return "materialize";
   return found?.[0].replace(/^materialize (?=view|query)/, "") as
      | TableOrigin
      | undefined;
}

/**
 * How a refused declaration ends: `malformed`, an invalid declaration, fails
 * the publish and the load under its code, carrying `whenRelaxed` as its
 * record; `refused`, a valid one Publisher refuses alone, serves live and is
 * recorded in `refusedSources` under its key.
 */
export type RefusalOutcome =
   | { malformed: string; whenRelaxed?: RefusalKey }
   | { refused: RefusalKey };

/** A declaration a planner would not build, whatever mechanism declared it. */
export type PlanRefusal = {
   /**
    * Why. A rollup's is its whole message: its wording names the measure and
    * grain where each sentence needs them.
    */
   reason: string;
   outcome: RefusalOutcome;
   /** Where the declaration is written, when it was read from a note. */
   at?: DocumentLocation;
} & (
   | { kind: "materialize"; sourceName: string; sourceID: string }
   | {
        kind: "rollup";
        /** The base source's name in the planning model. */
        sourceName: string;
        measure?: string;
     }
   | {
        kind: "view";
        /** The declaring source's. */
        sourceID: string;
        sourceName: string;
        viewName: string;
        spelling?: "materialize";
     }
   | {
        kind: "query";
        queryName: string;
        spelling?: "materialize";
        /** A persisted query is never malformed here: it is refused alone. */
        outcome: { refused: RefusalKey };
     }
);

/** How a declaration is spelled in a message. */
export function spellingText(spelling: "materialize" | undefined): string {
   return spelling === "materialize" ? "#(materialize)" : "#@ persist";
}

/**
 * The workaround a not-built persisted query's warning names, always in
 * `#(materialize)`: a bare `#@ persist` is deprecated.
 */
function workaround(name: string): string {
   return (
      `To store its result, persist a source over it instead ` +
      `(\`#(materialize)\` on \`source: ${name}_result is ${name}\`) and query ` +
      `that source.`
   );
}

/** What a refusal's message names it by, and what answers it by default. */
function wordingOf(refusal: PlanRefusal): {
   on: string;
   subject: string;
   answered: string;
   after?: string;
} {
   switch (refusal.kind) {
      case "materialize":
         return {
            on: `#(materialize) on source "${refusal.sourceName}"`,
            subject: refusal.sourceName,
            answered: "so the source is served live",
         };
      case "rollup":
         return {
            on: "",
            subject: refusal.measure
               ? `${refusal.sourceName}.${refusal.measure}`
               : refusal.sourceName,
            answered: "",
         };
      case "view":
         return {
            on: `${spellingText(refusal.spelling)} on view "${refusal.viewName}" of source "${refusal.sourceName}"`,
            subject: viewSubject(refusal),
            answered: "so the view is served live",
         };
      case "query":
         return {
            on: `${spellingText(refusal.spelling)} on query "${refusal.queryName}"`,
            subject: refusal.queryName,
            answered: "so the query is answered live",
            after: ` ${workaround(refusal.queryName)}`,
         };
   }
}

/**
 * A refusal as a package finding: `malformed` under its own code for an
 * invalid declaration, which fails the publish and the load, else
 * `unservable` under its mechanism's `*-not-built` code, carrying its
 * refusal record. `answered` says what answers a refused one in place of
 * "served live".
 */
export function refusalFinding(
   refusal: PlanRefusal,
   model: string,
   answered?: string,
): PackageAnnotationFinding {
   const { outcome } = refusal;
   const codes = refusalCodesOf(
      refusal.kind,
      "spelling" in refusal ? refusal.spelling : undefined,
   );
   const wording = wordingOf(refusal);
   const malformed = "malformed" in outcome;
   const record = malformed ? outcome.whenRelaxed : outcome.refused;
   return {
      route: codes.route,
      outcome: malformed ? "malformed" : "unservable",
      code: malformed ? outcome.malformed : codes.notBuilt,
      message:
         refusal.kind === "rollup"
            ? refusal.reason
            : malformed
              ? `${wording.on} is invalid: ${refusal.reason}.`
              : `${wording.on} is not built, ${answered ?? wording.answered}: ${refusal.reason}.${wording.after ?? ""}`,
      subject: wording.subject,
      model,
      ...(refusal.at ? { at: refusal.at } : {}),
      ...(record ? { refused: record } : {}),
   };
}

/** A `#(materialize)` source's refusal. */
export type MaterializeRefusal = Extract<PlanRefusal, { kind: "materialize" }>;

/** A `#(rollup)` declaration's refusal. */
export type RollupRefusal = Extract<PlanRefusal, { kind: "rollup" }>;

/** A persisted view's refusal. */
export type ViewRefusal = Extract<PlanRefusal, { kind: "view" }>;

/** A persisted named query's refusal. */
export type QueryRefusal = Extract<PlanRefusal, { kind: "query" }>;
