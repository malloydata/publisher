// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What the conformance fixture's `extract` variant expects of a shape or a
 * query that is not answered from its extract exactly as live answers it
 * (extract_conformance.component.spec.ts): a refusal the extracts contract
 * requires (docs/extracts.md).
 */

/** The origins the variant runs on. */
export type ExtractOrigin = "duckdb" | "postgres";

export interface ExtractExpect {
   /**
    * The extract package's load fails, its error holding this text: on every
    * origin, or per origin (an origin left out loads).
    */
   refusal?: string | Partial<Record<ExtractOrigin, string>>;
   /**
    * The extract package loads, and its extract is refused alone with this
    * finding code: every query of it answers 409 `EXTRACT_REFUSED`.
    */
   refusedAlone?: string;
   /** Why the refusal is the contract's, in its words. */
   reason?: string;
}

/** The refusal `expect` names on `origin`, if any. */
export function refusalOn(
   expect: ExtractExpect | undefined,
   origin: ExtractOrigin,
): string | undefined {
   const refusal = expect?.refusal;
   return typeof refusal === "string" ? refusal : refusal?.[origin];
}

/** Malloy's cross-connection rule, between an extract and its origin. */
export const CROSS_CONNECTION =
   "an extract reads on the managed connection, so a warehouse source joined to it, or joined into its extension, is refused by Malloy's cross-connection rule (docs/extracts.md, Joining extracts from two connections)";

/** `extract-not-query`, on a source declared by refinement. */
export const NOT_QUERY =
   "a source written as a refinement copies its head as a query, and a head whose definition holds what a copy of its rows cannot carry (a primary_key, measures, views, a timezone) fails the load (extract-not-query; docs/extracts.md, Targets)";

/** `extract-type-unmapped`, on a `nest:` result. */
export const NESTED_REFUSED =
   "a nest: result in an extract's target is refused alone (extract-type-unmapped; docs/extracts.md, Origins)";
