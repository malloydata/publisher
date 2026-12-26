// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What kind of query met a rollup, for the path report and the access record:
 * one of five words and a count, so an operator can see which queries a
 * package's rollups answer and which they do not. Never a name or a text of
 * the query.
 *
 * Pure: reads the compiled query it is given, and what `builtOn` answers.
 */

import { extractRunViewCall } from "../../core/query_text";
import {
   definesOwnMeasure,
   joinedSources,
   namedViewsRead,
   type PreparedQueryView,
} from "../../model/ir/prepared_query";
import { baseWrittenInQuery, type QueryReads } from "../text/refined_sources";
import type { components } from "../../../api";

export type RollupQueryKind = NonNullable<
   components["schemas"]["QueryPathCandidate"]["queryKind"]
>;

/** How the queried source reaches the source a rollup rolls up. */
export type RollupReach = "own" | "extension" | "join";

/** What a query says of itself, whichever rollup it meets. */
export interface RollupQueryFacts {
   /** The named views it reads, nested ones included, each once. */
   viewCount: number;
   /** Whether it computes a measure that it defines itself. */
   ownMeasure: boolean;
}

/** A query, as {@link rollupReaches} reads it. */
export interface ReachingQuery {
   prepared: PreparedQueryView;
   /** The source it runs on, and that source's `sourceID` chain. */
   struct: unknown;
   chain: readonly string[];
   /** The query's own `contents`, which hold the sources that it declares. */
   contents: Readonly<Record<string, unknown>>;
   /** The request's own text, which alone says what a source it writes is built on. */
   text: string | undefined;
}

/**
 * How `query` reaches each of `bases`, the sources that rollups roll up, by
 * `sourceID`; one that it does not reach is left out. `builtOn` gives the
 * sources that what a query reads is built on, whatever file declares them.
 * What a source that the query writes is built on is read from its text. One
 * that the queried source is built on and joins too is an extension's.
 */
export function rollupReaches(
   bases: Iterable<string>,
   { prepared, struct, chain, contents, text }: ReachingQuery,
   builtOn: (reads: QueryReads) => ReadonlySet<string>,
   /** Whether the queried source is only another name for the one at `baseID`. */
   isName: (baseID: string) => boolean,
): Map<string, RollupReach> {
   const out = new Map<string, RollupReach>();
   const wanted = new Set(bases);
   const settle = (ids: Iterable<string>, reach: RollupReach) => {
      for (const id of ids) {
         if (!wanted.delete(id)) continue;
         out.set(id, reach === "extension" && isName(id) ? "own" : reach);
      }
   };
   const queried = idOf(struct);
   if (queried !== undefined) settle([queried], "own");
   settle(chain, "extension");
   if (wanted.size === 0) return out;
   const reached = (source: unknown) => {
      const written =
         text === undefined
            ? undefined
            : baseWrittenInQuery(source, text, contents);
      return builtOn({
         ids: [idOf(source), written].filter((id) => id !== undefined),
         // Each source that it joins is asked for by itself.
         sources: [{ ...(source as object), fields: [] }],
      });
   };
   settle(reached(struct), "extension");
   for (const joined of joinedSources(struct, prepared)) {
      settle(reached(joined), "join");
   }
   return out;
}

function idOf(source: unknown): string | undefined {
   const id = (source as { sourceID?: unknown } | undefined)?.sourceID;
   return typeof id === "string" ? id : undefined;
}

/** The first that fits, in the order the API lists them. */
export function rollupQueryKind(
   { viewCount, ownMeasure }: RollupQueryFacts,
   reach: RollupReach,
): RollupQueryKind {
   if (reach === "join") return "through_join";
   if (reach === "extension") return "extension";
   if (ownMeasure) return "query_measure";
   return viewCount > 0 ? "named_views" : "no_view";
}

/** The {@link RollupQueryFacts} of a query compiled on `struct`. */
export function rollupQueryFacts(
   prepared: PreparedQueryView,
   struct: unknown,
   /** The view the request names, or its text, which may run one by name. */
   call: { viewName?: string; queryString?: string; sourceName: string },
): RollupQueryFacts {
   const written = extractRunViewCall(call.queryString);
   const called =
      call.viewName ??
      (written?.source === call.sourceName ? written.view : undefined);
   return {
      viewCount: namedViewsRead(prepared, struct, called).length,
      ownMeasure: definesOwnMeasure(prepared, struct, called),
   };
}
