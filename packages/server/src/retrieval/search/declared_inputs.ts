// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Part of box 1 (authorize.ts): the `givens` and `filter_params` a search
 * names, checked against what the sources in its scope declare. A given no
 * source in scope declares is refused, naming it: it would select nothing,
 * and a misspelt given is otherwise indistinguishable from one that took
 * effect. A filter name no source in scope declares is only a warning, and
 * is ignored.
 *
 * The scope is the request's package, narrowed by `scopes[].model_path` and
 * `scopes[].source`. A deny-all source declares nothing here. A source the
 * caller's lock hides still declares its givens, so a caller whose secure
 * givens fail a lock is served the other sources rather than refused; the
 * refusal's list of declared givens names only the sources the caller sees.
 * Every declaration is read from the package's source context. A given is
 * checked only when every model said which givens it declares
 * (`PackageIndex.givensUnknown` unset).
 */

import {
   searchFailure,
   type RetrievalReason,
   type PackageIndex,
   type ResolvedRequest,
   type SearchResult,
   type SourceContextEntry,
} from "../model/types";
import { sourceContextKey } from "../model/package_entities";

/** What {@link checkDeclaredInputs} found. */
export interface DeclaredInputs {
   /** The refusal's text when a given is declared by no source in scope. */
   refusal?: string;
   /** A warning naming the filter_params no source in scope declares. */
   warnings: string[];
}

/**
 * The sources a request's scope reaches, as the source context lists them,
 * less the dropped ones. With `withLocked`, a source dropped only for the
 * caller's lock is kept.
 */
function sourcesInScope(
   request: Pick<ResolvedRequest, "modelPath" | "sourceName">,
   pkgIndex: Pick<
      PackageIndex,
      "sourceContext" | "droppedSources" | "lockedSources"
   >,
   withLocked: boolean,
): SourceContextEntry[] {
   return [...pkgIndex.sourceContext.values()].filter((ctx) => {
      if (request.modelPath && ctx.modelPath !== request.modelPath)
         return false;
      if (request.sourceName && ctx.name !== request.sourceName) return false;
      const key = sourceContextKey(ctx.modelPath, ctx.name);
      if (!pkgIndex.droppedSources.has(key)) return true;
      return withLocked && (pkgIndex.lockedSources?.has(key) ?? false);
   });
}

function givenNamesOf(sources: readonly SourceContextEntry[]): Set<string> {
   return new Set(sources.flatMap((s) => (s.givens ?? []).map((g) => g.name)));
}

/** `a`, `a and b`, `a, b and c`, each quoted. */
function quoted(names: readonly string[]): string {
   const q = names.map((n) => JSON.stringify(n));
   return q.length === 1
      ? q[0]
      : `${q.slice(0, -1).join(", ")} and ${q[q.length - 1]}`;
}

/** Check a search's givens and filter_params against its scope's declarations. */
export function checkDeclaredInputs(
   request: Pick<
      ResolvedRequest,
      "modelPath" | "sourceName" | "givens" | "filterParams"
   >,
   pkgIndex: Pick<
      PackageIndex,
      "sourceContext" | "droppedSources" | "lockedSources" | "givensUnknown"
   >,
): DeclaredInputs {
   // MALLOY-GAP(unfiled): Model.bindGivens. Names only: a value of the wrong
   // type passes here, where the query route's binding refuses it.
   const givenNames = pkgIndex.givensUnknown
      ? []
      : Object.keys(request.givens ?? {});
   const filterNames = Object.keys(request.filterParams ?? {});
   if (givenNames.length === 0 && filterNames.length === 0)
      return { warnings: [] };
   const sources = sourcesInScope(request, pkgIndex, false);
   const givens = givenNamesOf(sourcesInScope(request, pkgIndex, true));
   const filters = new Set(
      sources.flatMap((s) => (s.filters ?? []).map((f) => f.name)),
   );
   const unknownGivens = givenNames.filter((n) => !givens.has(n));
   const unknownFilters = filterNames.filter((n) => !filters.has(n));
   const out: DeclaredInputs = { warnings: [] };
   if (unknownGivens.length > 0) {
      const declared = [...givenNamesOf(sources)].sort();
      // Declared, but only on sources this caller's locks hide.
      const onlyHidden = declared.length === 0 && givens.size > 0;
      out.refusal = `Invalid givens: no source in this call's scope declares ${unknownGivens.length === 1 ? "the given" : "the givens"} ${quoted(unknownGivens)}. ${
         declared.length > 0
            ? `The givens declared here are ${quoted(declared)}.`
            : onlyHidden
              ? "Every source here that declares a given is hidden from this caller by its #(authorize) lock."
              : "No source here declares a given."
      } Fix: send only givens a source declares, spelled as declared (each card's source_info.givens lists them).`;
   }
   if (unknownFilters.length > 0) {
      out.warnings.push(
         `No source in this search's scope declares the filter${unknownFilters.length === 1 ? "" : "s"} ${quoted(unknownFilters)}, so ${unknownFilters.length === 1 ? "it was" : "they were"} ignored. Each card's source_info.filter_params lists the filters a source declares.`,
      );
   }
   return out;
}

/**
 * The error answer for a given no source in scope declares, or undefined.
 * A search (box 1) and a listing refuse it alike.
 */
export function undeclaredGivensRefusal(
   declared: DeclaredInputs,
): SearchResult | undefined {
   if (!declared.refusal) return undefined;
   return searchFailure(
      {
         message: declared.refusal,
         suggestions: [
            "Check the given's spelling against source_info.givens on a card of this package.",
         ],
      },
      {
         sources: [],
         retrieval_reason: "invalid-givens" satisfies RetrievalReason,
      },
   );
}
