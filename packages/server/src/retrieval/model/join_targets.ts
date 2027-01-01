// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which listed source each join points at, for the `target_source` and
 * `target_model_path` of a get_context card (response.ts).
 *
 * Matched on the compiled `sourceID` alone, against the sources the package
 * lists. A target that is not listed has no entry to match, so neither its
 * name nor its file can come out of here. A join with no named target (an
 * inline table, SQL, or `cust extend {...}`) has no `sourceID`.
 */

import { parseSourceID } from "../../service/core/source_identity";
import { isGeneratedExtractName } from "../../service/extracts/extract_scan";

/** One source the package lists, as plain strings: no compiled model is kept. */
export interface ListedSource {
   /** Its sourceContextKey. */
   key: string;
   name: string;
   modelPath: string;
   /** The URL of the file at `modelPath`. */
   modelUrl: string;
   /** The source's own compiled `sourceID`. */
   id: string | undefined;
   /** Each join it declares, by alias, with the `sourceID` of its target. */
   joins: ReadonlyMap<string, string>;
}

export interface JoinTarget {
   source: string;
   modelPath: string;
}

/**
 * The target of every join whose target is listed, by the joining source's key
 * and then by alias. A source listed from several files (its
 * own, and one that imports and exports it) is named in its own file, else in
 * the joining source's file, else in the first in path order.
 */
export function joinTargetsOf(
   listed: readonly ListedSource[],
): Map<string, Map<string, JoinTarget>> {
   const named = listed.filter(
      (source) => !isGeneratedExtractName(source.name),
   );
   const byId = Map.groupBy(
      named.filter((source) => source.id !== undefined),
      (source) => source.id!,
   );
   const targets = new Map<string, Map<string, JoinTarget>>();
   for (const from of named) {
      const found = new Map<string, JoinTarget>();
      for (const [alias, id] of from.joins) {
         const cards = byId.get(id);
         if (!cards) continue;
         const url = parseSourceID(id)?.url;
         const card =
            cards.find((c) => c.modelUrl === url) ??
            cards.find((c) => c.modelPath === from.modelPath) ??
            cards[0];
         found.set(alias, { source: card.name, modelPath: card.modelPath });
      }
      if (found.size > 0) {
         targets.set(from.key, found);
      }
   }
   return targets;
}
