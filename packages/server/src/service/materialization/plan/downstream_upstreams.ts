// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a downstream (a persisted view, a named query, a rollup) is computed
 * from: the persisted sources its definition reaches, read from each
 * source's own notes in the author's model. The plan classifies each
 * downstream from it once, at plan time (persisted_view_compile.ts,
 * rollup_compile.ts).
 *
 * Pure.
 */

import type { AnnotationsDef } from "../../annotations";
import type { RefusedReason } from "../domain/types";
import { reachableSourceIDs, type SourceMap } from "../text/source_map";
import { tableOwnerOf } from "./declaration";
import type { NotedSourceDef } from "../../governance/ir/declared_notes";

/** A compiled model's sources by name, or none when it holds none. */
function contentsOf(modelDef: unknown): Readonly<Record<string, unknown>> {
   const contents = (modelDef as { contents?: unknown } | undefined)?.contents;
   return contents && typeof contents === "object"
      ? (contents as Record<string, unknown>)
      : {};
}

/**
 * The refusal reason of a downstream that cannot be built over its
 * upstream's table (a downstream is never built by recomputing its upstream
 * from raw, in a standalone build or a host's). `message` names the
 * upstream and why.
 */
export const UPSTREAM_TABLE_UNUSABLE_REASON: RefusedReason =
   "upstream_table_unusable";

/** A persisted source a downstream's definition reaches. */
interface ReachedUpstream {
   sourceID: string;
   /** Its name in its declaring file. */
   name: string;
}

/**
 * The sourceIDs `root` reaches ({@link reachableSourceIDs}) that `map`
 * holds, with a source a named query refers to by its name in the model
 * (its `structRef`) resolved to that source's sourceID, and its own reach
 * added.
 */
export function reachedSourceIDsOf(
   root: unknown,
   modelDef: unknown,
   map: SourceMap,
): Set<string> {
   const contents =
      (modelDef as { contents?: Record<string, unknown> }).contents ?? {};
   const ids = new Set<string>();
   const pending = [root];
   const seen = new Set<unknown>();
   while (pending.length > 0) {
      const next = pending.pop();
      if (next === undefined || seen.has(next)) continue;
      seen.add(next);
      for (const id of reachableSourceIDs([next], modelDef)) {
         if (map.node(id)) {
            ids.add(id);
            continue;
         }
         const named = contents[id] as { sourceID?: unknown } | undefined;
         if (named && typeof named.sourceID === "string") pending.push(named);
      }
   }
   return ids;
}

/**
 * The persisted sources `root` reaches ({@link reachableSourceIDs}), with a
 * source a named query refers to by its name in the model resolved to its
 * sourceID: each that its own notes declare `#@ persist` or
 * `#(materialize)` (`tableOwnerOf`), in sourceID order. A `#@ persist` on a source that is not
 * query-shaped builds no table, so it is no upstream; a `.sql()` source is
 * query-shaped, and is one. Read from the declaration alone.
 */
export function reachedUpstreams(
   root: unknown,
   modelDef: unknown,
   map: SourceMap,
): ReachedUpstream[] {
   const ids = reachedSourceIDsOf(root, modelDef, map);
   const out: ReachedUpstream[] = [];
   for (const sourceID of [...ids].sort()) {
      const node = map.node(sourceID);
      const def = node?.def as
         | (NotedSourceDef & { type?: unknown; annotations?: AnnotationsDef })
         | undefined;
      const owner = def
         ? tableOwnerOf(def, contentsOf(modelDef))
         : ("none" as const);
      // Only a table some leg plans is an upstream: an own `#@ persist` on a
      // query-shaped source (a query or `.sql()` source), or an own
      // `#(materialize)`. A source that only inherits either is a chain over
      // its base's table, which the walk reaches on its own.
      if (owner !== "persist" && owner !== "materialize") continue;
      out.push({ sourceID, name: node?.name ?? sourceID });
   }
   return out;
}
