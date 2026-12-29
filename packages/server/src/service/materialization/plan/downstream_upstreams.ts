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

import type { AnnotationsDef } from "../../core/annotations/annotations";
import type { RefusedReason } from "../domain/types";
import { reachableSourceIDs, type SourceMap } from "../text/source_map";
import { tableOwnerOf } from "./declaration";
import { routeDeletesKey } from "../../core/annotations/annotation_reader";
import type { NotedSourceDef } from "../../model/ir/declared_notes";
import {
   mayExtendTable,
   ownArgumentsOtherThanDefaults,
   parametersOf,
   SOURCE_NAMES,
   sourceCallsFrom,
} from "../../model/ir/source_graph";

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
   const blocked = optedOutBeyond(root, ids, map);
   const out: ReachedUpstream[] = [];
   for (const sourceID of [...ids].sort()) {
      if (blocked.has(sourceID)) continue;
      const node = map.node(sourceID);
      const def = node?.def as
         | (NotedSourceDef & { type?: unknown; annotations?: AnnotationsDef })
         | undefined;
      const owner = def
         ? tableOwnerOf(def, contentsOf(modelDef))
         : ("none" as const);
      // Only a table some leg plans is an upstream: an own `#(materialize)`
      // or its `#@ persist` synonym. A source that only inherits either is a
      // chain over its base's table, which the walk reaches on its own.
      if (owner !== "materialize") continue;
      out.push({ sourceID, name: node?.name ?? sourceID });
   }
   return out;
}

/**
 * Whether anything `root` reads sets a query time zone other than UTC:
 * `root` itself, or a source it reaches, in any part of its definition. A
 * stored table keeps the values its build cut, and a build copy re-roots a
 * source without the zone it inherits, so a build over a stored table could
 * cut a timestamp in another zone than the live query does. Such a build
 * reads the original data instead (`MaterializePlan.readsOriginals`). It
 * asks for any zone, not for two that differ: a build that reads more data
 * than it must is right, and one over a table it should not read is not.
 */
export function readsInATimeZone(
   root: unknown,
   modelDef: unknown,
   map: SourceMap,
): boolean {
   const contents =
      (modelDef as { contents?: Record<string, unknown> }).contents ?? {};
   const { unzoned } = map;
   const seen = new Set<unknown>();
   const defs: object[] = [];
   const pending = [root];
   while (pending.length > 0) {
      const node = pending.pop();
      if (node === null || typeof node !== "object") continue;
      if (seen.has(node) || unzoned.has(node)) continue;
      seen.add(node);
      const def = node as Record<string, unknown>;
      const zone = def.queryTimezone;
      if (zone !== undefined && zone !== "UTC") return true;
      if (Array.isArray(def.fields)) defs.push(node);
      // A source named rather than written in place: by its sourceID, or, in
      // a named query, by its name. An extension of a table-backed source
      // names no base in its definition; the map resolves it.
      for (const key of SOURCE_NAMES) {
         const id = def[key];
         if (typeof id !== "string" || seen.has(id)) continue;
         seen.add(id);
         const named = map.node(id);
         pending.push(named?.def ?? contents[id], named?.base);
      }
      for (const value of Object.values(def)) pending.push(value);
   }
   for (const def of defs) unzoned.add(def);
   return false;
}

/**
 * Whether `root` reads the stored source `stored` with an argument other
 * than its default (`d is s(cat is 'B') -> { … }`), itself, through the
 * sources between them or a join. The stored table holds the rows of the
 * defaults, and a build copy re-roots `stored` for every read of it, so such
 * a build reads the original data instead (`MaterializePlan.readsOriginals`).
 * True too when it cannot be told: an argument that cannot be read, or, where
 * `root` reaches `stored` only through another file, which this model's
 * compile does not show, no argument for its parameters.
 */
export function readsWithOtherArguments(
   root: unknown,
   modelDef: unknown,
   map: SourceMap,
   stored: { sourceID: string; def: unknown },
): boolean {
   const own = Object.keys(parametersOf(stored.def));
   if (own.length === 0) return false;
   const contents = contentsOf(modelDef);
   const { calls, named } = sourceCallsFrom(root, (id) => {
      const node = map.node(id);
      return [node?.def ?? contents[id], node?.base];
   });
   // An argument of the same name to a source that is not `stored` is no
   // argument of it, where the compile shows which source each call reads.
   const shown = named.has(stored.sourceID);
   const reads = calls.filter(({ source, args }) => {
      if (!own.some((p) => p in args)) return false;
      if (!shown || mayExtendTable(source, stored.def)) return true;
      const chain = map.chainOf(source);
      return chain.length === 0 || chain.includes(stored.sourceID);
   });
   return (
      (!shown && reads.length === 0) ||
      reads.some(
         ({ args }) =>
            ownArgumentsOtherThanDefaults(args, stored.def).length > 0,
      )
   );
}

/** Whether `id`'s own notes opt it out of a stored table (`#@ -persist`). */
export function optsOutOwn(map: SourceMap, id: string): boolean {
   const { blockNotes = [], notes = [] } = ((
      map.node(id)?.def as { annotations?: unknown } | undefined
   )?.annotations ?? {}) as {
      blockNotes?: { text?: unknown }[];
      notes?: { text?: unknown }[];
   };
   return routeDeletesKey(
      [...blockNotes, ...notes].flatMap((n) =>
         typeof n?.text === "string" ? [n.text] : [],
      ),
      "@",
      "persist",
   );
}

/**
 * The sources beyond a source that opts out with its own `#@ -persist`, on
 * its refinement chain: `root` itself or one of `reached`. Each is read from
 * the warehouse by whatever is built on the opted-out source, so none is a
 * stored upstream of `root`, as the materialize leg's chain walk stops there.
 */
export function optedOutBeyond(
   root: unknown,
   reached: Iterable<string>,
   map: SourceMap,
): Set<string> {
   const rootID = (root as { sourceID?: unknown } | undefined)?.sourceID;
   const blocked = new Set<string>();
   for (const id of [
      ...(typeof rootID === "string" ? [rootID] : []),
      ...reached,
   ]) {
      if (!optsOutOwn(map, id)) continue;
      for (const up of map.refinementChain(id).slice(1)) blocked.add(up);
   }
   return blocked;
}
