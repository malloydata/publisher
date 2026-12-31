// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a declaration refused before its table was planned writes of its own
 * freshness, read off the compiled model by the sourceID its refusal is
 * recorded under. A planned table's is read off the table
 * (`resolveFreshness`); this is for the refusals that have none.
 *
 * Pure.
 */

import { parseSourceID } from "../../core/source_identity";
import {
   declaredFieldNotes,
   declaredNotes,
   type NotedSourceDef,
} from "../../model/ir/declared_notes";
import type { RefusedDeclaration } from "../domain/compiled_build_plan";
import type { DeclaredFreshness } from "../domain/freshness";
import { SourceMap, type SourceNode } from "../text/source_map";
import { readNotesIfAny } from "./declaration";
import { mergeRollupFreshness } from "./freshness_declaration";
import { materializeRouteNotes } from "./materialize_result";
import {
   persistedQueryBuildName,
   persistedViewBuildName,
   resultSourceID,
} from "./persisted_view";
import { declaredPersistQueries } from "./persisted_query";
import { tagFreshnessLayer, type ReadableTag } from "./plan_layers";
import { measureRefusalKey, rollupDeclarationsOf } from "./rollup_plan";

interface FieldLike {
   type?: unknown;
   name?: unknown;
   as?: unknown;
   annotations?: NotedSourceDef["annotations"];
}

/**
 * The declarations of `modelDef` recorded under one of `wanted`. One it
 * cannot read, or whose measures disagree, is left out: not known.
 */
export function refusedDeclarationsOf(
   modelDef: unknown,
   wanted: ReadonlySet<string>,
): Record<string, RefusedDeclaration> {
   const out: Record<string, RefusedDeclaration> = {};
   if (wanted.size === 0) return out;
   const add = (sourceID: string, freshness: DeclaredFreshness | undefined) => {
      if (freshness && wanted.has(sourceID)) out[sourceID] = { freshness };
   };
   const map = SourceMap.of(modelDef);
   const nodes = [...map.nodes()];
   const scope = nodes.map((n) => n.def);
   for (const node of nodes) {
      const at = parseSourceID(node.sourceID);
      if (!at) continue;
      const own = declaredNotes(node.def as NotedSourceDef, { ...scope });
      add(node.sourceID, freshnessOf(own));
      for (const field of (node.def.fields ?? []) as FieldLike[]) {
         if (field.type !== "turtle") continue;
         const view = field.as ?? field.name;
         if (typeof view !== "string") continue;
         add(
            resultSourceID(persistedViewBuildName(at.name, view), at.url),
            freshnessOf(
               declaredFieldNotes(node.def as NotedSourceDef, field, scope),
            ),
         );
      }
      for (const [sourceID, one] of rollupsOf(map, node, at.name)) {
         if (!one || !wanted.has(sourceID)) continue;
         out[sourceID] = { ...one, baseSourceID: node.sourceID };
      }
   }
   for (const query of declaredPersistQueries(modelDef)) {
      // Its declaration as the one `#@` line it builds with.
      const tag = readNotesIfAny(query.notes, "@");
      if (!tag) continue;
      add(
         resultSourceID(
            persistedQueryBuildName(query.name),
            query.declaringURL,
         ),
         tagFreshnessLayer(tag as ReadableTag),
      );
   }
   return out;
}

/** What `own`, one statement's notes, declare on `#(materialize)`. */
function freshnessOf(
   own: Parameters<typeof materializeRouteNotes>[0],
): DeclaredFreshness | undefined {
   const notes = materializeRouteNotes(own);
   if (notes.length === 0) return undefined;
   const tag = readNotesIfAny(notes, "materialize");
   return tag && tagFreshnessLayer(tag as ReadableTag);
}

/**
 * The freshness of each rollup table `node` declares, under each key a
 * refusal of it may be recorded by: its measure's, or the base's alone. One
 * table has one freshness, its measures' merged; undefined when they, or two
 * tables that share a key, disagree.
 */
function rollupsOf(
   map: SourceMap,
   node: SourceNode,
   baseName: string,
): Map<string, Pick<RefusedDeclaration, "freshness" | "measure"> | undefined> {
   const { declarations } = rollupDeclarationsOf(
      map,
      node.def as Parameters<typeof rollupDeclarationsOf>[1],
      baseName,
   );
   const tables = new Map<string, typeof declarations>();
   for (const decl of declarations) {
      const key = JSON.stringify([[...decl.grain].sort(), decl.namespace]);
      tables.set(key, [...(tables.get(key) ?? []), decl]);
   }
   const out: ReturnType<typeof rollupsOf> = new Map();
   const disagree = new Set<string>();
   for (const table of tables.values()) {
      const merged = mergeRollupFreshness(table.map((d) => d.freshness));
      const freshness =
         "conflict" in merged ? undefined : (merged.freshness ?? {});
      for (const measure of [undefined, ...table.map((d) => d.measure)]) {
         // The reason is no part of the key.
         const { sourceID } = measureRefusalKey(
            node.sourceID,
            baseName,
            measure,
            "hidden_field",
            table[0],
         );
         if (
            !freshness ||
            (out.has(sourceID) &&
               out.get(sourceID)?.freshness.fallback !== freshness.fallback)
         ) {
            disagree.add(sourceID);
         }
         out.set(
            sourceID,
            !freshness || disagree.has(sourceID)
               ? undefined
               : { freshness, ...(measure !== undefined ? { measure } : {}) },
         );
      }
   }
   return out;
}
