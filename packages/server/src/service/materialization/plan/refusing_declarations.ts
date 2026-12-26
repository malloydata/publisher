// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The sources whose author asked that they are never answered live
 * (`freshness.fallback` is `refuse`), read from the declarations alone: for a
 * version whose stored tables cannot be planned. Only the plan knows which
 * queries a rollup or a stored view answers, or that a stored query's rows are in
 * its table, so here each holds the whole source it is declared over: that
 * refuses more than the plan would. A stored query that runs over no named source is
 * held by its own name in each file that has it, so its text sent ad hoc answers live.
 */

import type { ModelDef } from "@malloydata/malloy";
import { routeOfNote } from "../../core/annotations/annotation_reader";
import { parseSourceID } from "../../core/source_identity";
import { sourceRunOver } from "../../model/ir/source_graph";
import { type FreshnessFallback, refusesPastBound } from "../domain/freshness";
import { SourceMap } from "../text/source_map";
import { readNotesIfAny } from "./declaration";

export type RefusingDeclaration =
   | {
        sourceID: string;
        /** The source's name. */
        name: string;
     }
   | {
        /** The file, in the package, that knows the stored query as `name`. */
        modelPath: string;
        name: string;
     };

/** The routes that declare a stored table, on a source, a view, a measure or a query. */
const STORING_ROUTES = ["materialize", "rollup"];

interface Noted {
   annotations?: {
      notes?: { text: string }[];
      blockNotes?: { text: string }[];
   };
}

export function refusingDeclarations(
   modelPath: string,
   modelDef: unknown,
   packageFallback: string | null | undefined,
): RefusingDeclaration[] {
   const refuses = ({ annotations }: Noted): boolean => {
      const notes = [
         ...(annotations?.blockNotes ?? []),
         ...(annotations?.notes ?? []),
      ];
      return STORING_ROUTES.some((route) => {
         const own = notes.filter(({ text }) => routeOfNote(text) === route);
         if (own.length === 0) return false;
         const fallback =
            readNotesIfAny(own, route)?.text("freshness", "fallback") ??
            packageFallback;
         return refusesPastBound(fallback as FreshnessFallback | undefined);
      });
   };
   const contents =
      (modelDef as { contents?: Record<string, unknown> })?.contents ?? {};
   const held = new Set<string>();
   const queries: string[] = [];
   for (const { sourceID, def } of SourceMap.of(modelDef).nodes()) {
      if ([def, ...(def.fields ?? [])].some((one) => refuses(one as Noted))) {
         held.add(sourceID);
      }
   }
   for (const [name, query] of Object.entries(contents)) {
      if ((query as { type?: string }).type !== "query") continue;
      if (!refuses(query as Noted)) continue;
      const over = sourceRunOver(query as object, modelDef as ModelDef);
      if (over?.sourceID) held.add(over.sourceID);
      else queries.push(name);
   }
   return [
      ...[...held].sort().map((sourceID) => ({
         sourceID,
         name: parseSourceID(sourceID)?.name ?? sourceID,
      })),
      ...queries.sort().map((name) => ({ modelPath, name })),
   ];
}
