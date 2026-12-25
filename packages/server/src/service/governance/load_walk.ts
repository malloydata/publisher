// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * One walk of a compiled model for the load checks that would each walk all of
 * it: the tags with references (`../core/annotations/tag_copies.ts`), the
 * retired routes (`gate_classification.ts`) and the `sql()` embeds
 * (`sql_embed_gates.ts`). It decides nothing. It says what each check has to
 * look at, and a check with nothing to look at does not run.
 *
 * A yes may be wrong, and costs the check it asks for. A no may not be: it is
 * a refusal that is never made. So the walk reads every object of the model,
 * wherever it sits, and answers yes to what it cannot tell. `load_walk.spec.ts`
 * compares the outcome with that of the checks run on every model.
 *
 * Worker-safe (no logging). Pure.
 */
import type { Annotations, ModelDef } from "@malloydata/malloy";
import {
   containsRetiredRouteTag,
   MAX_RETIRED_ROUTE_WALK_DEPTH,
} from "./authorize_grammar";
import { isSqlWithSegments } from "../model/ir/sql_embeds";

type AnnotationsDef = NonNullable<ConstructorParameters<typeof Annotations>[0]>;

interface LoadWalk {
   /** The `annotations` holding a note with a `$`, inherited notes included. */
   referring: AnnotationsDef[];
   /** A note may be on a retired route, or the model is too deep to tell. */
   retiredRoute: boolean;
   /** A `sql()` holds segments, any of which may be an embed. */
   sqlEmbed: boolean;
}

/**
 * The `##` notes of the file and of what it imports are in `modelDef` too, in
 * its `modelAnnotations`.
 */
export function walkForLoadChecks(modelDef: ModelDef): LoadWalk {
   const found: LoadWalk = {
      referring: [],
      retiredRoute: false,
      sqlEmbed: false,
   };
   // The levels of objects under each one read, itself included. Infinite while
   // it is being read, so an object inside itself counts as too deep.
   const heights = new Map<object, number>();
   // What sits below the depth this recursion goes to, read from the top again.
   const below: object[] = [modelDef];

   const visit = (node: object, depth: number): number => {
      let height = heights.get(node);
      if (height === undefined) {
         if (depth > MAX_RETIRED_ROUTE_WALK_DEPTH) {
            below.push(node);
            height = 0;
         } else {
            heights.set(node, Infinity);
            height = 1 + read(node, depth + 1);
            heights.set(node, height);
         }
      }
      // The retired-route check refuses a source it cannot read to the end, by
      // the depth on the path it takes. No path is longer than this one.
      if (depth + height > MAX_RETIRED_ROUTE_WALK_DEPTH) {
         found.retiredRoute = true;
      }
      return height;
   };

   /** Reads what `node` holds, and returns the height of the highest of it. */
   const read = (node: object, depth: number): number => {
      let highest = 0;
      if (Array.isArray(node)) {
         for (const item of node) {
            if (typeof item === "object" && item !== null) {
               highest = Math.max(highest, visit(item, depth));
            } else if (typeof item === "string") {
               found.retiredRoute ||= isRetired(item);
            }
         }
         return highest;
      }
      const record = node as Record<string, unknown>;
      if (isSqlWithSegments(record)) found.sqlEmbed = true;
      for (const key in record) {
         const value = record[key];
         if (typeof value === "object" && value !== null) {
            if (key === "annotations" && refers(value)) {
               found.referring.push(value);
            }
            highest = Math.max(highest, visit(value, depth));
         } else if (key === "text" && typeof value === "string") {
            found.retiredRoute ||= isRetired(value);
         }
      }
      return highest;
   };

   for (let next = below.pop(); next !== undefined; next = below.pop()) {
      visit(next, 0);
   }
   return found;
}

/** The `#` first: most texts of a model are not notes. */
function isRetired(text: string): boolean {
   return text.includes("#") && containsRetiredRouteTag([text]) !== undefined;
}

/** Whether a note of `annotations`, or one it inherits, holds a `$`. */
function refers(annotations: AnnotationsDef): boolean {
   for (
      let level: AnnotationsDef | undefined = annotations;
      level;
      level = level.inherits
   ) {
      for (const notes of [level.blockNotes, level.notes]) {
         if (notes?.some((note) => note.text.includes("$"))) return true;
      }
   }
   return false;
}
