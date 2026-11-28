// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * DEPRECATED: `#@ preaggregate`, found where an author wrote it, so the
 * package can warn with the exact `#(rollup)` rewrite
 * (`docs/materialization-migration.md`).
 *
 * `#@ preaggregate` is a deprecated synonym of `#(rollup)`: each line is read
 * as the `#(rollup)` line it means (plan/preaggregate_synonym.ts), and that
 * rewrite is what the warning names. `#@ -persist` is not here: it is Malloy
 * core's opt-out, and Publisher keeps honouring it. This module only finds
 * `#@ preaggregate`; it changes nothing about how it is built or served.
 */

import { isSourceDef, type ModelDef } from "@malloydata/malloy";
import { ownLevelNotes, type AnnotationNote } from "../annotations";

/** One deprecated `#@` annotation line, at the measure that declares it. */
export type DeprecatedPersistAnnotation = {
   kind: "preaggregate";
   source: string;
   measure: string;
   /**
    * The `#(rollup)` line it is read and built as; absent for a line that
    * cannot be read (it does not parse, or reads the environment), which
    * fails the load on its own.
    */
   rollup?: string;
};

interface Position {
   line: number;
   character: number;
}

function notAfter(a: Position, b: Position): boolean {
   return a.line < b.line || (a.line === b.line && a.character <= b.character);
}

/**
 * Every deprecated `#@` annotation the model file declares: one per
 * `#@ preaggregate` line in effect on a measure, in a source statement of
 * this file (a `#@ -preaggregate` clears the lines above it). `declaredHere`
 * says whether a document URL is this model's file: a source an import
 * brought in is its own file's to report. `lines` reads a measure's notes as
 * the lines in effect and the `#(rollup)` line each means
 * (materialization's `preaggregateLines`), passed in so this module needs
 * nothing from materialization.
 *
 * A measure's note is the source's own when it was parsed inside that source's
 * statement, so an extension that carries the base's measures (and the base's
 * notes on them) reports none, while an `include` list item that annotates a
 * measure it lists does.
 */
export function deprecatedPersistAnnotations(
   modelDef: ModelDef,
   declaredHere: (url: string) => boolean,
   lines: (notes: AnnotationNote[]) => { rollup?: string }[],
): DeprecatedPersistAnnotation[] {
   const found: DeprecatedPersistAnnotation[] = [];
   for (const entry of Object.values(modelDef.contents)) {
      if (!isSourceDef(entry)) continue;
      const url = entry.location?.url;
      if (!url || !declaredHere(url)) continue;
      const source = entry.as || entry.name;
      const range = entry.location?.range;
      /** Whether `note` was parsed in this source's own statement. */
      const ownStatement = (note: AnnotationNote): boolean =>
         note.at !== undefined &&
         note.at.url === url &&
         (range === undefined ||
            (notAfter(range.start, note.at.range.start) &&
               notAfter(note.at.range.start, range.end)));
      for (const field of entry.fields) {
         const annotations = (field as { annotations?: unknown }).annotations;
         if (annotations === undefined) continue;
         const notes = ownLevelNotes(
            annotations as Parameters<typeof ownLevelNotes>[0],
         ).filter(ownStatement);
         for (const line of lines(notes)) {
            found.push({
               kind: "preaggregate",
               source,
               measure: field.as ?? field.name,
               ...(line.rollup !== undefined ? { rollup: line.rollup } : {}),
            });
         }
      }
   }
   return found;
}
