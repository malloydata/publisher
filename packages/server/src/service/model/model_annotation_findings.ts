// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * One compiled model's annotation findings: the near-miss scan
 * (`annotationNearMisses`) over the notes its own file wrote
 * (`authoredNotes`), and the notes on its `run:` statements
 * (`gateBeforeRunFindings`). The load worker runs it once per model and ships the
 * answer with the model (`SerializedModel.annotationFindings`), so the main
 * thread never walks the IR for it; the build plan reads the same answer.
 *
 * The scan reads nothing but the notes, so its findings are cached by a
 * digest of them: a reload whose notes did not change reuses them. The notes
 * are the key, not the file's text, because they also depend on what the
 * text alone does not fix: an imported file (which decides whether a field
 * is a measure or a dimension) and the warehouse (whose column descriptions
 * arrive as `#(dbmeta)` notes).
 */

import type { ModelDef } from "@malloydata/malloy";
import {
   annotationNearMisses,
   authoredNotes,
   givenNotes,
   withRunFindings,
} from "./annotation_near_miss";
import type { AnnotationFinding } from "../core/annotations/annotation_reader";
import { notePositionKey } from "../core/annotations/annotations";
import { sha256Hex } from "../address/digest";

/** The findings of each IR, so the plan and the result share one scan. */
const byModelDef = new WeakMap<ModelDef, readonly AnnotationFinding[]>();

/** Findings by notes digest, least recently used first. */
const byNotes = new Map<string, readonly AnnotationFinding[]>();
const MAX_CACHED_MODELS = 512;

/** How often the notes cache answered, for the specs. */
export const annotationFindingsCacheStats = { hits: 0, misses: 0 };

/**
 * The annotation findings of the model `modelDef` compiles. Never mutate the
 * result.
 */
export function modelAnnotationFindings(
   modelDef: ModelDef,
): readonly AnnotationFinding[] {
   let findings = byModelDef.get(modelDef);
   if (findings === undefined) {
      // A note on a `run:` is not a declaration's, so it is judged off the
      // query list, outside the notes' digest.
      findings = withRunFindings(
         findingsOfNotes(authoredNotes(modelDef), givenNotes(modelDef)),
         modelDef,
      );
      byModelDef.set(modelDef, findings);
   }
   return findings;
}

function findingsOfNotes(
   notes: ReturnType<typeof authoredNotes>,
   givens: ReturnType<typeof givenNotes>,
): readonly AnnotationFinding[] {
   // Its own JSON, kept: a per-process memo key.
   const key = sha256Hex(JSON.stringify([notes, notesByGiven(givens)]));
   const cached = byNotes.get(key);
   if (cached !== undefined) {
      annotationFindingsCacheStats.hits++;
      byNotes.delete(key);
      byNotes.set(key, cached);
      return cached;
   }
   annotationFindingsCacheStats.misses++;
   const findings = annotationNearMisses(notes, { givens });
   byNotes.set(key, findings);
   if (byNotes.size > MAX_CACHED_MODELS) {
      byNotes.delete(byNotes.keys().next().value as string);
   }
   return findings;
}

/**
 * Which notes are on which given, for the digest: each distinct list of
 * positions once, and each given's lists by number. The advice for an old
 * description depends on it, and the notes alone name one given each.
 */
function notesByGiven(givens: ReturnType<typeof givenNotes>) {
   const numbers = new Map<object, number>();
   const positions: (string | undefined)[][] = [];
   const on = givens.map(({ name, lists }) => [
      name,
      ...lists.map((list) => {
         let number = numbers.get(list);
         if (number === undefined) {
            number = positions.length;
            numbers.set(list, number);
            positions.push(
               list.map(({ at }) => (at ? notePositionKey(at) : undefined)),
            );
         }
         return number;
      }),
   ]);
   return [positions, on];
}
