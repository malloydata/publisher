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
   gateBeforeRunFindings,
   givenNotes,
   runAccessFindings,
} from "./annotation_near_miss";
import type { AnnotationFinding } from "../core/annotations/annotation_reader";
import { notePositionKey } from "../core/annotations/annotations";
import { sha256Hex } from "../address/digest";

/** The findings of each IR, so the plan and the result share one scan. */
const byModelDef = new WeakMap<ModelDef, readonly AnnotationFinding[]>();
/** The same for a notebook's IR, whose scan checks its `#(rollup)` keys too. */
const byNotebookModelDef = new WeakMap<
   ModelDef,
   readonly AnnotationFinding[]
>();

/** Findings by notes digest, least recently used first. */
const byNotes = new Map<string, readonly AnnotationFinding[]>();
const MAX_CACHED_MODELS = 512;

/** How often the notes cache answered, for the specs. */
export const annotationFindingsCacheStats = { hits: 0, misses: 0 };

/**
 * The annotation findings of the model `modelDef` compiles. Never mutate the
 * result. A notebook's checks the keys of its `#(rollup)` notes too, which
 * no planner reads there.
 */
export function modelAnnotationFindings(
   modelDef: ModelDef,
   { notebook = false }: { notebook?: boolean } = {},
): readonly AnnotationFinding[] {
   const memo = notebook ? byNotebookModelDef : byModelDef;
   let findings = memo.get(modelDef);
   if (findings === undefined) {
      const run = gateBeforeRunFindings(modelDef);
      findings = findingsOfNotes(
         authoredNotes(modelDef),
         givenNotes(modelDef),
         notebook,
      );
      // A note on a `run:` is not a declaration's, so it is
      // judged off the query list, outside the notes' digest.
      if (run.length > 0) findings = [...findings, ...run];
      memo.set(modelDef, findings);
   }
   return findings;
}

/**
 * A notebook's findings: its model's, and the access near misses on every
 * cell's `run:` statements. The notebook's model keeps the last cell's
 * `run:` only, so each cell's are read against its own cell's model.
 */
export function notebookAnnotationFindings(
   modelDef: ModelDef,
   cellModelDefs: readonly (ModelDef | undefined)[],
): readonly AnnotationFinding[] {
   const findings = [...modelAnnotationFindings(modelDef, { notebook: true })];
   const placed = new Set(
      findings.flatMap((f) => (f.at ? [notePositionKey(f.at)] : [])),
   );
   for (const cell of cellModelDefs) {
      for (const finding of cell ? runAccessFindings(cell) : []) {
         const key = finding.at && notePositionKey(finding.at);
         if (key !== undefined) {
            if (placed.has(key)) continue;
            placed.add(key);
         }
         findings.push(finding);
      }
   }
   return findings;
}

function findingsOfNotes(
   notes: ReturnType<typeof authoredNotes>,
   givens: ReturnType<typeof givenNotes>,
   notebook: boolean,
): readonly AnnotationFinding[] {
   // Its own JSON, kept: a per-process memo key.
   const key = sha256Hex(
      JSON.stringify([notebook, notes, notesByGiven(givens)]),
   );
   const cached = byNotes.get(key);
   if (cached !== undefined) {
      annotationFindingsCacheStats.hits++;
      byNotes.delete(key);
      byNotes.set(key, cached);
      return cached;
   }
   annotationFindingsCacheStats.misses++;
   const findings = annotationNearMisses(notes, {
      rollupKeys: notebook,
      givens,
   });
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

/** A `.malloynb` cell as far as placing a finding goes. */
export interface FindingCell {
   /** The cell's first line in the file, 0-based. */
   line?: number;
   /** The IR the cell compiled to, whose `modelID` its notes' locations name. */
   modelDef?: { modelID?: string };
}

/**
 * A finding's position in the file: a `.malloynb` cell compiles as a
 * document of its own, so a note in one is placed at its cell's line.
 */
export function atFileLine(
   finding: AnnotationFinding,
   cells: readonly FindingCell[] | undefined,
): AnnotationFinding {
   const at = finding.at;
   const cell = at
      ? cells?.find(
           (c) => c.line !== undefined && c.modelDef?.modelID === at.url,
        )
      : undefined;
   if (!at || cell?.line === undefined) return finding;
   const shift = (p: { line: number; character: number }) => ({
      ...p,
      line: p.line + cell.line!,
   });
   return {
      ...finding,
      at: {
         ...at,
         range: { start: shift(at.range.start), end: shift(at.range.end) },
      },
   };
}
