// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Finding a model's tests: every authored `#(test)` note, read where it is
 * written. The load's annotation scan (annotation_near_miss.ts) and the test
 * runner read notes the same way, so a note the load accepts is a test the
 * runner runs, and a note the load refuses is never run.
 *
 * Inherited notes (a source that `extend`s another) are left out by the
 * walk (`authoredNotes`), which places a note where it is first found: a
 * test runs once, on the object whose own note declares it (open question 3).
 */

import {
   publisherRouteOf,
   type AnnotationFinding,
} from "../core/annotations/annotation_reader";
import type { PlacedNote } from "../core/annotations/annotation_placement";
import {
   TEST_PLACEMENTS,
   type TestPlacement,
} from "../core/annotations/test_keys";
import {
   duplicateNameFindings,
   readTestNote,
   type TestDeclaration,
} from "./test_note";

function isTestPlacement(p: string | undefined): p is TestPlacement {
   return (TEST_PLACEMENTS as readonly string[]).includes(p ?? "");
}

/**
 * The tests among `notes`, and the findings on them: each note read on its
 * own, then each name used twice. A note the registry's checks refuse (a
 * misplaced note, one before a statement that declares several fields, an
 * output field's) is theirs to report, and declares nothing here.
 */
export function readTestNotes(
   notes: Iterable<PlacedNote & { output?: true }>,
): {
   tests: TestDeclaration[];
   findings: AnnotationFinding[];
} {
   const tests: TestDeclaration[] = [];
   const findings: AnnotationFinding[] = [];
   for (const note of notes) {
      if (note.output) continue;
      if (publisherRouteOf(note.text.trimStart()) !== "test") continue;
      if (!isTestPlacement(note.placement)) continue;
      if (note.statement && note.statement.fields.length > 1) continue;
      const reading = readTestNote(
         note.text,
         note.placement,
         note.subject ?? "",
         note.at,
      );
      tests.push(...reading.tests);
      findings.push(...reading.findings);
   }
   findings.push(...duplicateNameFindings(tests));
   return { tests, findings };
}
