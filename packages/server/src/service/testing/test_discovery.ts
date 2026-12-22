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

import type { DocumentLocation, ModelDef } from "@malloydata/malloy";
import {
   publisherRouteOf,
   type AnnotationFinding,
} from "../core/annotations/annotation_reader";
import type { PlacedNote } from "../core/annotations/annotation_placement";
import {
   TEST_INVALID_CODE,
   TEST_PLACEMENTS,
   type TestPlacement,
} from "../core/annotations/test_keys";
import { isTestPath } from "./test_files";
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

/** The model's givens marked `#(secure)`, by name. */
export function secureGivenNames(modelDef: ModelDef): string[] {
   const out: string[] = [];
   for (const given of Object.values(modelDef.givens ?? {})) {
      const a = given.annotations as
         | { notes?: { text: string }[]; blockNotes?: { text: string }[] }
         | undefined;
      const notes = [...(a?.notes ?? []), ...(a?.blockNotes ?? [])];
      // The route as the registry reads it, never a match in another note's text.
      if (
         notes.some((n) => publisherRouteOf(n.text.trimStart()) === "secure")
      ) {
         out.push(given.name);
      }
   }
   return out;
}

/**
 * A `test-invalid` for each note whose test sets a `#(secure)` given while
 * writing `run_as="system"` (D6): a secure given is the caller's, so the
 * test can only run as one. Decided from the model, so the load reports it;
 * one per note, a `cases=` note's cases included.
 */
export function secureSystemTestFindings(
   tests: readonly TestDeclaration[],
   secureGivens: ReadonlySet<string>,
): AnnotationFinding[] {
   if (secureGivens.size === 0) return [];
   const out: AnnotationFinding[] = [];
   const seen = new Set<string>();
   for (const t of tests) {
      if (t.runAs !== "system" || !t.runAsWritten) continue;
      const secure = Object.keys(t.setup.givens).filter((g) =>
         secureGivens.has(g),
      );
      if (secure.length === 0) continue;
      const key = JSON.stringify([t.subject, t.at?.url, t.at?.range.start]);
      if (seen.has(key)) continue;
      seen.add(key);
      out.push({
         route: "test",
         outcome: "malformed",
         code: TEST_INVALID_CODE,
         message: `\`#(test)\` on ${t.subject} sets the #(secure) given ${secure.join(", ")} but writes run_as="system"`,
         rewrite: 'a secure given is the caller\'s, so write run_as="caller"',
         subject: t.subject,
         ...(t.at ? { at: t.at } : {}),
      });
   }
   return out;
}

/** A model file of a package, as a package-wide test check reads it. */
export interface PackageTestModel {
   /** Package-relative. */
   modelPath: string;
   /** The tests its own notes declare. */
   tests: readonly Pick<TestDeclaration, "name" | "subject" | "at">[];
   /** Its text, when the load has it. */
   text?: string;
}

/**
 * The `test-invalid` findings the load decides across a package's model
 * files, by file: a test name another model file also declares (D4; two in
 * one file are that file's own finding), and a `#(test)` note written above
 * `primary_key:`, which Malloy drops, so it would check nothing. Test files
 * are left out: they are the test run's to report.
 */
export function packageTestFindings(
   models: readonly PackageTestModel[],
): [string, AnnotationFinding[]][] {
   const served = [...models]
      .filter((m) => !isTestPath(m.modelPath.split("\\").join("/")))
      .sort((a, b) => a.modelPath.localeCompare(b.modelPath));
   const filesOf = new Map<string, string[]>();
   for (const m of served) {
      for (const name of new Set(m.tests.map((t) => t.name))) {
         filesOf.set(name, [...(filesOf.get(name) ?? []), m.modelPath]);
      }
   }
   const out: [string, AnnotationFinding[]][] = [];
   for (const m of served) {
      const findings: AnnotationFinding[] = [];
      const reported = new Set<string>();
      for (const t of m.tests) {
         const files = filesOf.get(t.name) ?? [];
         // The first file keeps the name; each later one is told.
         if (files.length < 2 || files[0] === m.modelPath) continue;
         if (reported.has(t.name)) continue;
         reported.add(t.name);
         findings.push({
            route: "test",
            outcome: "malformed",
            code: TEST_INVALID_CODE,
            message: `${files[0]} also declares a test named \`${t.name}\` (a test's name is its key in the package's results)`,
            rewrite: "give this one its own `name=`",
            subject: t.subject,
            ...(t.at ? { at: t.at } : {}),
         });
      }
      for (const at of m.text === undefined
         ? []
         : primaryKeyNoteProblems(m.text)) {
         findings.push({
            route: "test",
            outcome: "malformed",
            code: TEST_INVALID_CODE,
            message:
               "a #(test) note above primary_key: is dropped by Malloy, so it checks nothing",
            rewrite:
               'write unique=["<key>"] on the source, or unique on the key\'s dimension',
            at: lineAt(m.modelPath, at.line, at.column),
         });
      }
      if (findings.length > 0) out.push([m.modelPath, findings]);
   }
   return out;
}

/** A 1-based line and column as a finding's location. */
function lineAt(url: string, line: number, column: number): DocumentLocation {
   const start = { line: line - 1, character: column - 1 };
   return { url, range: { start, end: start } };
}

/**
 * Each `#(test)` note written above `primary_key:`, which Malloy drops
 * without a word (testing design, open question 14): a key test there would
 * silently check nothing.
 */
export function primaryKeyNoteProblems(
   text: string,
): { line: number; column: number }[] {
   const lines = text.split(/\r?\n/);
   const out: { line: number; column: number }[] = [];
   for (let i = 0; i < lines.length; i++) {
      if (!/^\s*primary_key\s*:/.test(lines[i])) continue;
      // Every note in the group right above it: Malloy drops them all.
      const group: { line: number; column: number }[] = [];
      let j = i - 1;
      while (j >= 0) {
         const prev = lines[j].trim();
         if (prev === "" || prev.startsWith("//") || prev.startsWith("--")) {
            j--;
            continue;
         }
         // A line note, or the opening of a block note that ends here. Its
         // route is the registry's to read.
         const opens =
            prev === "|#"
               ? lines
                    .slice(0, j)
                    .findLastIndex((l) => l.trimStart().startsWith("#|"))
               : prev.startsWith("#")
                 ? j
                 : -1;
         if (opens < 0) break;
         const note = lines
            .slice(opens, j + 1)
            .join("\n")
            .trimStart();
         if (publisherRouteOf(note) === "test") {
            group.push({
               line: opens + 1,
               column: lines[opens].indexOf("#") + 1,
            });
         }
         j = opens - 1;
      }
      out.push(...group.reverse());
   }
   return out;
}
