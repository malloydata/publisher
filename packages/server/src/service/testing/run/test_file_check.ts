// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Plain check mode's read of a package's test files (`publisher --check`
 * without `--check-tests`). The load skips test files (test_files.ts), so a
 * malformed `#(test)` note there would otherwise pass the check and fail only
 * the test run. This reads each note's text, with no compile and no run:
 * a near miss of the route (`test-near-miss`), a note that does not parse
 * (`test-unparseable`), and a key no placement reads (`test-unknown-key`).
 * What needs the compiled model (a key at the wrong placement, a value of
 * the wrong type, two tests with one name) is the test run's to report.
 */

import type { DocumentLocation } from "@malloydata/malloy";
import fs from "fs";
import path from "path";
import { pathToFileURL } from "url";
import { publisherRouteOf } from "../../core/annotations/annotation_reader";
import {
   TEST_NEAR_MISS_CODE,
   TEST_UNKNOWN_KEY_CODE,
   TEST_UNPARSEABLE_CODE,
} from "../../core/annotations/test_keys";
import { annotationNearMisses } from "../../model/annotation_near_miss";
import { isTestPath, TESTS_DIRECTORY } from "../test_files";
import { parseTestNote } from "../test_note";

/** One malformed note in a test file. */
export interface TestFileFinding {
   /** Package-relative, with `/`. */
   file: string;
   /** One-based. */
   line: number;
   /** One-based. */
   column: number;
   code: string;
   message: string;
}

/** The codes a parse-only read reports. */
const PARSE_CODES: ReadonlySet<string> = new Set([
   TEST_NEAR_MISS_CODE,
   TEST_UNPARSEABLE_CODE,
   TEST_UNKNOWN_KEY_CODE,
]);

/** The package's test files: `*.test.malloy`, and every model under `tests/`. */
export function testFiles(packageDir: string): string[] {
   const out: string[] = [];
   const walk = (rel: string) => {
      let entries: fs.Dirent[];
      try {
         entries = fs.readdirSync(path.join(packageDir, rel), {
            withFileTypes: true,
         });
      } catch {
         return;
      }
      for (const entry of entries) {
         if (entry.name.startsWith(".") || entry.name === "node_modules")
            continue;
         const next = rel ? `${rel}/${entry.name}` : entry.name;
         if (entry.isDirectory()) {
            if (
               next === `${TESTS_DIRECTORY}/fixtures` ||
               next === `${TESTS_DIRECTORY}/expected`
            )
               continue;
            walk(next);
         } else if (
            entry.isFile() &&
            entry.name.endsWith(".malloy") &&
            isTestPath(next)
         ) {
            out.push(next);
         }
      }
   };
   walk("");
   return out.sort();
}

/**
 * The `#` notes in a model's text, each with where it starts: a line note
 * (`#(test) unique`), or a block note (`#|(test) … |#`) to its close. A
 * `##` note is the model file's, which `#(test)` never attaches to.
 */
export function notesInText(
   text: string,
   url: string,
): { text: string; at: DocumentLocation }[] {
   const lines = text.split(/\r?\n/);
   const out: { text: string; at: DocumentLocation }[] = [];
   for (let i = 0; i < lines.length; i++) {
      const column = lines[i].search(/\S/);
      if (column < 0) continue;
      const trimmed = lines[i].slice(column);
      if (!trimmed.startsWith("#") || trimmed.startsWith("##")) continue;
      let note = trimmed;
      let end = i;
      if (trimmed.startsWith("#|")) {
         // A block note runs to its `|#`, which closes it and is no part of
         // its text, as Malloy reads it.
         while (end + 1 < lines.length && !lines[end].includes("|#")) {
            end++;
            note += `\n${lines[end]}`;
         }
         note = note.replace(/\|#[^]*$/, "").trimEnd();
      }
      out.push({
         text: note,
         at: {
            url,
            range: {
               start: { line: i, character: column },
               end: { line: end, character: lines[end].length },
            },
         },
      });
      i = end;
   }
   return out;
}

/** The malformed `#(test)` notes in one model's text, parsed only. */
export function testNoteParseFindings(
   text: string,
   file: string,
   url: string = pathToFileURL(file).href,
): TestFileFinding[] {
   const notes = notesInText(text, url);
   const findings = [
      // No placement is known without a compile, so only the spelling is
      // judged here: a note whose placement is unknown is not checked.
      ...annotationNearMisses(notes, { testFiles: true }).filter(
         (f) => f.code === TEST_NEAR_MISS_CODE,
      ),
      ...notes
         .filter((note) => publisherRouteOf(note.text) === "test")
         .flatMap((note) => parseTestNote(note.text, file, note.at).findings),
   ];
   return findings
      .filter((f) => PARSE_CODES.has(f.code))
      .map((f) => ({
         file,
         line: (f.at?.range.start.line ?? 0) + 1,
         column: (f.at?.range.start.character ?? 0) + 1,
         code: f.code,
         message: `${f.message}${f.rewrite ? `; ${f.rewrite}` : ""}`,
      }));
}

/** Every malformed `#(test)` note in a package's test files, parsed only. */
export function testFileParseFindings(packageDir: string): TestFileFinding[] {
   return testFiles(packageDir).flatMap((rel) => {
      const absolute = path.join(packageDir, rel);
      let text: string;
      try {
         text = fs.readFileSync(absolute, "utf8");
      } catch {
         // An unreadable test file is the test run's to report.
         return [];
      }
      return testNoteParseFindings(text, rel, pathToFileURL(absolute).href);
   });
}
