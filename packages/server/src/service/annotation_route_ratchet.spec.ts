// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The route ratchet: which route a note is on is decided by the registry
 * (`routeOfNote`, `isOnRoute`, `declaresRoute`, `sigilLineOpens` in
 * annotation_reader.ts), never by a regular expression or a `startsWith`
 * over the note's text. Each file below keeps the reads it has on purpose
 * (near-miss and typo scans, the lexer and text surgery, lint over
 * uncompiled text, the frozen `#(filter)` tokenizer), counted; a new read,
 * or one more in a listed file, fails here. A count that drops is lowered.
 */

import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import * as ts from "typescript";

const SRC_DIR = path.resolve(__dirname, "..");

/**
 * A note prefix in a regular expression: `#`, any of `#`, `|`, whitespace or
 * `?` after it, then a bracket, a sigil or a block bar (`/^#\(doc\)/`,
 * `/^##?\|?"/`, `/#@\s*persist/`, `/^#\s*\(/`).
 */
const NOTE_PREFIX =
   /#(?:#|\\\||\\s[*+?]?|\[ \\t\]\*|\?|\{1,2\})*(?:\\\(|\\\[|\\\{|<|@|"|\\\||\[\(\[\{<\])/;

/** Route reads in one file: note-prefix regexes and `startsWith("#…")` tests. */
function routeReads(file: string): number {
   const text = fs.readFileSync(file, "utf8");
   const sf = ts.createSourceFile(file, text, ts.ScriptTarget.Latest, true);
   let n = 0;
   const visit = (node: ts.Node): void => {
      if (
         node.kind === ts.SyntaxKind.RegularExpressionLiteral &&
         NOTE_PREFIX.test(node.getText(sf))
      ) {
         n++;
      }
      if (
         ts.isCallExpression(node) &&
         ts.isPropertyAccessExpression(node.expression) &&
         node.expression.name.text === "startsWith"
      ) {
         const arg = node.arguments[0];
         if (arg && ts.isStringLiteral(arg) && /^#[#(@"|[{<]/.test(arg.text)) {
            n++;
         }
      }
      ts.forEachChild(node, visit);
   };
   visit(sf);
   return n;
}

/** The reads kept on purpose, by file. */
const KEPT: Record<string, number> = {
   // A `#` in a path's character class, not a note.
   "mcp/tools/search_database_schema_tool.ts": 1,
   // A fail-closed gate prefilter and the egress scrub, wider than the routes.
   "retrieval/model/catalog.ts": 1,
   "retrieval/shared.ts": 1,
   // Near-miss and typo scans: they match what the registry does not read.
   "service/annotation_near_miss.ts": 5,
   "service/annotation_placement.ts": 1,
   "service/authorize.ts": 1,
   "service/index_note.ts": 7,
   // The registry itself.
   "service/annotation_reader.ts": 10,
   // The extract prefilter, and the spans of notes for text surgery.
   "service/extracts/extract_scan.ts": 4,
   "service/malloy_lexer_core.ts": 3,
   "service/materialization/text/declaration_text.ts": 1,
   "service/materialization/text/field_notes.ts": 1,
   "service/materialization/text/persist_blanking.ts": 1,
   "service/materialization/text/persist_companion.ts": 1,
   // Report detection and lint over uncompiled text, and the MOTLY route test.
   "service/model.ts": 1,
   "service/motly.ts": 1,
   "service/notebook.ts": 1,
   "service/notebook_lint.ts": 6,
   // The given-annotation field kept deliberately narrow for a client.
   "service/report_manifest.ts": 1,
   // Test helpers that rewrite fixture text.
   "test_helpers/conformance/answer_difference.ts": 1,
   "test_helpers/conformance/plan_diff.ts": 4,
   "test_helpers/conformance/plan_diff_twins.ts": 4,
   "test_helpers/conformance/plan_snapshot.ts": 4,
   "test_helpers/persist_corpus.ts": 2,
};

describe("the route ratchet", () => {
   it("decides a note's route only through the registry", () => {
      const actual: Record<string, number> = {};
      for (const rel of fs.readdirSync(SRC_DIR, {
         recursive: true,
         encoding: "utf8",
      })) {
         if (!/\.tsx?$/.test(rel) || /\.spec\.tsx?$/.test(rel)) continue;
         const n = routeReads(path.join(SRC_DIR, rel));
         if (n > 0) actual[rel.split(path.sep).join("/")] = n;
      }
      expect(actual).toEqual(KEPT);
   });

   it("counts a note prefix however it is written", () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "ratchet-"));
      const reads = (code: string) => {
         const file = path.join(dir, "f.ts");
         fs.writeFileSync(file, code);
         return routeReads(file);
      };
      for (const code of [
         "const A = /^#\\(classification\\)/;",
         "const A = /^#\\s*\\(\\s*(classification|carries)\\s*\\)/;",
         'const A = /^##?\\|?"/;',
         "const A = /#@\\s*persist/;",
         'const A = t.startsWith("#@");',
         'const A = t.startsWith("##");',
      ]) {
         expect({ code, reads: reads(code) }).toEqual({ code, reads: 1 });
      }
      for (const code of [
         "const A = /[^:/?#\\s]*/;",
         'const A = "write #(doc) here";',
         'const A = t.startsWith("--");',
      ]) {
         expect({ code, reads: reads(code) }).toEqual({ code, reads: 0 });
      }
      fs.rmSync(dir, { recursive: true, force: true });
   });
});
