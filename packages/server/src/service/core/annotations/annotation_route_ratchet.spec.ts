// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The route ratchet: which route a note is on is decided by the registry
 * (`routeOfNote`, `isOnRoute`, `declaresRoute`, `sigilLineOpens` in
 * annotation_reader.ts), never by a regular expression, a `RegExp` or a
 * string test (`startsWith`, `includes`, `indexOf`) over the note's text. Each file below keeps the reads it has on purpose
 * (near-miss and typo scans, the lexer and text surgery, lint over
 * uncompiled text, the frozen `#(filter)` tokenizer), counted; a new read,
 * or one more in a listed file, fails here. A count that drops is lowered.
 * The same holds for parsing a route's tag (`tagParses`), across the whole
 * server.
 */

import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import * as ts from "typescript";

const SRC_DIR = path.resolve(__dirname, "../../..");

/**
 * A note prefix in a regular expression: `#`, any of `#`, `|`, whitespace or
 * `?` after it, then a bracket, a sigil or a block bar (`/^#\(doc\)/`,
 * `/^##?\|?"/`, `/#@\s*persist/`, `/^#\s*\(/`).
 */
const NOTE_PREFIX =
   /#(?:#|\\\||\\s[*+?]?|\[ \\t\]\*|\?|\{1,2\})*(?:\\\(|\\\[|\\\{|<|@|"|\\\||\[\(\[\{<\])/;

/** A governance route word in a regular expression: `/secure/i`, `/\(classification\)/`. */
const GOVERNANCE_WORD =
   /classification|carries|secure|authorize|access_filter/i;

/** A string that opens with a note prefix: `"#("`, `"#@"`, `"##"`. */
const NOTE_PREFIX_STRING = /^#[#(@"|[{<]/;

/** The string methods a test of a note's text calls with a prefix. */
const TEXT_TESTS = new Set([
   "startsWith",
   "includes",
   "indexOf",
   "lastIndexOf",
   "endsWith",
   "search",
   "match",
]);

/**
 * Route reads in one file: a regular expression literal holding a note
 * prefix or a governance route word, a `RegExp(...)` built from anything
 * (a string, a template, `String.raw`) holding either, and a string test
 * (`startsWith`, `includes`, `indexOf`, `lastIndexOf`, `endsWith`, `search`,
 * `match`) with a string that opens with a note prefix. Its limits: a
 * pattern or prefix held in a variable, or assembled from pieces, is not
 * seen; review catches those.
 */
function routeReads(file: string): number {
   const text = fs.readFileSync(file, "utf8");
   const sf = ts.createSourceFile(file, text, ts.ScriptTarget.Latest, true);
   let n = 0;
   const visit = (node: ts.Node): void => {
      if (node.kind === ts.SyntaxKind.RegularExpressionLiteral) {
         const source = node.getText(sf);
         if (NOTE_PREFIX.test(source) || GOVERNANCE_WORD.test(source)) n++;
      }
      const built =
         (ts.isNewExpression(node) || ts.isCallExpression(node)) &&
         ts.isIdentifier(node.expression) &&
         node.expression.text === "RegExp"
            ? node.arguments?.[0]
            : undefined;
      if (built) {
         const pattern = built.getText(sf);
         if (/#[#|@"([{<\\]/.test(pattern) || GOVERNANCE_WORD.test(pattern)) {
            n++;
         }
      }
      if (
         ts.isCallExpression(node) &&
         ts.isPropertyAccessExpression(node.expression) &&
         TEXT_TESTS.has(node.expression.name.text)
      ) {
         const arg = node.arguments[0];
         if (
            arg &&
            (ts.isStringLiteral(arg) ||
               ts.isNoSubstitutionTemplateLiteral(arg)) &&
            NOTE_PREFIX_STRING.test(arg.text)
         ) {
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
   // Not a note: a database's "not authorized" error text, and
   // credential-redaction patterns.
   "errors.ts": 1,
   "redaction.ts": 1,
   "relation_errors.ts": 3,
   // A fail-closed gate prefilter and the egress scrub, wider than the routes.
   "retrieval/model/catalog.ts": 1,
   "retrieval/shared.ts": 1,
   // Near-miss and typo scans: they match what the registry does not read.
   "service/core/annotations/annotation_placement.ts": 1,
   "service/model/annotation_near_miss.ts": 5,
   // The caller-text refusal: a case-insensitive superset of every spelling
   // of a gate, `#(classification)` and `#(carries)`, so a caller's query
   // that declares one is refused (fail closed); it is wider than the
   // registry on purpose and decides no route of an author's note.
   "service/core/annotations/index_note.ts": 7,
   "service/governance/authorize.ts": 4,
   // The retired-preaggregate scan: a glued, spaced or cased spelling
   // fails the load, so it reads wider than the registry.
   "service/core/annotations/retired_preaggregate.ts": 2,
   // Mutation testing deletes `#(authorize)` and `#(access_filter)` lines
   // from a copy of a model, as text, to see whether a test notices: it
   // edits the text and decides no note's route.
   "service/testing/run/mutation.ts": 2,
   // A `#(test)` note above `primary_key:`, which Malloy drops: only the
   // text shows it (a line note, and a block note's opening), and the
   // registry still decides its route.
   "service/testing/test_discovery.ts": 1,
   // A test file a server holds that writes a `#(test)` note at all, which
   // a server run reports as not run (test-file-not-run).
   "service/testing/run/runner.ts": 1,
   // Plain check mode's parse of a test file, which nothing compiles: a
   // `#` line and a block note's opening and close mark where each note's
   // text runs, and the registry still decides its route.
   "service/testing/run/test_file_check.ts": 2,
   // Fixture coverage reads each statement's `conn.table()` handles before
   // anything compiles (interim, while fixtures swap connections): a note
   // line, a block note's opening and a `#(test)` note mark where a
   // statement starts and whether it is tested, and a note's lines, a block
   // note's whole prose included, are left out of the handle scan. It
   // blanks text and decides no note's route.
   "service/testing/fixture_coverage.ts": 4,
   // The registry itself.
   "service/core/annotations/annotation_reader.ts": 12,
   // The annotation size bound's fallback without Malloy's lexer: any block
   // opener, so it over-measures and decides no route.
   "service/compile/annotation_size.ts": 1,
   // The extract prefilter, and the spans of notes for text surgery.
   "service/core/malloy_lexer_core.ts": 3,
   "service/extracts/extract_scan.ts": 4,
   "service/materialization/text/declaration_text.ts": 1,
   "service/materialization/text/field_notes.ts": 1,
   "service/materialization/text/persist_blanking.ts": 1,
   // Report detection and lint over uncompiled text, and the MOTLY route test.
   "service/package/model.ts": 1,
   "service/reports/notebook.ts": 1,
   "service/reports/notebook_lint.ts": 6,
   // The given-annotation field kept deliberately narrow for a client.
   "service/reports/report_manifest.ts": 1,
   // Test helpers that rewrite fixture text.
   "test_helpers/conformance/answer_difference.ts": 1,
   "test_helpers/conformance/plan_diff.ts": 1,
   "test_helpers/conformance/plan_diff_twins.ts": 1,
   "test_helpers/conformance/plan_snapshot.ts": 2,
   "test_helpers/persist_corpus.ts": 2,
   "test_helpers/authorize_fixture.ts": 1,
};

/** The name a call is made by: `f(…)`, `x.f(…)` or `x["f"](…)`. */
function calleeName(callee: ts.Expression): string | undefined {
   if (ts.isIdentifier(callee)) return callee.text;
   if (ts.isPropertyAccessExpression(callee)) return callee.name.text;
   if (
      ts.isElementAccessExpression(callee) &&
      ts.isStringLiteralLike(callee.argumentExpression)
   ) {
      return callee.argumentExpression.text;
   }
   return undefined;
}

/** The calls that parse a tag: MOTLY directly, or Malloy's own route parse. */
const TAG_PARSES = new Set([
   "parseAnnotation",
   "parseBounded",
   "parseAsTag",
   "motlyTag",
]);

/** MOTLY's statement parser, a deep import. */
const STATEMENT_PARSER = "@malloydata/motly-ts-parser/build/parser/src/parser";

/**
 * Tag parses in one file: a call to `parseAnnotation`, `parseBounded` or
 * `.parseAsTag`, and an import of MOTLY's statement parser. A route's tag is
 * read through the registry (`readRouteTag`, `parseRouteTag`,
 * `payloadsOnRoute`), so its keys and `-key` deletions mean one thing
 * everywhere; a reader that parses a tag of its own is listed, counted.
 */
function tagParses(file: string): number {
   const text = fs.readFileSync(file, "utf8");
   const sf = ts.createSourceFile(file, text, ts.ScriptTarget.Latest, true);
   // An import is matched by the symbol it imports, whatever it is named
   // locally (`import { motlyTag as read }`).
   const aliases = new Set<string>();
   sf.forEachChild((node) => {
      const bindings =
         ts.isImportDeclaration(node) && node.importClause?.namedBindings;
      if (!bindings || !ts.isNamedImports(bindings)) return;
      for (const el of bindings.elements) {
         if (TAG_PARSES.has((el.propertyName ?? el.name).text)) {
            aliases.add(el.name.text);
         }
      }
   });
   let n = 0;
   const visit = (node: ts.Node): void => {
      if (ts.isCallExpression(node)) {
         const name = calleeName(node.expression);
         if (
            name !== undefined &&
            (TAG_PARSES.has(name) ||
               (ts.isIdentifier(node.expression) && aliases.has(name)))
         ) {
            n++;
         }
      }
      if (
         ts.isImportDeclaration(node) &&
         ts.isStringLiteral(node.moduleSpecifier) &&
         node.moduleSpecifier.text === STATEMENT_PARSER
      ) {
         n++;
      }
      ts.forEachChild(node, visit);
   };
   visit(sf);
   return n;
}

/**
 * Group reads in one file: a `.tag(…)` call. A group is read through
 * `routeGroup` (annotation_reader.ts), which finds a group a `-drill`
 * deleted and a later `drill.to=` wrote into, as the compiler applies it;
 * `tag.tag()` answers nothing for it, so no reader calls it.
 */
function groupReads(file: string): number {
   const text = fs.readFileSync(file, "utf8");
   const sf = ts.createSourceFile(file, text, ts.ScriptTarget.Latest, true);
   let n = 0;
   const visit = (node: ts.Node): void => {
      if (
         ts.isCallExpression(node) &&
         !ts.isIdentifier(node.expression) &&
         calleeName(node.expression) === "tag" &&
         node.arguments.length > 0
      ) {
         n++;
      }
      ts.forEachChild(node, visit);
   };
   visit(sf);
   return n;
}

/** The tag parses kept on purpose, by file. */
const KEPT_PARSES: Record<string, number> = {
   // The registry, and the MOTLY layer it reads routes through.
   "service/core/annotations/annotation_reader.ts": 6,
   "service/core/annotations/motly.ts": 8,
   // One note's payload, read alone by its own route's check: the route is
   // decided by the registry first.
   "service/core/annotations/annotation_placement.ts": 2,
   "service/core/annotations/dbmeta_note.ts": 1,
   "service/core/annotations/index_note.ts": 1,
   "service/core/annotations/rollup_note.ts": 1,
   "service/testing/test_note.ts": 1,
   "retrieval/model/package_entities.ts": 1,
   // Statements as written (a quoted value, a deletion), which the parsed
   // tag loses.
   "service/core/annotations/old_key_forms.ts": 1,
   "service/core/annotations/retired_preaggregate.ts": 1,
   // The `#` route read with the bare-filter-literal rescue (`motlyTag`),
   // its groups read through `routeGroup`.
   "service/entities/field_helpers.ts": 1,
   "service/governance/given.ts": 1,
   "service/package/model.ts": 3,
   "service/reports/notebook_lint.ts": 3,
   "service/reports/report.ts": 1,
   "service/reports/report_manifest.ts": 9,
   // The frozen `#(filter)` reader, byte-identical by decision.
   "service/governance/filter.ts": 1,
   "service/governance/filter_binding_guard.ts": 1,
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

   it("parses a route's tag only in the registry and the readers it lists", () => {
      const actual: Record<string, number> = {};
      for (const rel of fs.readdirSync(SRC_DIR, {
         recursive: true,
         encoding: "utf8",
      })) {
         if (!/\.tsx?$/.test(rel) || /\.spec\.tsx?$/.test(rel)) continue;
         const n = tagParses(path.join(SRC_DIR, rel));
         if (n > 0) actual[rel.split(path.sep).join("/")] = n;
      }
      expect(actual).toEqual(KEPT_PARSES);
   });

   it("reads a nested group only through routeGroup", () => {
      const actual: Record<string, number> = {};
      for (const rel of fs.readdirSync(SRC_DIR, {
         recursive: true,
         encoding: "utf8",
      })) {
         if (!/\.tsx?$/.test(rel) || /\.spec\.tsx?$/.test(rel)) continue;
         const n = groupReads(path.join(SRC_DIR, rel));
         if (n > 0) actual[rel.split(path.sep).join("/")] = n;
      }
      expect(actual).toEqual({});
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
         'const A = t.includes("#(");',
         'const A = t.indexOf("#@");',
         'const A = t.lastIndexOf("#(");',
         'const A = t.search("#@");',
         'const A = t.match("#(");',
         'const A = new RegExp("secure");',
         'const A = new RegExp(String.raw`##?\\(classification\\)`, "i");',
         "const A = /secure/i;",
         'const A = new RegExp("^#\\\\(doc\\\\)");',
         "const A = new RegExp(`#\\\\(${route}\\\\)`);",
      ]) {
         expect({ code, reads: reads(code) }).toEqual({ code, reads: 1 });
      }
      const parses = (code: string) => {
         const file = path.join(dir, "g.ts");
         fs.writeFileSync(file, code);
         return [tagParses(file), groupReads(file)];
      };
      expect(
         parses('import { motlyTag as read } from "./motly";\nread([]);'),
      ).toEqual([1, 0]);
      expect(parses('t["parseAsTag"]("@");')).toEqual([1, 0]);
      expect(
         parses('t.tag("drill");\nt["tag"]("drill");\nt?.tag("x");'),
      ).toEqual([0, 3]);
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
