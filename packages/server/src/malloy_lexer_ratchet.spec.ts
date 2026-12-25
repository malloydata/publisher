// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The lexer ratchet. Publisher reads Malloy and MOTLY text through Malloy's
 * public API. The hand-written readers it still has (`malloy_lexer_core.ts`,
 * its wrapper `materialization/text/malloy_lexer.ts`, and the gate grammar
 * `authorize_grammar.ts`) are copies of compiler knowledge that wait for a
 * parse-only Malloy API, so who loads them is counted here, per file, and
 * the counts may only shrink.
 *
 * It counts, in the server's and the SDK's non-test sources:
 * - IMPORTERS: each `import`, `export … from`, `require` or `import()` of one
 *   of the reader modules above;
 * - TOKENIZERS: each declaration of a tokenizer (a function, method, class or
 *   const named `tokenize…`, `lex…`, `…Lexer` or `…Tokenizer`), and each use
 *   of a Malloy parser class or ANTLR (`MalloyLexer`, `MalloyParser`,
 *   `CommonTokenStream`, `CharStreams`, a module path holding `antlr`).
 *
 * A new file on either list, or one more in a listed file, fails: read the
 * text through a public Malloy API (`Malloy.parse`, `malloyToQuery`,
 * `Annotations.parseAsTag`, `routeOf`), or extend the reader that already
 * exists and mark the site `// MALLOY-GAP(unfiled): <the Malloy API that
 * would replace it>`. A count that drops is lowered below in the same change.
 *
 * Known limits: it reads names, not behaviour. A character loop that scans
 * Malloy text under another name is not seen; review catches those. A SQL
 * tokenizer (DuckDB's statement gate) matches the name rule and is listed
 * with the others; it is not a Malloy reader.
 */

import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import * as ts from "typescript";

const PACKAGES = path.resolve(__dirname, "..", "..");
const ROOTS = ["server/src", "sdk/src"];

/** The reader modules, by file name without its extension. */
const READER_MODULES = new Set([
   "malloy_lexer_core",
   "malloy_lexer",
   "authorize_grammar",
]);

/** A declared name that is a tokenizer. */
const TOKENIZER_NAME = /^(tokeni[sz]e|lex)([A-Z_]|$)|(Lexer|Tokenizer)$/;

/** Parser classes and runtimes that tokenize Malloy text. */
const PARSER_NAMES = new Set([
   "MalloyLexer",
   "MalloyParser",
   "CommonTokenStream",
   "CharStreams",
]);

/** The files that load a reader module today, with how many loads. */
const IMPORTERS: Record<string, number> = {
   "server/src/service/core/query_text.ts": 2,
   "server/src/service/entities/field_helpers.ts": 1,
   "server/src/service/entities/model_text.ts": 1,
   "server/src/service/extracts/extract_query_checks.ts": 1,
   "server/src/service/extracts/extract_reroot_query.ts": 1,
   "server/src/service/governance/access_gates.ts": 1,
   "server/src/service/governance/authorize.ts": 2,
   "server/src/service/governance/gate_classification.ts": 1,
   // Which models the retired-route check above has to read.
   "server/src/service/governance/load_walk.ts": 1,
   "server/src/service/materialization/plan/materialize_build_copy.ts": 1,
   "server/src/service/materialization/plan/materialize_read_time.ts": 1,
   "server/src/service/materialization/plan/rollup_measure_grammar.ts": 1,
   "server/src/service/materialization/plan/rollup_plan.ts": 1,
   "server/src/service/materialization/reads/gate_reads.ts": 1,
   "server/src/service/materialization/serve/served_copy.ts": 2,
   "server/src/service/materialization/serve/served_copy_checks.ts": 1,
   "server/src/service/materialization/serve/served_copy_containment.ts": 1,
   "server/src/service/materialization/serve/served_copy_serve.ts": 1,
   "server/src/service/materialization/text/declaration_text.ts": 2,
   "server/src/service/materialization/text/definition_cut.ts": 2,
   "server/src/service/materialization/text/inlined_join_text.ts": 2,
   "server/src/service/materialization/text/kept_ancestors.ts": 2,
   "server/src/service/materialization/text/malloy_lexer.ts": 1,
   "server/src/service/materialization/text/persist_blanking.ts": 2,
   "server/src/service/materialization/text/read_text.ts": 1,
   "server/src/service/model/duckdb_old_sql.ts": 1,
   "server/src/service/package/join_bypass.ts": 1,
};

/** The files that declare a tokenizer or use a Malloy parser class today. */
const TOKENIZERS: Record<string, number> = {
   "sdk/src/components/ModelViewer/modelGivens.ts": 1,
   "server/src/service/core/malloy_lexer_core.ts": 1,
   "server/src/service/core/query_text.ts": 1,
   "server/src/service/duckdb/duckdb_lockdown.ts": 1,
   "server/src/service/governance/authorize.ts": 2,
   "server/src/service/governance/filter.ts": 1,
   "server/src/service/materialization/plan/rollup_measure_grammar.ts": 1,
};

function sources(dir: string): string[] {
   return fs.readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) {
         return entry.name === "node_modules" ||
            entry.name === "test_helpers" ||
            entry.name === "__tests__"
            ? []
            : sources(full);
      }
      return /\.tsx?$/.test(entry.name) &&
         !/\.(spec|test)\.tsx?$/.test(entry.name) &&
         !entry.name.endsWith(".d.ts")
         ? [full]
         : [];
   });
}

/** The module path a node loads, when it is an import, an export, a require or an import(). */
function loadedModulePath(node: ts.Node): string | undefined {
   if (
      (ts.isImportDeclaration(node) || ts.isExportDeclaration(node)) &&
      node.moduleSpecifier &&
      ts.isStringLiteralLike(node.moduleSpecifier)
   ) {
      return node.moduleSpecifier.text;
   }
   if (ts.isCallExpression(node)) {
      const callee = node.expression;
      const loads =
         callee.kind === ts.SyntaxKind.ImportKeyword ||
         (ts.isIdentifier(callee) && callee.text === "require");
      const first = node.arguments[0];
      if (loads && first && ts.isStringLiteralLike(first)) return first.text;
   }
   return undefined;
}

/** Whether a module path names one of the reader modules. */
function isReaderModule(modulePath: string): boolean {
   if (!modulePath.startsWith(".")) return false;
   const base = modulePath.split("/").pop() ?? "";
   return READER_MODULES.has(base.replace(/\.(ts|js)$/, ""));
}

/** The name a declaration binds, when it binds one a tokenizer could have. */
function declaredName(node: ts.Node): string | undefined {
   if (
      (ts.isFunctionDeclaration(node) ||
         ts.isClassDeclaration(node) ||
         ts.isMethodDeclaration(node)) &&
      node.name &&
      ts.isIdentifier(node.name)
   ) {
      return node.name.text;
   }
   if (
      ts.isVariableDeclaration(node) &&
      ts.isIdentifier(node.name) &&
      node.initializer &&
      (ts.isArrowFunction(node.initializer) ||
         ts.isFunctionExpression(node.initializer) ||
         ts.isClassExpression(node.initializer))
   ) {
      return node.name.text;
   }
   return undefined;
}

function countsIn(
   file: string,
   text: string = fs.readFileSync(file, "utf8"),
): { importers: number; tokenizers: number } {
   const sf = ts.createSourceFile(
      file,
      text,
      ts.ScriptTarget.Latest,
      true,
      file.endsWith(".tsx") ? ts.ScriptKind.TSX : ts.ScriptKind.TS,
   );
   let importers = 0;
   let tokenizers = 0;
   const visit = (node: ts.Node): void => {
      const loaded = loadedModulePath(node);
      if (loaded !== undefined) {
         if (isReaderModule(loaded)) importers++;
         if (/antlr/i.test(loaded)) tokenizers++;
      }
      const name = declaredName(node);
      if (name !== undefined && TOKENIZER_NAME.test(name)) tokenizers++;
      if (ts.isIdentifier(node) && PARSER_NAMES.has(node.text)) tokenizers++;
      ts.forEachChild(node, visit);
   };
   visit(sf);
   return { importers, tokenizers };
}

function scan(): {
   importers: Record<string, number>;
   tokenizers: Record<string, number>;
} {
   const importers: Record<string, number> = {};
   const tokenizers: Record<string, number> = {};
   for (const root of ROOTS) {
      for (const file of sources(path.join(PACKAGES, root))) {
         const key = path.relative(PACKAGES, file).split(path.sep).join("/");
         const n = countsIn(file);
         if (n.importers > 0) importers[key] = n.importers;
         if (n.tokenizers > 0) tokenizers[key] = n.tokenizers;
      }
   }
   return { importers, tokenizers };
}

const RULE =
   "read the text through a public Malloy API, or extend the reader that " +
   "already exists and mark the site `// MALLOY-GAP(unfiled): <Malloy API>`";

/** The problems of one list against its allowance. */
function ratchet(
   list: string,
   found: Record<string, number>,
   allowed: Record<string, number>,
): string[] {
   const problems: string[] = [];
   for (const [file, n] of Object.entries(found)) {
      const max = allowed[file] ?? 0;
      if (n > max) {
         problems.push(`${file}: ${n} ${list}, ${max} allowed. ${RULE}.`);
      }
   }
   for (const [file, max] of Object.entries(allowed)) {
      const n = found[file] ?? 0;
      if (n < max) {
         problems.push(
            `${file}: ${n} ${list}, down from ${max}. Lower its entry in ` +
               `${list.toUpperCase()} (malloy_lexer_ratchet.spec.ts) to ${n}` +
               (n === 0 ? ", by deleting it." : "."),
         );
      }
   }
   return problems;
}

describe("Malloy and MOTLY text readers", () => {
   it("are loaded and declared only at the sites already counted, and the counts only shrink", () => {
      const found = scan();
      expect([
         ...ratchet("importers", found.importers, IMPORTERS),
         ...ratchet("tokenizers", found.tokenizers, TOKENIZERS),
      ]).toEqual([]);
      // Parsing every file is slow on a cold, loaded machine.
   }, 30_000);

   const cases: [string, string, { importers: number; tokenizers: number }][] =
      [
         [
            "a comment and a string",
            '// import { lexAll } from "./malloy_lexer_core";\nconst s = "./authorize_grammar";',
            { importers: 0, tokenizers: 0 },
         ],
         [
            "reader imports",
            [
               'import { lexAll } from "./malloy_lexer_core";',
               'export { x } from "../text/malloy_lexer";',
               'const g = require("./authorize_grammar");',
               'const l = import("../../service/malloy_lexer_core.js");',
            ].join("\n"),
            { importers: 4, tokenizers: 0 },
         ],
         [
            "a package of the same name",
            'import x from "malloy_lexer_core";',
            { importers: 0, tokenizers: 0 },
         ],
         [
            "tokenizer declarations",
            [
               "function tokenize(s: string) {}",
               "const lexNote = (s: string) => s;",
               "class NoteLexer {}",
               "class X { tokenizeBody() {} }",
               "const MotlyTokenizer = class {};",
            ].join("\n"),
            { importers: 0, tokenizers: 5 },
         ],
         [
            "names that are not tokenizers",
            "function lexical() {} const lexicon = 1; function tokens() {} const lexer = 1;",
            { importers: 0, tokenizers: 0 },
         ],
         [
            "a Malloy parser class and ANTLR",
            'import { CommonTokenStream } from "antlr4ts";\nconst l = new MalloyLexer(s);',
            { importers: 0, tokenizers: 3 },
         ],
      ];
   for (const [name, code, expected] of cases) {
      it(`counts ${JSON.stringify(expected)} in ${name}`, () => {
         expect(countsIn("probe.ts", code)).toEqual(expected);
      });
   }
});
