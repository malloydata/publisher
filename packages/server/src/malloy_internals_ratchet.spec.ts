// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The Malloy-internals ratchet. Publisher reads Malloy through its public API;
 * every place that reaches past it is counted here, per file, and the counts
 * may only shrink.
 *
 * A site is one of, in the server's and the SDK's non-test sources:
 * - a property read of `_modelDef`, `_structDef`, `_sourceDef`, `_query`,
 *   `_explore`, `_model`, `_queryResult` or `_internal` (`x._modelDef`,
 *   `x?._query`, `x["_model"]`, and destructured: `const { _modelDef } = x`,
 *   `const { ["_structDef"]: s } = x`, `({ _model: m } = x)`);
 * - an identifier `fieldTypeDef`, `turtleDef`, `parseStep`, `tokenStream`,
 *   `vocabulary`, `MalloyTranslator`, `makeBuildId` or `_compileSQL`;
 * - `new Explore(`, `new Model(` or `new PersistSource(` on the class imported
 *   from `@malloydata/*` (Publisher's own `Model` is not one);
 * - a module path into `@malloydata/<pkg>/dist/` that is loaded: an `import`
 *   or `export ... from`, `require`, `import()`, an `import("…")` type, or a
 *   `mock`/`mock.module` path. The same text in a plain string is prose.
 *
 * It reads the code with the TypeScript parser, so comments and prose in
 * strings do not count, and an identifier counts only as a whole word.
 *
 * Known limits: it does not see a property read by a variable key
 * (`x[key]`), through `Reflect.get` or a spread, a Malloy class re-exported
 * or aliased through a local variable before `new`, or a dist path built at
 * run time. Review catches those.
 *
 * A new site, or one more in a listed file, fails: use a public Malloy API,
 * or route the read through the one adapter that already holds it and mark
 * it `// MALLOY-GAP: <reason, or the Malloy issue>`. A count that drops is
 * lowered below in the same change, so it cannot grow back.
 */

import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import * as ts from "typescript";

const PACKAGES = path.resolve(__dirname, "..", "..");
const ROOTS = ["server/src", "sdk/src"];

/** Internal properties, counted where they are read off an object. */
const INTERNAL_PROPERTIES = new Set([
   "_modelDef",
   "_structDef",
   "_sourceDef",
   "_query",
   "_explore",
   "_model",
   "_queryResult",
   "_internal",
]);

/** Internal names, counted wherever the identifier appears in code. */
const INTERNAL_NAMES = new Set([
   "fieldTypeDef",
   "turtleDef",
   "parseStep",
   "tokenStream",
   "vocabulary",
   "MalloyTranslator",
   "makeBuildId",
   "_compileSQL",
]);

/** Malloy classes Publisher must not construct: it writes Malloy text instead. */
const INTERNAL_CLASSES = new Set(["Explore", "Model", "PersistSource"]);

const DEEP_IMPORT = /@malloydata\/[^/]+\/dist(\/|$)/;

/** The sites in each file today. A file not listed has none. */
const ALLOWED: Record<string, number> = {
   "sdk/src/components/ReportBuilder/malloyTree.ts": 23,
   "server/src/service/package/load/package_load_worker.ts": 3,
   "server/src/service/compile/annotation_size.ts": 8,
   "server/src/service/governance/authorize.ts": 9,
   "server/src/service/governance/caller_joins.ts": 7,
   "server/src/service/compile/compile_document.ts": 2,
   "server/src/service/compile/compile_restriction.ts": 9,
   "server/src/service/model/compile_facts.ts": 2,
   "server/src/service/compile/compile_source.ts": 5,
   "server/src/service/query/drill_metadata.ts": 2,
   "server/src/service/entities/field_helpers.ts": 3,
   "server/src/service/extracts/extract_binding.ts": 3,
   "server/src/service/extracts/extract_result_metadata.ts": 1,
   "server/src/service/extracts/extract_scan.ts": 9,
   "server/src/service/governance/given.ts": 5,
   "server/src/service/model/ir/compiled_model.ts": 7,
   "server/src/service/model/ir/extract_query_shape.ts": 1,
   "server/src/service/model/ir/prepared_query.ts": 2,
   "server/src/service/governance/query_governor.ts": 3,
   "server/src/service/query/live_big_integers.ts": 1,
   "server/src/service/query/live_float4.ts": 1,
   "server/src/service/materialization/stored_column_types.ts": 2,
   "server/src/service/materialization/text/persist_build_ids.ts": 3,
   "server/src/service/model/model_load_checks.ts": 1,
   "server/src/service/model/model_notebook_cell.ts": 4,
   "server/src/service/package/model.ts": 3,
   "server/src/service/reports/notebook_lint.ts": 5,
   "server/src/service/reports/notebook.ts": 24,
   "server/src/service/package/package.ts": 1,
   "server/src/service/package/raw_table_facts.ts": 1,
   "server/src/service/reports/report_manifest.ts": 2,
   "server/src/service/query/result_records.ts": 1,
   "server/src/service/sessions/sqlserver_sessions.ts": 1,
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

/** The local names a file binds to Malloy's classes, and its Malloy namespaces. */
function malloyBindings(sf: ts.SourceFile): {
   classes: Set<string>;
   namespaces: Set<string>;
} {
   const classes = new Set<string>();
   const namespaces = new Set<string>();
   for (const node of sf.statements) {
      if (
         !ts.isImportDeclaration(node) ||
         !ts.isStringLiteral(node.moduleSpecifier) ||
         !node.moduleSpecifier.text.startsWith("@malloydata/")
      ) {
         continue;
      }
      const bindings = node.importClause?.namedBindings;
      if (bindings && ts.isNamespaceImport(bindings)) {
         namespaces.add(bindings.name.text);
      } else if (bindings) {
         for (const el of bindings.elements) {
            if (INTERNAL_CLASSES.has((el.propertyName ?? el.name).text)) {
               classes.add(el.name.text);
            }
         }
      }
   }
   return { classes, namespaces };
}

/** A property name's text: `x`, `"x"` or `["x"]`; undefined when computed from a value. */
function propertyNameText(
   name: ts.PropertyName | ts.BindingName,
): string | undefined {
   if (ts.isIdentifier(name) || ts.isStringLiteralLike(name)) return name.text;
   if (
      ts.isComputedPropertyName(name) &&
      ts.isStringLiteralLike(name.expression)
   ) {
      return name.expression.text;
   }
   return undefined;
}

/**
 * Whether an object literal is the target of a destructuring assignment
 * (`({ _modelDef: d } = m)`), directly or nested in a larger pattern.
 */
function isAssignedTo(node: ts.ObjectLiteralExpression): boolean {
   let at: ts.Node = node;
   for (;;) {
      const parent = at.parent;
      if (
         ts.isParenthesizedExpression(parent) ||
         ts.isArrayLiteralExpression(parent)
      ) {
         at = parent;
      } else if (ts.isPropertyAssignment(parent) && parent.initializer === at) {
         at = parent.parent;
      } else if (
         ts.isBinaryExpression(parent) &&
         parent.operatorToken.kind === ts.SyntaxKind.EqualsToken
      ) {
         return parent.left === at;
      } else if (ts.isForOfStatement(parent) || ts.isForInStatement(parent)) {
         return parent.initializer === at;
      } else {
         return false;
      }
   }
}

/** The module path a node loads, when it is an import, a require or a mock. */
function loadedModulePath(node: ts.Node): string | undefined {
   if (
      (ts.isImportDeclaration(node) || ts.isExportDeclaration(node)) &&
      node.moduleSpecifier &&
      ts.isStringLiteralLike(node.moduleSpecifier)
   ) {
      return node.moduleSpecifier.text;
   }
   if (
      ts.isImportEqualsDeclaration(node) &&
      ts.isExternalModuleReference(node.moduleReference) &&
      ts.isStringLiteralLike(node.moduleReference.expression)
   ) {
      return node.moduleReference.expression.text;
   }
   if (
      ts.isImportTypeNode(node) &&
      ts.isLiteralTypeNode(node.argument) &&
      ts.isStringLiteralLike(node.argument.literal)
   ) {
      return node.argument.literal.text;
   }
   if (ts.isCallExpression(node)) {
      const callee = node.expression;
      const loads =
         callee.kind === ts.SyntaxKind.ImportKeyword ||
         (ts.isIdentifier(callee) && callee.text === "require") ||
         (ts.isPropertyAccessExpression(callee) &&
            ((ts.isIdentifier(callee.expression) &&
               callee.expression.text === "require" &&
               callee.name.text === "resolve") ||
               callee.name.text === "mock" ||
               callee.name.text === "module"));
      const first = node.arguments[0];
      if (loads && first && ts.isStringLiteralLike(first)) return first.text;
   }
   return undefined;
}

function sitesIn(
   file: string,
   text: string = fs.readFileSync(file, "utf8"),
): number {
   const sf = ts.createSourceFile(
      file,
      text,
      ts.ScriptTarget.Latest,
      true,
      file.endsWith(".tsx") ? ts.ScriptKind.TSX : ts.ScriptKind.TS,
   );
   const { classes, namespaces } = malloyBindings(sf);
   let n = 0;
   const visit = (node: ts.Node): void => {
      if (
         ts.isPropertyAccessExpression(node) &&
         INTERNAL_PROPERTIES.has(node.name.text)
      ) {
         n++;
      } else if (
         ts.isElementAccessExpression(node) &&
         ts.isStringLiteralLike(node.argumentExpression) &&
         INTERNAL_PROPERTIES.has(node.argumentExpression.text)
      ) {
         n++;
      } else if (
         ts.isBindingElement(node) &&
         ts.isObjectBindingPattern(node.parent) &&
         INTERNAL_PROPERTIES.has(
            propertyNameText(node.propertyName ?? node.name) ?? "",
         )
      ) {
         n++;
      } else if (ts.isObjectLiteralExpression(node) && isAssignedTo(node)) {
         for (const property of node.properties) {
            const name =
               ts.isPropertyAssignment(property) ||
               ts.isShorthandPropertyAssignment(property)
                  ? propertyNameText(property.name)
                  : undefined;
            if (name !== undefined && INTERNAL_PROPERTIES.has(name)) n++;
         }
      } else if (ts.isIdentifier(node) && INTERNAL_NAMES.has(node.text)) {
         n++;
      } else if (ts.isNewExpression(node)) {
         const callee = node.expression;
         if (
            (ts.isIdentifier(callee) && classes.has(callee.text)) ||
            (ts.isPropertyAccessExpression(callee) &&
               ts.isIdentifier(callee.expression) &&
               namespaces.has(callee.expression.text) &&
               INTERNAL_CLASSES.has(callee.name.text))
         ) {
            n++;
         }
      }
      const loaded = loadedModulePath(node);
      if (loaded !== undefined && DEEP_IMPORT.test(loaded)) n++;
      ts.forEachChild(node, visit);
   };
   visit(sf);
   return n;
}

function scan(): Record<string, number> {
   const found: Record<string, number> = {};
   for (const root of ROOTS) {
      for (const file of sources(path.join(PACKAGES, root))) {
         const n = sitesIn(file);
         if (n > 0) {
            found[path.relative(PACKAGES, file).split(path.sep).join("/")] = n;
         }
      }
   }
   return found;
}

const RULE =
   "use a public Malloy API, or route the read through the one adapter that " +
   "holds it and mark it `// MALLOY-GAP: <reason>`";

describe("Malloy internals", () => {
   it("are read only at the sites already counted, and the count only shrinks", () => {
      const found = scan();
      const problems: string[] = [];
      for (const [file, n] of Object.entries(found)) {
         const allowed = ALLOWED[file] ?? 0;
         if (n > allowed) {
            problems.push(
               `${file}: ${n} Malloy-internal sites, ${allowed} allowed. ${RULE}.`,
            );
         }
      }
      for (const [file, allowed] of Object.entries(ALLOWED)) {
         const n = found[file] ?? 0;
         if (n < allowed) {
            problems.push(
               `${file}: ${n} Malloy-internal sites, down from ${allowed}. ` +
                  `Lower its entry in ALLOWED (malloy_internals_ratchet.spec.ts) to ${n}` +
                  (n === 0 ? ", by deleting it." : "."),
            );
         }
      }
      expect(problems).toEqual([]);
      // Parsing every file is slow on a cold, loaded machine.
   }, 30_000);

   const HEADER =
      'import { Explore, Model as M } from "@malloydata/malloy";\nclass Model {}\n';
   const cases: [string, string, number][] = [
      [
         "a comment",
         "// m._modelDef, tokenStream, new M()\n/* vocabulary */",
         0,
      ],
      [
         "property reads",
         "const a = m._modelDef ?? m?._query ?? m['_model'];",
         3,
      ],
      ["a longer name", "const f = m._modelDefs; const g = vocabularyOf;", 0],
      ["internal names", "const d = p.tokenStream.tokenSource.vocabulary;", 2],
      ["Malloy's constructors", "new M(d, [], []); new Explore(d);", 2],
      ["Publisher's own Model", "new Model();", 0],
      [
         "declaration destructuring",
         'const { _modelDef } = m; const { _structDef: s, other } = m; const { "_sourceDef": t } = m;',
         3,
      ],
      ["computed-literal destructuring", 'const { ["_modelDef"]: d } = m;', 1],
      [
         "assignment destructuring",
         "let d, e; ({ _modelDef: d } = m); [{ _query: e }] = [m];",
         2,
      ],
      ["an object literal", "const o = { _modelDef: 1, _query };", 0],
      ["a plain destructure", "const { modelDef } = m;", 0],
      [
         "module paths",
         [
            'import { x } from "@malloydata/malloy/dist/model";',
            'export * from "@malloydata/malloy/dist/lang";',
            'const r = require("@malloydata/malloy/dist/a");',
            'const l = import("@malloydata/malloy/dist/b");',
            'mock.module("@malloydata/malloy/dist/c", () => ({}));',
            'type T = typeof import("@malloydata/malloy/dist/d");',
         ].join("\n"),
         6,
      ],
      [
         "a dist path in prose",
         'const message = "Avoid @malloydata/malloy/dist/model"; const h = "domain/vocabulary";',
         0,
      ],
   ];
   for (const [name, code, expected] of cases) {
      it(`counts ${expected} in ${name}`, () => {
         expect(sitesIn("probe.ts", HEADER + code)).toBe(expected);
      });
   }
});
