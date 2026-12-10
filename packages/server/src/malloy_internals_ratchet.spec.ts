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
 *   `x?._query`, `x["_model"]`, `const { _modelDef } = x`,
 *   `const { _structDef: s } = x`);
 * - an identifier `fieldTypeDef`, `turtleDef`, `parseStep`, `tokenStream`,
 *   `vocabulary`, `MalloyTranslator`, `makeBuildId` or `_compileSQL`;
 * - `new Explore(`, `new Model(` or `new PersistSource(` on the class imported
 *   from `@malloydata/*` (Publisher's own `Model` is not one);
 * - a module path into `@malloydata/<pkg>/dist/`.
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
import * as os from "os";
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
   "server/src/package_load/package_load_worker.ts": 3,
   "server/src/service/authorize.ts": 9,
   "server/src/service/caller_joins.ts": 7,
   "server/src/service/compile_document.ts": 2,
   "server/src/service/compile_restriction.ts": 9,
   "server/src/service/compile_source.ts": 9,
   "server/src/service/drill_metadata.ts": 1,
   "server/src/service/entities/field_helpers.ts": 3,
   "server/src/service/extracts/extract_binding.ts": 3,
   "server/src/service/extracts/extract_result_metadata.ts": 1,
   "server/src/service/extracts/extract_scan.ts": 9,
   "server/src/service/given.ts": 3,
   "server/src/service/governance/ir/compiled_model.ts": 7,
   "server/src/service/governance/ir/extract_query_shape.ts": 1,
   "server/src/service/governance/ir/prepared_query.ts": 2,
   "server/src/service/governance/query_governor.ts": 3,
   "server/src/service/materialization/domain/live_big_integers.ts": 1,
   "server/src/service/materialization/domain/live_float4.ts": 1,
   "server/src/service/materialization/stored_column_types.ts": 2,
   "server/src/service/materialization/text/persist_build_ids.ts": 5,
   "server/src/service/model_load_checks.ts": 1,
   "server/src/service/model_notebook_cell.ts": 4,
   "server/src/service/model_serving.ts": 4,
   "server/src/service/model.ts": 3,
   "server/src/service/notebook_lint.ts": 5,
   "server/src/service/notebook.ts": 24,
   "server/src/service/package.ts": 2,
   "server/src/service/report_manifest.ts": 2,
   "server/src/service/result_records.ts": 1,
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

function sitesIn(file: string): number {
   const sf = ts.createSourceFile(
      file,
      fs.readFileSync(file, "utf8"),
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
            (node.propertyName ?? node.name)
               .getText(sf)
               .replace(/^["']|["']$/g, ""),
         )
      ) {
         n++;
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
      } else if (ts.isStringLiteralLike(node) && DEEP_IMPORT.test(node.text)) {
         n++;
      }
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

   it("counts a site in code and not in a comment", () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "ratchet-"));
      const file = path.join(dir, "probe.ts");
      fs.writeFileSync(
         file,
         [
            'import { Explore, Model as M } from "@malloydata/malloy";',
            'import { x } from "@malloydata/malloy/dist/model";',
            "// m._modelDef, tokenStream and new M() in a comment",
            "/* vocabulary */",
            "class Model {}",
            "const a = m._modelDef ?? m?._query ?? m['_model'];",
            "const b = new M(d, [], []); const c = new Explore(d);",
            "const d = p.tokenStream.tokenSource.vocabulary;",
            "const e = new Model(); const f = m._modelDefs; const g = vocabularyOf;",
            "const h = 'domain/vocabulary';",
            "const { _modelDef } = m; const { _structDef: s, other } = m;",
            'const { "_sourceDef": t } = m; const { modelDef } = m;',
         ].join("\n"),
      );
      try {
         // _modelDef, _query, ['_model'], new M, new Explore, the dist
         // import, tokenStream, vocabulary, and three destructured.
         expect(sitesIn(file)).toBe(11);
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });
});
