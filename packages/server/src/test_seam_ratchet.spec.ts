// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Every test seam in production source is guarded, and nothing in production
 * reaches one. A seam is an export (a function, or a `const` holding a
 * function or naming one, exported in place or by `export { }`), or a class
 * method or accessor, whose name ends in `ForTest`, `ForTests` or
 * `ForTesting` (`_forTesting` too), or one named in ALSO_SEAMS. Each must open with
 * `assertTestSeam("<its name>")` (test_seam.ts), which throws outside a test
 * process, unless UNGUARDED names it with the reason it cannot. test_helpers/
 * is test-only by construction (import_direction.spec.ts keeps production
 * from importing it), so it is not scanned for seams.
 *
 * Both lists are exact: an entry whose seam is gone, or is now guarded, fails
 * here (delete the entry).
 *
 * Out of scope: a seam reached by computed or string access
 * (`mod["seamForTests"]`). The runtime guard still throws for that caller.
 */

import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import * as ts from "typescript";
import { assertTestSeam } from "./test_seam";

const SRC_DIR = __dirname;

const SEAM_NAME = /(For_?Tests?|ForTesting|_forTesting)$/;

/** Seams whose name does not say so, "<file>#<name>". */
const ALSO_SEAMS: Record<string, string> = {
   "service/materialization/plan/addressing.ts#setTestAddressForTarget":
      "pins a target's address so a spec can collide two",
};

/**
 * Seams that cannot throw outside `bun test`, "<file>#<name>": who runs them
 * without NODE_ENV=test. Each still has no production caller (checked below).
 */
const UNGUARDED: Record<string, string> = {
   "service/package/load/package_load_pool.ts#__setPackageLoadPoolForTests":
      "the standalone conformance CLI (packages/server/scripts/v1-cutover-conformance.ts) and tests/perf/chain_depth_load_bench.ts swap the pool outside bun test",
   "service/package/load/package_load_pool.ts#__setPackageLoadPoolFactoryForTests":
      "the standalone conformance CLI sets the pool factory outside bun test",
   "service/package/load/package_load_pool.ts#isShutDownForTests":
      "a read-only getter the standalone conformance CLI reads",
   "service/materialization/serve/scope_facts.ts#takeScopeFactWalksForTesting":
      "a walk counter tests/perf/scope_facts_lookup_bench.ts reads outside bun test",
};

type Seam = {
   key: string;
   name: string;
   guarded: boolean;
   node: ts.Node;
   /**
    * Every name the seam is bound to in this tree: its exported name, plus
    * its local name when `export { local as nameForTests }` renames it, so
    * a same-file call through the local name is still a use.
    */
   bindings: readonly string[];
   /** The nodes that declare it, which the use scan does not look inside. */
   declarations: readonly ts.Node[];
};

function productionFiles(): string[] {
   return fs
      .readdirSync(SRC_DIR, { recursive: true, encoding: "utf8" })
      .filter(
         (f) =>
            /\.tsx?$/.test(f) &&
            !/\.spec\.tsx?$/.test(f) &&
            !f.split(path.sep).includes("test_helpers") &&
            !f.includes("node_modules"),
      )
      .map((f) => path.join(SRC_DIR, f));
}

const rel = (f: string) => path.relative(SRC_DIR, f).split(path.sep).join("/");

function parse(file: string): ts.SourceFile {
   return ts.createSourceFile(
      file,
      fs.readFileSync(file, "utf8"),
      ts.ScriptTarget.Latest,
      true,
   );
}

/** Whether `body` opens with `assertTestSeam("<name>")`. */
function opensWithGuard(body: ts.Block | undefined, name: string): boolean {
   const first = body?.statements[0];
   if (!first || !ts.isExpressionStatement(first)) return false;
   const call = first.expression;
   return (
      ts.isCallExpression(call) &&
      ts.isIdentifier(call.expression) &&
      call.expression.text === "assertTestSeam" &&
      call.arguments.length === 1 &&
      ts.isStringLiteral(call.arguments[0]) &&
      call.arguments[0].text === name
   );
}

function isSeamName(file: string, name: string): boolean {
   return SEAM_NAME.test(name) || `${rel(file)}#${name}` in ALSO_SEAMS;
}

const isExported = (node: ts.Node): boolean =>
   ts.canHaveModifiers(node) &&
   (ts.getModifiers(node) ?? []).some(
      (m) => m.kind === ts.SyntaxKind.ExportKeyword,
   );

/**
 * The body a seam's value runs, when it is written in place: a function or
 * an arrow with a block body. Anything else (an alias of another function,
 * an arrow with an expression body, a computed value) has no place for the
 * guard, so it counts as unguarded.
 */
function bodyOfValue(init: ts.Expression | undefined): ts.Block | undefined {
   if (
      init &&
      (ts.isFunctionExpression(init) || ts.isArrowFunction(init)) &&
      ts.isBlock(init.body)
   ) {
      return init.body;
   }
   return undefined;
}

function seamsOf(file: string, sf: ts.SourceFile): Seam[] {
   const seams: Seam[] = [];
   const add = (
      name: string,
      body: ts.Block | undefined,
      node: ts.Node,
      guardNames: readonly string[] = [name],
      also: { bindings?: string[]; declarations?: ts.Node[] } = {},
   ) => {
      if (!isSeamName(file, name)) return;
      seams.push({
         key: `${rel(file)}#${name}`,
         name,
         guarded: guardNames.some((g) => opensWithGuard(body, g)),
         node,
         bindings: [name, ...(also.bindings ?? [])],
         declarations: [node, ...(also.declarations ?? [])],
      });
   };

   // Top-level declarations, exported in place or by a later `export { }`.
   const locals = new Map<
      string,
      { body: ts.Block | undefined; node: ts.Node }
   >();
   for (const st of sf.statements) {
      if (ts.isFunctionDeclaration(st) && st.name) {
         const entry = { body: st.body, node: st };
         locals.set(st.name.text, entry);
         if (isExported(st)) add(st.name.text, st.body, st);
      } else if (ts.isVariableStatement(st)) {
         for (const decl of st.declarationList.declarations) {
            if (!ts.isIdentifier(decl.name)) continue;
            const body = bodyOfValue(decl.initializer);
            locals.set(decl.name.text, { body, node: decl });
            if (isExported(st)) add(decl.name.text, body, decl);
         }
      }
   }
   for (const st of sf.statements) {
      if (
         !ts.isExportDeclaration(st) ||
         st.moduleSpecifier !== undefined ||
         !st.exportClause ||
         !ts.isNamedExports(st.exportClause)
      ) {
         continue;
      }
      for (const spec of st.exportClause.elements) {
         const local = (spec.propertyName ?? spec.name).text;
         const exported = spec.name.text;
         const decl = locals.get(local);
         // A seam by either name; the guard may name either.
         const name = isSeamName(file, exported) ? exported : local;
         add(name, decl?.body, decl?.node ?? spec, [local, exported], {
            bindings: [local, exported].filter((n) => n !== name),
            declarations: [spec],
         });
      }
   }

   const visit = (node: ts.Node) => {
      if (
         (ts.isMethodDeclaration(node) ||
            ts.isGetAccessorDeclaration(node) ||
            ts.isSetAccessorDeclaration(node)) &&
         ts.isClassLike(node.parent) &&
         (ts.isIdentifier(node.name) || ts.isPrivateIdentifier(node.name))
      ) {
         add(node.name.text, node.body, node);
      }
      ts.forEachChild(node, visit);
   };
   visit(sf);
   return seams;
}

/**
 * Where `sf` reaches a seam outside a seam's own body, as "<file>:<line>
 * <name>". A plain import is not a use (what it binds is caught where it is
 * called), but an aliased one is: `import { x as y }` would hide the calls
 * behind a name this scan does not know, so aliasing a seam is refused.
 */
function seamUsesIn(
   sf: ts.SourceFile,
   names: ReadonlySet<string>,
   seamNodes: ReadonlySet<ts.Node>,
): string[] {
   const uses: string[] = [];
   const report = (node: ts.Node, text: string) => {
      const { line } = sf.getLineAndCharacterOfPosition(node.getStart());
      uses.push(`${rel(sf.fileName)}:${line + 1} ${text}`);
   };
   const visit = (node: ts.Node) => {
      // A seam's own body may reach another seam (a reset that resets the
      // shared instruments), so do not look inside one.
      if (seamNodes.has(node)) return;
      if (ts.isImportSpecifier(node) || ts.isExportSpecifier(node)) {
         const original = (node.propertyName ?? node.name).text;
         if (names.has(original) && node.propertyName !== undefined) {
            report(node, `${original} aliased as ${node.name.text}`);
         }
         return;
      }
      if (
         (ts.isIdentifier(node) || ts.isPrivateIdentifier(node)) &&
         names.has(node.text)
      ) {
         report(node, node.text);
      }
      ts.forEachChild(node, visit);
   };
   visit(sf);
   return uses;
}

function useScanInputs(seams: readonly Seam[]): {
   names: Set<string>;
   seamNodes: Set<ts.Node>;
} {
   return {
      names: new Set(seams.flatMap((s) => s.bindings)),
      seamNodes: new Set(seams.flatMap((s) => s.declarations)),
   };
}

function scan(): {
   seams: Seam[];
   productionUses: string[];
} {
   const parsed = productionFiles().map((f) => ({ file: f, sf: parse(f) }));
   const seams = parsed.flatMap(({ file, sf }) => seamsOf(file, sf));
   const { names, seamNodes } = useScanInputs(seams);
   const productionUses = parsed.flatMap(({ sf }) =>
      seamUsesIn(sf, names, seamNodes),
   );
   return { seams, productionUses };
}

describe("test seams", () => {
   const { seams, productionUses } = scan();

   it("finds the seams (the scan is not vacuous)", () => {
      expect(seams.length).toBeGreaterThan(40);
   });

   it("guards every seam, except the listed ones", () => {
      const unguarded = seams
         .filter((s) => !s.guarded && !(s.key in UNGUARDED))
         .map((s) => s.key);
      // A new seam: open it with assertTestSeam("<its name>").
      expect(unguarded).toEqual([]);
   });

   it("lists no seam that is gone or now guarded", () => {
      const byKey = new Map(seams.map((s) => [s.key, s]));
      const staleUnguarded = Object.keys(UNGUARDED).filter(
         (k) => byKey.get(k)?.guarded !== false,
      );
      const staleAlso = Object.keys(ALSO_SEAMS).filter((k) => !byKey.has(k));
      expect({ staleUnguarded, staleAlso }).toEqual({
         staleUnguarded: [],
         staleAlso: [],
      });
   });

   it("has no production caller for any seam", () => {
      expect(productionUses).toEqual([]);
   });

   it("catches a seam reached by name, through an alias, or re-exported", () => {
      const fixture = (text: string) =>
         seamUsesIn(
            ts.createSourceFile(
               path.join(SRC_DIR, "service/fixture.ts"),
               text,
               ts.ScriptTarget.Latest,
               true,
            ),
            new Set(["allowGivenTermJoinsForTests"]),
            new Set(),
         );
      const at = "./materialization/serve/join_rollup";
      expect(
         fixture(
            `import { allowGivenTermJoinsForTests } from "${at}";\nallowGivenTermJoinsForTests();\n`,
         ),
      ).toEqual(["service/fixture.ts:2 allowGivenTermJoinsForTests"]);
      expect(
         fixture(
            `import { allowGivenTermJoinsForTests as _y } from "${at}";\n_y();\n`,
         ),
      ).toEqual([
         "service/fixture.ts:1 allowGivenTermJoinsForTests aliased as _y",
      ]);
      expect(
         fixture(
            `import * as jr from "${at}";\njr.allowGivenTermJoinsForTests();\n`,
         ),
      ).toEqual(["service/fixture.ts:2 allowGivenTermJoinsForTests"]);
      expect(
         fixture(`export { allowGivenTermJoinsForTests as y } from "${at}";\n`),
      ).toEqual([
         "service/fixture.ts:1 allowGivenTermJoinsForTests aliased as y",
      ]);
   });
});

describe("the seam scan", () => {
   const seamsIn = (text: string) =>
      seamsOf(
         path.join(SRC_DIR, "service/fixture.ts"),
         ts.createSourceFile(
            path.join(SRC_DIR, "service/fixture.ts"),
            text,
            ts.ScriptTarget.Latest,
            true,
         ),
      ).map((s) => `${s.name} ${s.guarded ? "guarded" : "unguarded"}`);
   const guard = (name: string) => `assertTestSeam("${name}");`;

   it("finds an exported function, guarded or not", () => {
      expect(
         seamsIn(
            `export function aForTests() { ${guard("aForTests")} }\nexport function bForTests() {}\nfunction cForTests() {}\n`,
         ),
      ).toEqual(["aForTests guarded", "bForTests unguarded"]);
   });

   it("finds an exported const: an alias or an expression body is unguarded", () => {
      expect(
         seamsIn(
            [
               `function open() {}`,
               `export const aForTesting = open;`,
               `export const bForTesting = () => open();`,
               `export const cForTesting = () => { ${guard("cForTesting")} };`,
               `export const dForTesting = function () { ${guard("dForTesting")} };`,
               `const eForTesting = open;`,
            ].join("\n"),
         ),
      ).toEqual([
         "aForTesting unguarded",
         "bForTesting unguarded",
         "cForTesting guarded",
         "dForTesting guarded",
      ]);
   });

   it("finds a seam exported by a later export { }, under either name", () => {
      expect(
         seamsIn(
            [
               `function aForTests() {}`,
               `function bForTests() { ${guard("bForTests")} }`,
               `function open() {}`,
               `const cForTests = open;`,
               `export { aForTests, bForTests, cForTests, open as dForTests };`,
            ].join("\n"),
         ),
      ).toEqual([
         "aForTests unguarded",
         "bForTests guarded",
         "cForTests unguarded",
         "dForTests unguarded",
      ]);
   });
});

describe("discovery and the use scan together", () => {
   it("catches a same-file call through the local name of a renamed export", () => {
      const file = path.join(SRC_DIR, "service/fixture.ts");
      const sf = ts.createSourceFile(
         file,
         [
            `function open() { assertTestSeam("open"); }`,
            `export { open as dForTests };`,
            `open();`,
         ].join("\n"),
         ts.ScriptTarget.Latest,
         true,
      );
      const seams = seamsOf(file, sf);
      expect(seams.map((s) => `${s.name} ${s.guarded}`)).toEqual([
         "dForTests true",
      ]);
      const { names, seamNodes } = useScanInputs(seams);
      expect(seamUsesIn(sf, names, seamNodes)).toEqual([
         "service/fixture.ts:3 open",
      ]);
   });
});

describe("assertTestSeam", () => {
   const nodeEnv = process.env.NODE_ENV;
   afterEach(() => {
      process.env.NODE_ENV = nodeEnv;
   });

   for (const value of ["production", "development", undefined]) {
      it(`throws outside a test process (NODE_ENV=${value})`, () => {
         if (value === undefined) delete process.env.NODE_ENV;
         else process.env.NODE_ENV = value;
         expect(() => assertTestSeam("someSeamForTests")).toThrow(
            "someSeamForTests is a test seam: it runs only under NODE_ENV=test",
         );
      });
   }

   it("passes under NODE_ENV=test", () => {
      process.env.NODE_ENV = "test";
      expect(() => assertTestSeam("someSeamForTests")).not.toThrow();
   });
});
