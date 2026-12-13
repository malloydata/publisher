// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Architecture rule K-1, "policy over data"
 * (docs/materialization-architecture.md, "Policy over data"), held by type.
 *
 * A compiled query becomes SQL in exactly three modules, one per kind, and
 * nowhere else:
 *
 * - `service/query_execution.ts`: a `CallerRunnable`, which only
 *   `QueryGovernor.govern()` makes, into a caller's rows or that run's SQL;
 * - `service/build_statement.ts`: a `BuildRunnable` (an author's
 *   declaration, or a query routed over stored tables that
 *   `QueryGovernor.governBuild()` let through) into a build's SQL;
 * - `service/compile_facts.ts`: an inspection into facts, never SQL text.
 *
 * Every call or read of a Malloy SQL method (`run`, `runStream`,
 * `getPreparedResult`, `getSQL`, `loadPreparedResult`, `estimateQueryCost`,
 * `preparedResult`) is found by the type checker: a method of anything that
 * compiles a query (its receiver's type has `getPreparedResult`,
 * `getPreparedQuery`, `getSQL` or `loadPreparedResult`), or of a receiver
 * typed `any`. There is no allowlist of sites. A connection's own methods
 * (`runSQL`, `estimateQueryCost` on SQL text) are not compiles: the raw SQL
 * routes, which hold no model, are the one documented exception
 * (docs/security-posture.md), and they never reach these modules.
 */

import { beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import * as ts from "typescript";

const SERVER = path.resolve(__dirname, "..", "..", "..");
const SRC = path.join(SERVER, "src");
const rel = (file: string) =>
   path.relative(SRC, file).split(path.sep).join("/");

const CALLER_MODULE = "service/query_execution.ts";
const BUILD_MODULE = "service/build_statement.ts";
const FACTS_MODULE = "service/compile_facts.ts";
const SQL_MODULES = [CALLER_MODULE, BUILD_MODULE, FACTS_MODULE];

/** The Malloy members that generate or run a compiled query's SQL. */
const SQL_MEMBERS = new Set([
   "run",
   "runStream",
   "getPreparedResult",
   "getSQL",
   "loadPreparedResult",
   "estimateQueryCost",
   "preparedResult",
]);
/** A receiver with any of these compiles a query. */
const COMPILES = [
   "getPreparedResult",
   "getPreparedQuery",
   "getSQL",
   "loadPreparedResult",
];

/** Every production module that may import `build_statement.ts`: builds and declarations. */
const BUILD_IMPORTERS = [
   /^service\/materialization\/plan\//,
   /^service\/materialization\/run\//,
   /^service\/extracts\//,
   // `compileStoredRoute` alone, governed by `governBuild` (asserted below).
   /^service\/model_serving\.ts$/,
];

function productionFiles(dir: string): string[] {
   return fs.readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) {
         return entry.name === "node_modules" ? [] : productionFiles(full);
      }
      return /\.ts$/.test(full) && !/\.spec\.ts$/.test(full) ? [full] : [];
   });
}

let program: ts.Program;
let checker: ts.TypeChecker;
let files: ts.SourceFile[];

beforeAll(() => {
   const config = ts.readConfigFile(
      path.join(SERVER, "tsconfig.json"),
      ts.sys.readFile,
   );
   const parsed = ts.parseJsonConfigFileContent(config.config, ts.sys, SERVER);
   const roots = productionFiles(SRC).filter(
      (f) => !rel(f).startsWith("test_helpers/"),
   );
   program = ts.createProgram(roots, { ...parsed.options, noEmit: true });
   checker = program.getTypeChecker();
   files = roots.map((f) => program.getSourceFile(f)!).filter(Boolean);
}, 180_000);

/** Whether `type` (or a member of its union) compiles a query, or is `any`. */
function compilesOrAny(type: ts.Type, member: string): boolean {
   if (type.flags & ts.TypeFlags.Any) return member !== "run";
   const parts = type.isUnion() ? type.types : [type];
   return parts.some((t) =>
      COMPILES.some((name) => checker.getPropertyOfType(t, name) !== undefined),
   );
}

interface Site {
   file: string;
   member: string;
   line: number;
}

/**
 * Every read of a SQL member of something that compiles a query: a property
 * access (`x.getSQL`), an element access by a literal (`x["getSQL"]`), or a
 * destructuring (`const { getSQL } = x`, `{ getSQL: f }`).
 */
function sqlSites(): Site[] {
   const sites: Site[] = [];
   for (const sf of files) {
      const at = (node: ts.Node, member: string) =>
         sites.push({
            file: rel(sf.fileName),
            member,
            line: sf.getLineAndCharacterOfPosition(node.getStart()).line + 1,
         });
      const visit = (node: ts.Node): void => {
         if (
            ts.isPropertyAccessExpression(node) &&
            SQL_MEMBERS.has(node.name.text) &&
            compilesOrAny(
               checker.getTypeAtLocation(node.expression),
               node.name.text,
            )
         ) {
            at(node, node.name.text);
         }
         if (
            ts.isElementAccessExpression(node) &&
            ts.isStringLiteralLike(node.argumentExpression) &&
            SQL_MEMBERS.has(node.argumentExpression.text) &&
            compilesOrAny(
               checker.getTypeAtLocation(node.expression),
               node.argumentExpression.text,
            )
         ) {
            at(node, node.argumentExpression.text);
         }
         if (ts.isObjectBindingPattern(node)) {
            const from = checker.getTypeAtLocation(node);
            for (const element of node.elements) {
               const key = element.propertyName ?? element.name;
               const member =
                  ts.isIdentifier(key) || ts.isStringLiteralLike(key)
                     ? key.text
                     : undefined;
               if (
                  member !== undefined &&
                  SQL_MEMBERS.has(member) &&
                  compilesOrAny(from, member)
               ) {
                  at(element, member);
               }
            }
         }
         ts.forEachChild(node, visit);
      };
      visit(sf);
   }
   return sites;
}

/** The type text of each exported function's first parameter, by name. */
function firstParameterTypes(file: string): Map<string, string> {
   const sf = files.find((f) => rel(f.fileName) === file)!;
   const out = new Map<string, string>();
   for (const statement of sf.statements) {
      if (
         ts.isFunctionDeclaration(statement) &&
         statement.name &&
         statement.modifiers?.some(
            (m) => m.kind === ts.SyntaxKind.ExportKeyword,
         )
      ) {
         const first = statement.parameters[0];
         out.set(statement.name.text, first?.type?.getText(sf) ?? "");
      }
   }
   return out;
}

/** Production modules importing `module` (a path under src), with what they import. */
function importersOf(module: string): Map<string, string[]> {
   const target = path.join(SRC, module).replace(/\.ts$/, "");
   const out = new Map<string, string[]>();
   for (const sf of files) {
      for (const statement of sf.statements) {
         if (
            !ts.isImportDeclaration(statement) ||
            !ts.isStringLiteral(statement.moduleSpecifier)
         ) {
            continue;
         }
         const spec = statement.moduleSpecifier.text;
         if (!spec.startsWith(".")) continue;
         const resolved = path.resolve(path.dirname(sf.fileName), spec);
         if (resolved !== target) continue;
         const names: string[] = [];
         const bindings = statement.importClause?.namedBindings;
         if (bindings && ts.isNamedImports(bindings)) {
            for (const el of bindings.elements) names.push(el.name.text);
         }
         out.set(rel(sf.fileName), [
            ...(out.get(rel(sf.fileName)) ?? []),
            ...names,
         ]);
      }
   }
   return out;
}

describe("K-1: a compiled query becomes SQL in three modules, by type", () => {
   it("no module but the three reads a SQL member of a compile", () => {
      const outside = sqlSites()
         .filter((s) => !SQL_MODULES.includes(s.file))
         .map((s) => `${s.file}:${s.line} .${s.member}`);
      // A new site is a new way for a query to become SQL outside the
      // policy layer: make it a CallerRunnable (govern()), a BuildRunnable
      // (a declaration's build) or a CompileFacts (an inspection) instead.
      expect(outside).toEqual([]);
   });

   it("each of the three modules is where its kind becomes SQL", () => {
      const inModule = new Set(
         sqlSites()
            .filter((s) => SQL_MODULES.includes(s.file))
            .map((s) => s.file),
      );
      // A module with no site is a stale rule: the scan stopped seeing it.
      expect([...inModule].sort()).toEqual([...SQL_MODULES].sort());
   });

   it("query_execution.ts takes only a CallerRunnable", () => {
      const params = firstParameterTypes(CALLER_MODULE);
      for (const name of ["prepareAndRun", "preparedSQL", "compiledSQL"]) {
         expect({ name, type: params.get(name) }).toEqual({
            name,
            type: "CallerRunnable",
         });
      }
   });

   it("build_statement.ts takes only a BuildRunnable", () => {
      const params = firstParameterTypes(BUILD_MODULE);
      for (const name of ["buildSQL", "buildPrepared", "buildPreparedNow"]) {
         expect(params.get(name)?.startsWith("BuildRunnable<")).toBe(true);
      }
   });

   it("an inspection's facts hold no SQL text", () => {
      const sf = files.find((f) => rel(f.fileName) === FACTS_MODULE)!;
      const facts = sf.statements.find(
         (s): s is ts.InterfaceDeclaration =>
            ts.isInterfaceDeclaration(s) && s.name.text === "CompileFacts",
      )!;
      const type = checker.getTypeAtLocation(facts);
      const strings = checker
         .getPropertiesOfType(type)
         .filter((p) => {
            const t = checker.getTypeOfSymbolAtLocation(p, facts);
            return (t.flags & ts.TypeFlags.String) !== 0;
         })
         .map((p) => p.name)
         .sort();
      // Each string member is a fact, never the SQL: a new one is reviewed.
      expect(strings).toEqual(["connectionName", "sqlDigest"]);
   });

   it("only build and declaration modules import build_statement.ts", () => {
      const importers = [...importersOf(BUILD_MODULE).keys()];
      const stray = importers.filter(
         (file) => !BUILD_IMPORTERS.some((pattern) => pattern.test(file)),
      );
      expect(stray).toEqual([]);
   });

   it("model_serving.ts builds only what governBuild() returned", () => {
      const text = fs.readFileSync(
         path.join(SRC, "service", "model_serving.ts"),
         "utf8",
      );
      expect(importersOf(BUILD_MODULE).get("service/model_serving.ts")).toEqual(
         ["buildPrepared"],
      );
      expect(text).not.toContain("declaredBuild");
   });

   it("only query_execution.ts's callers turn a CallerRunnable into SQL", () => {
      const callers = [...importersOf(CALLER_MODULE)]
         .filter(([, names]) =>
            names.some((n) =>
               ["prepareAndRun", "preparedSQL", "compiledSQL"].includes(n),
            ),
         )
         .map(([file]) => file)
         .sort();
      // The query pipeline and /compile: both hold a CallerRunnable only
      // from govern().
      expect(callers).toEqual([
         "service/compile_source.ts",
         "service/model_serving.ts",
      ]);
   });
});
