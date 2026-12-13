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
import {
   importsOf,
   probeProgram,
   SRC,
   serverProgram,
   srcRel as rel,
} from "../../test_helpers/server_program";

const CALLER_MODULE = "service/query_execution.ts";
const BUILD_MODULE = "service/build_statement.ts";
const FACTS_MODULE = "service/compile_facts.ts";
const SQL_MODULES = [CALLER_MODULE, BUILD_MODULE, FACTS_MODULE];

/**
 * Every `@malloydata/malloy` member that generates, runs or hands out a
 * compiled query's SQL, by the class or interface that declares it. A read
 * is matched by the member's DECLARING symbol, so a `Pick<>`, an alias or an
 * intersection of these types is caught whatever its apparent type.
 */
const MALLOY_SQL_MEMBERS: Record<string, readonly string[]> = {
   QueryMaterializer: [
      "run",
      "runStream",
      "loadPreparedResult",
      "getPreparedResult",
      "getSQL",
      "estimateQueryCost",
   ],
   PreparedResultMaterializer: [
      "run",
      "runStream",
      "getPreparedResult",
      "getSQL",
   ],
   PreparedQuery: ["preparedResult", "getPreparedResult"],
   PreparedResult: ["sql", "toStableResult"],
   PersistSource: ["getSQL", "_compileSQL"],
   Runtime: ["getBuildTargets"],
   BuildTarget: ["sql", "buildSQL"],
};
/** Each name above: a structural or `any` receiver is matched by name. */
const SQL_MEMBERS = new Set(Object.values(MALLOY_SQL_MEMBERS).flat());
/** A receiver with any of these compiles a query (a structural stand-in). */
const COMPILES = [
   "getPreparedResult",
   "getPreparedQuery",
   "getSQL",
   "loadPreparedResult",
   "buildSQL",
   "getBuildTargets",
];

/** Every production module that may import `build_statement.ts`: builds and declarations. */
const BUILD_IMPORTERS = [
   /^service\/materialization\/plan\//,
   /^service\/materialization\/run\//,
   /^service\/extracts\//,
   // `compileStoredRoute` alone, governed by `governBuild` (asserted below).
   /^service\/model_serving\.ts$/,
];

/** The only modules that may read a warehouse's metadata about a compile. */
const METADATA_READERS = [
   "service/extracts/extract_binding.ts",
   "service/materialization/serve/source_capability.ts",
];

let checker: ts.TypeChecker;
let files: ts.SourceFile[];

beforeAll(() => {
   ({ checker, files } = serverProgram());
}, 180_000);

/** `Class.member` when `symbol` is one of {@link MALLOY_SQL_MEMBERS}. */
function malloySqlMember(symbol: ts.Symbol | undefined): string | undefined {
   for (const decl of symbol?.declarations ?? []) {
      if (
         !/[\\/]@malloydata[\\/]malloy[\\/]/.test(decl.getSourceFile().fileName)
      ) {
         continue;
      }
      const owner = decl.parent;
      const name =
         (ts.isClassDeclaration(owner) || ts.isInterfaceDeclaration(owner)) &&
         owner.name
            ? owner.name.text
            : undefined;
      if (name && MALLOY_SQL_MEMBERS[name]?.includes(symbol!.name)) {
         return `${name}.${symbol!.name}`;
      }
   }
   return undefined;
}

const isAny = (type: ts.Type) => (type.flags & ts.TypeFlags.Any) !== 0;

/**
 * Whether `type` (or a member of its union) compiles a query: it has a
 * method named as a compile's (a structural stand-in for one), or is `any`.
 */
function compilesOrAny(type: ts.Type): boolean {
   if (isAny(type)) return true;
   const parts = type.isUnion() ? type.types : [type];
   return parts.some((t) =>
      COMPILES.some((name) => {
         const p = checker.getPropertyOfType(t, name);
         return (
            p !== undefined &&
            checker.getTypeOfSymbol(p).getCallSignatures().length > 0
         );
      }),
   );
}

/** Whether `type`, never `any`, carries a SQL member: it compiles, or holds one. */
function sqlBearing(type: ts.Type): boolean {
   if (isAny(type)) return false;
   if (compilesOrAny(type)) return true;
   const parts = type.isUnion() ? type.types : [type];
   return parts.some((t) =>
      checker
         .getPropertiesOfType(t)
         .some((p) => malloySqlMember(p) !== undefined),
   );
}

/** The SQL member a read of `name` on `receiver` is, if it is one. */
function sqlMemberOf(receiver: ts.Type, name: string): string | undefined {
   const parts = receiver.isUnion() ? receiver.types : [receiver];
   for (const t of parts) {
      const found = malloySqlMember(checker.getPropertyOfType(t, name));
      if (found) return found;
   }
   return SQL_MEMBERS.has(name) && compilesOrAny(receiver) ? name : undefined;
}

interface Site {
   file: string;
   member: string;
   line: number;
}

/**
 * Every read of a SQL member: a property access (`x.getSQL`), an element
 * access by a literal or a constant (`x["getSQL"]`, `x[K]`) or computed on a
 * type that holds one (`x[k]`), and a destructuring (`const { run } = x`).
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
         if (ts.isPropertyAccessExpression(node)) {
            const member =
               malloySqlMember(checker.getSymbolAtLocation(node.name)) ??
               sqlMemberOf(
                  checker.getTypeAtLocation(node.expression),
                  node.name.text,
               );
            if (member) at(node, member);
         }
         if (ts.isElementAccessExpression(node)) {
            const receiver = checker.getTypeAtLocation(node.expression);
            const key = checker.getTypeAtLocation(node.argumentExpression);
            if (key.isStringLiteral()) {
               const member = sqlMemberOf(receiver, key.value);
               if (member) at(node, member);
            } else if (
               !(key.flags & ts.TypeFlags.NumberLike) &&
               sqlBearing(receiver)
            ) {
               at(node, "[computed]");
            }
         }
         // A SQL-bearing value cast to `any` escapes every check above.
         if (
            (ts.isAsExpression(node) || ts.isTypeAssertionExpression(node)) &&
            node.type.kind === ts.SyntaxKind.AnyKeyword &&
            sqlBearing(checker.getTypeAtLocation(node.expression))
         ) {
            at(node, "[as any]");
         }
         if (ts.isObjectBindingPattern(node)) {
            const from = checker.getTypeAtLocation(node);
            for (const element of node.elements) {
               const key = element.propertyName ?? element.name;
               if (ts.isIdentifier(key) || ts.isStringLiteralLike(key)) {
                  const member = sqlMemberOf(from, key.text);
                  if (member) at(element, member);
               } else if (sqlBearing(from)) {
                  at(element, "[computed]");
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

/**
 * Production modules importing `module` (a path under src), by an import, a
 * re-export or a dynamic `import()`, with the names each binds.
 */
function importersOf(module: string): Map<string, string[]> {
   const target = path.join(SRC, module);
   const out = new Map<string, string[]>();
   for (const sf of files) {
      for (const { file, names } of importsOf(sf)) {
         if (file !== target) continue;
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
      for (const name of [
         "buildSQL",
         "buildPrepared",
         "targetKeySQL",
         "targetBuildSQL",
      ]) {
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

   it("only the two metadata readers read a compile's metadata, and only the package listing counts a raw file", () => {
      const users = (name: string) =>
         [...importersOf(FACTS_MODULE)]
            .filter(([, names]) => names.includes(name) || names.includes("*"))
            .map(([file]) => file)
            .sort();
      // Each hands SQL to its reader; the reader returns facts only.
      expect(users("readMetadata")).toEqual([...METADATA_READERS].sort());
      expect(users("rawTableFacts")).toEqual(["service/package.ts"]);
   });
});

/**
 * Every bypass form the scan must catch, in a probe module compiled beside
 * the real ones (so its imports resolve), scanned by the same code.
 */
const PROBE = path.join(SRC, "service", "zz_k1_probe.ts");
const PROBE_TEXT = `
import type {
   BuildTarget, Model, PersistSource, PreparedQuery, PreparedResult,
   QueryMaterializer, Runtime,
} from "@malloydata/malloy";
export { buildSQL } from "./build_statement.js";
export function pick(q: Pick<QueryMaterializer, "getSQL">) { return q.getSQL(); }
export function constKey(q: QueryMaterializer) { const K = "run"; return q[K](); }
export function computed(q: QueryMaterializer, k: "x" | string) { return q[k as keyof QueryMaterializer]; }
export function targets(r: Runtime, m: Model) { return r.getBuildTargets(m); }
export function keySql(t: BuildTarget) { return t.sql; }
export function resultSql(p: PreparedResult) { return p["sql"]; }
export function destructured(q: QueryMaterializer) { const { getPreparedResult } = q; return getPreparedResult; }
export function anyCast(q: QueryMaterializer) { return (q as any).run(); }
export function structural(q: { getSQL(): Promise<string> }) { return q.getSQL(); }
export function persist(p: PersistSource) { return p.getSQL(); }
export function prepared(p: PreparedQuery) { return p.preparedResult; }
export const dynamic = () => import("./build_statement");
`;

describe("K-1: the scan catches every bypass form", () => {
   it("finds each probe's SQL read and its imports of the build module", () => {
      const probe = probeProgram(PROBE, PROBE_TEXT);
      const saved = { checker, files };
      checker = probe.checker;
      files = [probe.sourceFile];
      try {
         expect(
            sqlSites()
               .map((s) => `${s.line}:${s.member}`)
               .sort((a, b) => parseInt(a) - parseInt(b) || a.localeCompare(b)),
         ).toEqual([
            "7:QueryMaterializer.getSQL",
            "8:QueryMaterializer.run",
            "9:[computed]",
            "10:Runtime.getBuildTargets",
            "11:BuildTarget.sql",
            "12:PreparedResult.sql",
            "13:QueryMaterializer.getPreparedResult",
            "14:[as any]",
            "14:run",
            "15:getSQL",
            "16:PersistSource.getSQL",
            "17:PreparedQuery.preparedResult",
         ]);
         // A re-export with a .js specifier and a dynamic import both count.
         const probeImports = importsOf(files[0])
            .filter((i) => i.file === path.join(SRC, BUILD_MODULE))
            .map((i) => i.names.join(","));
         expect(probeImports).toEqual(["buildSQL", "*"]);
      } finally {
         ({ checker, files } = saved);
      }
   });
});
