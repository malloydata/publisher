// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Architecture rule K-1, "policy over data"
 * (docs/materialization-architecture.md, "Policy over data").
 *
 * The primary enforcement is the type brands: only `govern()` makes a
 * `CallerRunnable`, and neither brand has a SQL method or is a
 * `QueryMaterializer` (`governed_runnable.ts`, pinned by
 * `governed_runnable_audit.spec.ts`). This spec is the backstop for code that
 * never holds a brand: it finds, with the type checker, every read of a
 * Malloy SQL member (matched by its declaring symbol; see
 * {@link MALLOY_SQL_MEMBERS}) outside the modules where a compiled query may
 * become SQL, one per kind:
 *
 * - `service/query/query_execution.ts`: a `CallerRunnable` into a caller's rows or
 *   that run's SQL;
 * - `service/governance/build_statement.ts`: a `BuildRunnable` (an author's
 *   declaration, or a query routed over stored tables that
 *   `QueryGovernor.governBuild()` let through) into a build's SQL;
 * - `service/model/compile_facts.ts`: an inspection into facts, never SQL text,
 *   and never a run;
 *
 * There is no allowlist of sites. Two ratchets pin what hides a SQL member
 * from the scan (casts, and hand-offs to erasing parameters), by file and
 * enclosing symbol.
 *
 * Limits, stated so no one reads more into it:
 * - The SQL-bearing check is one level deep: a value wrapped in an object
 *   or an array (`{ q }`, `[q]`) is not seen as holding a SQL member.
 * - The hand-off ratchet exempts a call into a SQL module, which assumes no
 *   SQL module exports an erasing pass-through; a test below pins that none
 *   returns a parameter it took as unknown, any or a bare type parameter.
 *
 * A connection's own methods (`runSQL`, `estimateQueryCost` on SQL text) are
 * not compiles: the raw SQL routes, which hold no model, are the one
 * documented exception (docs/security-posture.md), and they never reach these
 * modules.
 */

import { beforeAll, describe, expect, it, setDefaultTimeout } from "bun:test";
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

const CALLER_MODULE = "service/query/query_execution.ts";
const BUILD_MODULE = "service/governance/build_statement.ts";
const FACTS_MODULE = "service/model/compile_facts.ts";
/** A package data file's row count: SQL with no model, pinned to the listing. */
const RAW_MODULE = "service/package/raw_table_facts.ts";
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
   ModelMaterializer: ["search", "searchValueMap"],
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
   /^service\/query\/model_serving\.ts$/,
];

/** The only modules that may read a warehouse's metadata about a compile. */
const METADATA_READERS = [
   "service/extracts/extract_binding.ts",
   "service/materialization/serve/source_capability.ts",
];

// Each test walks every production file with the type checker.
setDefaultTimeout(120_000);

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

/** Where `node` sits: its enclosing class, function, method or named arrow, dotted. */
function enclosingOf(node: ts.Node): string {
   const names: string[] = [];
   for (let p: ts.Node | undefined = node.parent; p; p = p.parent) {
      let name: string | undefined;
      if (
         (ts.isFunctionDeclaration(p) ||
            ts.isMethodDeclaration(p) ||
            ts.isClassDeclaration(p) ||
            ts.isGetAccessorDeclaration(p)) &&
         p.name
      ) {
         name = p.name.getText();
      } else if (
         (ts.isArrowFunction(p) || ts.isFunctionExpression(p)) &&
         (ts.isVariableDeclaration(p.parent) ||
            ts.isPropertyAssignment(p.parent) ||
            ts.isPropertyDeclaration(p.parent))
      ) {
         name = p.parent.name.getText();
      }
      if (name) names.unshift(name);
   }
   return names.join(".") || "<module>";
}

const isOpaque = (type: ts.Type) =>
   (type.flags &
      (ts.TypeFlags.Any | ts.TypeFlags.Unknown | ts.TypeFlags.Never)) !==
   0;

/** Whether `type` holds a SQL member or a compile's method (never `any`). */
function sqlShaped(type: ts.Type): boolean {
   return !isAny(type) && (sqlBearing(type) || compilesOrAny(type));
}

/** Modules a cast or a hand-off is never counted in: the SQL modules and the brands'. */
const CAST_FREE = new Set([
   ...SQL_MODULES,
   "service/governance/governed_runnable.ts",
]);

/** Count `key` in `counts`. */
const tally = (counts: Record<string, number>, key: string) => {
   counts[key] = (counts[key] ?? 0) + 1;
};

/**
 * Every type assertion (`as T`, `<T>x`, `as never`) that hides a SQL member
 * from the checks above: the value cast holds one, or the value is opaque
 * (`unknown`, `any`, `never`) and the type it is cast to holds one. By file
 * and enclosing symbol, with a count.
 */
function castSites(): Record<string, number> {
   const counts: Record<string, number> = {};
   for (const sf of files) {
      const file = rel(sf.fileName);
      if (CAST_FREE.has(file)) continue;
      const visit = (node: ts.Node): void => {
         if (ts.isAsExpression(node) || ts.isTypeAssertionExpression(node)) {
            const from = checker.getTypeAtLocation(node.expression);
            const to = checker.getTypeAtLocation(node.type);
            if (sqlBearing(from) || (isOpaque(from) && sqlShaped(to))) {
               tally(counts, `${file}#${enclosingOf(node)}`);
            }
         }
         ts.forEachChild(node, visit);
      };
      visit(sf);
   }
   return counts;
}

/** Whether a parameter's declared type erases what is passed: opaque, `object`, `{}` or a bare type parameter. */
function erasing(typeNode: ts.TypeNode | undefined): boolean {
   if (!typeNode) return false;
   if (
      typeNode.kind === ts.SyntaxKind.UnknownKeyword ||
      typeNode.kind === ts.SyntaxKind.AnyKeyword ||
      typeNode.kind === ts.SyntaxKind.ObjectKeyword
   ) {
      return true;
   }
   if (ts.isTypeLiteralNode(typeNode) && typeNode.members.length === 0) {
      return true;
   }
   const type = checker.getTypeFromTypeNode(typeNode);
   // The same through an alias (`type Opaque = unknown`): decided on the
   // resolved type, not its spelling.
   if (
      type.flags &
      (ts.TypeFlags.Any | ts.TypeFlags.Unknown | ts.TypeFlags.NonPrimitive)
   ) {
      return true;
   }
   if (
      type.flags & ts.TypeFlags.Object &&
      checker.getPropertiesOfType(type).length === 0 &&
      type.getCallSignatures().length === 0 &&
      type.getConstructSignatures().length === 0 &&
      !checker.getIndexInfosOfType(type).length
   ) {
      return true;
   }
   if ((type.flags & ts.TypeFlags.TypeParameter) === 0) return false;
   // A standard or library container's own parameter (`Map<K, V>.set`,
   // `Promise<T>`) keeps what it stores typed. Anything else's, our own
   // `Box<T>` or a function's (`<T>(x: T, k: keyof T)`), may index it blind.
   const owner = type.symbol?.declarations?.[0]?.parent;
   if (
      !owner ||
      !(ts.isClassDeclaration(owner) || ts.isInterfaceDeclaration(owner))
   ) {
      return true;
   }
   const declaredIn = owner.getSourceFile().fileName;
   const standard = /[\\/]lib\.[^\\/]*\.d\.ts$/.test(declaredIn);
   const outsideServer = !path.resolve(declaredIn).startsWith(SRC + path.sep);
   return !(standard || outsideServer);
}

/**
 * Every SQL-bearing argument handed to a parameter that erases it (see
 * {@link erasing}): `Reflect.get`, a generic indexed helper. By file and
 * enclosing symbol, with a count.
 */
function erasedArgumentSites(): Record<string, number> {
   const counts: Record<string, number> = {};
   for (const sf of files) {
      const file = rel(sf.fileName);
      if (CAST_FREE.has(file)) continue;
      const visit = (node: ts.Node): void => {
         if (ts.isCallExpression(node) || ts.isNewExpression(node)) {
            const declaration = checker
               .getResolvedSignature(node)
               ?.getDeclaration();
            // A call into the brands or the SQL modules is the pinned path.
            if (
               declaration &&
               CAST_FREE.has(rel(declaration.getSourceFile().fileName))
            ) {
               ts.forEachChild(node, visit);
               return;
            }
            const params =
               declaration && "parameters" in declaration
                  ? declaration.parameters
                  : undefined;
            (node.arguments ?? []).forEach((arg, i) => {
               if (!params?.length) return;
               const param =
                  params[Math.min(i, params.length - 1)] ?? undefined;
               let typeNode = param?.type;
               if (
                  param?.dotDotDotToken &&
                  typeNode &&
                  ts.isArrayTypeNode(typeNode)
               ) {
                  typeNode = typeNode.elementType;
               }
               if (
                  erasing(typeNode) &&
                  sqlBearing(checker.getTypeAtLocation(arg))
               ) {
                  tally(counts, `${file}#${enclosingOf(node)}`);
               }
            });
         }
         ts.forEachChild(node, visit);
      };
      visit(sf);
   }
   return counts;
}

/**
 * Each exported callable of `sf` (a function declaration, or an exported
 * `const` holding an arrow or a function expression) that returns a
 * parameter it took as erasing (see {@link erasing}): `name(param)`.
 */
function passThroughsIn(sf: ts.SourceFile): string[] {
   const out: string[] = [];
   const exported = (node: ts.Node) =>
      ts.canHaveModifiers(node) &&
      (ts.getModifiers(node) ?? []).some(
         (m) => m.kind === ts.SyntaxKind.ExportKeyword,
      );
   const callables: { name: string; fn: ts.SignatureDeclaration }[] = [];
   for (const statement of sf.statements) {
      if (ts.isFunctionDeclaration(statement) && statement.name) {
         if (exported(statement)) {
            callables.push({ name: statement.name.text, fn: statement });
         }
      } else if (ts.isVariableStatement(statement) && exported(statement)) {
         for (const d of statement.declarationList.declarations) {
            if (
               d.initializer &&
               (ts.isArrowFunction(d.initializer) ||
                  ts.isFunctionExpression(d.initializer))
            ) {
               callables.push({ name: d.name.getText(), fn: d.initializer });
            }
         }
      }
   }
   for (const { name, fn } of callables) {
      const returned = fn.type
         ? checker.getTypeFromTypeNode(fn.type)
         : undefined;
      for (const param of fn.parameters) {
         if (!erasing(param.type) || !ts.isIdentifier(param.name)) continue;
         const paramName = param.name.text;
         const paramType = checker.getTypeAtLocation(param);
         const isParam = (node: ts.Node | undefined) =>
            node !== undefined &&
            ts.isIdentifier(node) &&
            node.text === paramName;
         let returnsIt =
            returned !== undefined &&
            (returned === paramType ||
               (returned.isUnion() && returned.types.includes(paramType)));
         const body = (fn as { body?: ts.Node }).body;
         // An arrow's expression body is its return.
         if (body && !ts.isBlock(body) && isParam(body)) returnsIt = true;
         const visit = (node: ts.Node): void => {
            if (ts.isReturnStatement(node) && isParam(node.expression)) {
               returnsIt = true;
            }
            ts.forEachChild(node, visit);
         };
         if (body) visit(body);
         if (returnsIt) out.push(`${rel(sf.fileName)} ${name}(${paramName})`);
      }
   }
   return out;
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

   it("compile_facts.ts compiles and reads, and never runs a query", () => {
      const runs = sqlSites()
         .filter((s) => s.file === FACTS_MODULE)
         .filter((s) =>
            /(^|\.)(run|runStream|loadPreparedResult)$/.test(s.member),
         )
         .map((s) => `${s.line} ${s.member}`);
      expect(runs).toEqual([]);
   });

   it("no SQL module passes a value back through an erasing parameter", () => {
      // The hand-off ratchet exempts a call into a SQL module, which holds
      // only while none of their exports returns a parameter it took as
      // unknown, any or a bare type parameter.
      expect(
         SQL_MODULES.flatMap((module) =>
            passThroughsIn(files.find((f) => rel(f.fileName) === module)!),
         ),
      ).toEqual([]);
   });

   it("query_execution.ts runs only a CallerRunnable, and shows a CheckedRunnable's SQL", () => {
      const params = firstParameterTypes(CALLER_MODULE);
      for (const name of ["prepareAndRun", "preparedSQL"]) {
         expect({ name, type: params.get(name) }).toEqual({
            name,
            type: "CallerRunnable",
         });
      }
      expect(params.get("compiledSQL")).toBe("CheckedRunnable");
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
         path.join(SRC, "service", "query", "model_serving.ts"),
         "utf8",
      );
      expect(
         importersOf(BUILD_MODULE).get("service/query/model_serving.ts"),
      ).toEqual(["buildPrepared"]);
      expect(text).not.toContain("declaredBuild");
   });

   it("only query_execution.ts's callers turn a CallerRunnable into SQL", () => {
      const callers = [...importersOf(CALLER_MODULE)]
         .filter(([, names]) =>
            names.some((n) =>
               ["prepareAndRun", "preparedSQL", "compiledSQL", "*"].includes(n),
            ),
         )
         .map(([file]) => file)
         .sort();
      // The query pipeline and /compile: both hold a CallerRunnable only
      // from govern().
      expect(callers).toEqual([
         "service/compile/compile_source.ts",
         "service/query/model_serving.ts",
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
      // A probe goes into a version's file, and comes out for a reader, at one place each.
      expect([users("savedProbe"), users("probeSaved")]).toEqual([
         ["service/materialization/plan/string_reads.ts"],
         ["service/materialization/serve/string_answers.ts"],
      ]);
      expect([...importersOf(RAW_MODULE).keys()]).toEqual([
         "service/package/package.ts",
      ]);
   });
});

/**
 * Every bypass form the scan must catch, in a probe module compiled beside
 * the real ones (so its imports resolve), scanned by the same code.
 */
const PROBE = path.join(SRC, "service", "governance", "zz_k1_probe.ts");
const PROBE_TEXT = `
import type {
   BuildTarget, Model, ModelMaterializer, PersistSource, PreparedQuery,
   PreparedResult, QueryMaterializer, Runtime,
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
export function search(m: ModelMaterializer) { return m.search("s", "t"); }
export function hide(q: QueryMaterializer) { return q as unknown as { x: 1 }; }
export function wear(v: unknown) { return v as QueryMaterializer; }
export function reflect(q: QueryMaterializer) { return Reflect.get(q, "run"); }
function indexed<T>(x: T, k: keyof T) { return x[k]; }
export function generic(q: QueryMaterializer) { return indexed(q, "getSQL"); }
class Box<T> { constructor(readonly value: T) {} read(k: keyof T) { return this.value[k]; } }
export function boxed(q: QueryMaterializer) { return new Box(q); }
type Opaque = unknown;
function keep(x: Opaque) { return x; }
export function aliased(q: QueryMaterializer) { return keep(q); }
export const id = (x: unknown) => x;
export const idBlock = function (x: unknown) { return x; };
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
            "19:ModelMaterializer.search",
         ]);
         const at = "service/governance/zz_k1_probe.ts";
         expect(castSites()).toEqual({
            [`${at}#anyCast`]: 1,
            [`${at}#hide`]: 1,
            [`${at}#wear`]: 1,
         });
         expect(erasedArgumentSites()).toEqual({
            [`${at}#reflect`]: 1,
            [`${at}#generic`]: 1,
            [`${at}#boxed`]: 1,
            [`${at}#aliased`]: 1,
         });
         // A re-export with a .js specifier and a dynamic import both count.
         const probeImports = importsOf(files[0])
            .filter((i) => i.file === path.join(SRC, BUILD_MODULE))
            .map((i) => i.names.join(","));
         expect(probeImports).toEqual(["buildSQL", "*"]);
         // An exported arrow or function expression is checked as a
         // declaration is: returning an erasing parameter is a pass-through.
         expect(passThroughsIn(files[0]).sort()).toEqual(
            [
               "service/governance/zz_k1_probe.ts id(x)",
               "service/governance/zz_k1_probe.ts idBlock(x)",
            ].sort(),
         );
      } finally {
         ({ checker, files } = saved);
      }
   });
});

/**
 * Every type assertion that hides a SQL member today (see {@link castSites}),
 * by file and enclosing symbol: the compiled-IR readers' view casts. A ratchet:
 * a new one, or one more in a symbol, fails; one gone is removed here.
 */
const CAST_PINS: Record<string, number> = {
   "service/compile/compile_source.ts#assertExtractReads": 1,
   "service/extracts/extract_result_metadata.ts#restoreTargetOutputMetadata": 1,
   "service/governance/query_governor.ts#QueryGovernor.assertAuthorizedForAllSources": 2,
   "service/governance/query_governor.ts#QueryGovernor.assertAuthorizedFromCompiledRunnable": 1,
   "service/governance/query_governor.ts#QueryGovernor.assertDocumentJoinsQueryable": 1,
   "service/governance/query_governor.ts#QueryGovernor.assertGateLanded": 1,
   "service/governance/query_governor.ts#QueryGovernor.assertGraftedGatesBind": 1,
   "service/materialization/plan/addressing.ts#presentAs": 1,
   "service/materialization/plan/materialize_compile.ts#withCrossFileColumnsKept.shape": 1,
   "service/materialization/plan/materialize_compile.ts#withCrossFileColumnsKept.storedShape": 1,
   "service/materialization/plan/materialize_compile.ts#withStoredColumns": 1,
   "service/materialization/plan/table_reads.ts#reachedBy": 2,
   "service/materialization/serve/declaring_file_variant.ts#compileDeclaringFileVariant": 2,
   "service/materialization/serve/declaring_file_variant.ts#namesDeclaredIn": 1,
   "service/materialization/serve/rollup_variants.ts#RollupVariantServe.compile": 2,
   "service/materialization/serve/served_copy_serve.ts#ServedCopyServe.passLoader": 2,
   "service/package/model.ts#Model.create": 1,
   "service/package/model.ts#Model.factsFor": 1,
   "service/package/model.ts#Model.preparedCellQueries": 1,
   "service/package/model.ts#Model.servingRuntime": 1,
   "service/model/model_runtime.ts#hydrateNotebookCells": 1,
   "service/model/model_runtime.ts#makeHydrationRuntime": 1,
   "service/model/probe_compiler.ts#compileProbe": 1,
   "service/query/model_serving.ts#roundStoredAnswerAsLive": 2,
};

/**
 * Every SQL-bearing value handed to a parameter that erases it today (see
 * {@link erasedArgumentSites}), by file and enclosing symbol: the IR readers
 * that take `unknown`. A ratchet, as {@link CAST_PINS}.
 */
const ERASED_ARGUMENT_PINS: Record<string, number> = {
   "service/compile/compile_document.ts#compileDocument": 2,
   "service/entities/plan.ts#readDigests": 1,
   "service/extracts/extract_binding.ts#ExtractBinder.describeAtOrigin": 1,
   "service/extracts/extract_binding.ts#ExtractBinder.readShapes": 2,
   "service/extracts/extract_binding.ts#ExtractBinder.storageRewriteContext.sourceRoots": 1,
   "service/extracts/extract_binding.ts#ExtractBinder.viewReadsOf": 1,
   "service/governance/gate_classification.ts#liftGateCondition": 1,
   "service/governance/given.ts#givensInReadOrder": 1,
   "service/governance/query_governor.ts#QueryGovernor.assertGateLanded": 1,
   "service/governance/query_governor.ts#QueryGovernor.decideBuild": 1,
   "service/materialization/plan/build_plan.ts#addAccessReads": 1,
   "service/materialization/plan/build_plan.ts#addModelFreshnessFindings": 1,
   "service/materialization/plan/build_plan.ts#collectGeneratedMaterialize": 1,
   "service/materialization/plan/build_plan.ts#collectGeneratedPersistedViews": 1,
   "service/materialization/plan/build_plan.ts#collectGeneratedRollups": 1,
   "service/materialization/plan/build_plan.ts#collectFileFindings": 1,
   "service/materialization/plan/build_plan.ts#collectGeneratedTables": 1,
   "service/materialization/plan/build_plan.ts#collectPersistLines": 1,
   "service/materialization/plan/build_plan.ts#collectPersistQueryFindings": 1,
   "service/materialization/plan/build_plan.ts#dotDirectoryFindings": 2,
   "service/materialization/plan/build_plan.ts#gateEntryPointOf.def": 1,
   "service/materialization/plan/build_plan.ts#plannedFacts": 1,
   "service/materialization/plan/build_plan.ts#withOtherFileBases": 1,
   // The definition that a plan compares; no SQL is made of it.
   "service/materialization/plan/build_plan.ts#writtenAs": 1,
   "service/materialization/plan/incremental_declaration.ts#queryDefinitionFieldKinds": 1,
   "service/materialization/plan/materialization_eligibility.ts#assertManagedBuildRunsMalloySql": 1,
   "service/materialization/plan/materialization_eligibility.ts#assertNoUnboundParameter": 1,
   "service/materialization/plan/materialization_eligibility.ts#referencesAuthorize": 1,
   "service/materialization/plan/materialization_eligibility.ts#unkeyableRefusal": 1,
   "service/materialization/plan/materialize_compile.ts#chainOver": 1,
   "service/materialization/plan/materialize_compile.ts#companionCompiler.compileCopy": 1,
   "service/materialization/plan/materialize_compile.ts#compileCompanion": 1,
   "service/materialization/plan/materialize_compile.ts#compileCrossFileCompanion": 2,
   "service/materialization/plan/persist_dynamic_terms.ts#admitGivenPositions": 1,
   "service/materialization/plan/persist_dynamic_terms.ts#buildReadsCurrentTime": 1,
   "service/materialization/plan/persist_dynamic_terms.ts#buildSubstitutesAGiven": 1,
   "service/materialization/plan/persist_dynamic_terms.ts#currentTimeReadsOf": 1,
   "service/materialization/plan/persist_dynamic_terms.ts#inheritedGivenWhereRefusal": 1,
   "service/materialization/plan/persist_dynamic_terms.ts#readTimeDynamicTerms": 1,
   "service/materialization/plan/persist_dynamic_terms.ts#storedAsOfBuild": 1,
   "service/materialization/plan/persist_source_fields.ts#deriveColumns": 1,
   "service/materialization/plan/persisted_view_compile.ts#compileOverStoredGroup": 1,
   "service/materialization/plan/persisted_view_compile.ts#persistedQueryRefusalReason": 1,
   "service/materialization/plan/persisted_view_compile.ts#persistedViewRefusalReason": 1,
   "service/materialization/plan/rollup_compile.ts#compileOverStoredBases.compileOverStored": 1,
   // Whether it runs SQL that its author wrote; no SQL is made of it.
   "service/materialization/plan/stored_tables.ts#StoredTablesPlanner.finish": 1,
   // What a build reads, matched to its refused inputs; no SQL is made of it.
   "service/materialization/run/input_refusals.ts#inputRefusalsOf": 1,
   "service/materialization/run/instructed_build.ts#InstructedBuild.buildInstructedSource": 1,
   // Which tables a build reads; no SQL is made of it.
   "service/materialization/run/real_columns_record.ts#recordingRealColumns": 1,
   "service/materialization/serve/read_admission.ts#queryReadsAccess": 2,
   "service/materialization/serve/served_copy_pairs.ts#pairGatesRead.reads": 1,
   "service/materialization/simulated_build.ts#declaredFields": 1,
   "service/model/probe_compiler.ts#compileProbe": 1,
};

/** `actual` against its pinned counts, both ways. */
function expectPinned(
   actual: Record<string, number>,
   pinned: Record<string, number>,
): void {
   const grown = Object.entries(actual)
      .filter(([key, n]) => n > (pinned[key] ?? 0))
      .map(([key, n]) => `${key}: ${n} (pinned ${pinned[key] ?? 0})`);
   // A new or grown site: do not hide a SQL member; read it in a SQL module.
   expect(grown).toEqual([]);
   const shrunk = Object.entries(pinned)
      .filter(([key, n]) => (actual[key] ?? 0) < n)
      .map(([key, n]) => `${key}: ${actual[key] ?? 0} (pinned ${n})`);
   // Gone or fewer: lower its pin here, so it cannot grow back.
   expect(shrunk).toEqual([]);
}

describe("K-1: casts and hand-offs that hide a SQL member are pinned", () => {
   it("no new type assertion hides a SQL member", () => {
      expectPinned(castSites(), CAST_PINS);
   });

   it("no new SQL-bearing value is handed to a parameter that erases it", () => {
      expectPinned(erasedArgumentSites(), ERASED_ARGUMENT_PINS);
   });
});
