// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `CallerRunnable` and `BuildRunnable` are type brands, so the compiler
 * cannot stop a file from minting or unwrapping one: this spec does (rule
 * K-1, docs/materialization-architecture.md, "Policy over data"). It reads
 * the type-checked program, so an import alias, a re-export or an
 * angle-bracket cast is resolved to what it names.
 *
 * - Only `QueryGovernor.authorizeAndBindRunnable` (which holds the explicit
 *   bypass branch too) calls `mintCallerRunnable`, and only
 *   `QueryGovernor.govern` calls that.
 * - Only `QueryGovernor.decideBuild` (behind `governBuild`) and
 *   `declaredBuild` (`build_statement.ts`) call `mintBuildRunnable`.
 * - Only `query_execution.ts` and the governor unwrap a CallerRunnable;
 *   only `build_statement.ts` unwraps a BuildRunnable.
 * - `governBuild` is called only by `ModelServing.compileStoredRoute` and by
 *   `ModelServing.liveBuildRead`, the read of an extract built from its origin.
 * - `declaredBuild` (an author's declaration, for its build) is called only
 *   from the build and declaration modules: `materialization/plan/`,
 *   `materialization/run/` and `extracts/`. That list IS the boundary of
 *   "an author's declaration": no request path reaches those modules with a
 *   caller's text.
 * - No production file casts to either brand, and none passes a minter or
 *   an unwrapper around as a value.
 *
 * A new minter or unwrapper is a new way to run a query nobody governed;
 * adding one means changing this spec on purpose.
 */
import { beforeAll, describe, expect, it, setDefaultTimeout } from "bun:test";
import * as ts from "typescript";
import * as path from "path";
import {
   probeProgram,
   resolved,
   serverProgram,
   SRC,
   srcRel,
} from "../../test_helpers/server_program";

const MODULE = "service/governance/governed_runnable.ts";
const GOVERNOR = "service/governance/query_governor.ts";
const BUILD = "service/governance/build_statement.ts";
const EXECUTION = "service/query/query_execution.ts";
const SERVING = "service/query/model_serving.ts";

const BRANDS: ReadonlySet<string> = new Set([
   "CallerRunnable",
   "CheckedRunnable",
   "BuildRunnable",
]);
const GUARDED: ReadonlySet<string> = new Set([
   "mintCallerRunnable",
   "callerMaterializer",
   "mintBuildRunnable",
   "buildSourceOf",
   "mintCheckedRunnable",
   "checkedMaterializer",
]);

// Each test walks every production file with the type checker.
setDefaultTimeout(120_000);

let checker: ts.TypeChecker;
let files: ts.SourceFile[];

beforeAll(() => {
   ({ checker, files } = serverProgram());
}, 180_000);

/** `symbol`'s name, through aliases, when it is one of `names` declared in `file`. */
function declaredIn(
   symbol: ts.Symbol | undefined,
   file: string,
   names: ReadonlySet<string>,
): string | undefined {
   const target = resolved(checker, symbol);
   if (!target || !names.has(target.name)) return undefined;
   return target.declarations?.some(
      (d) => srcRel(d.getSourceFile().fileName) === file,
   )
      ? target.name
      : undefined;
}

/**
 * The brand `type` carries, decided on the resolved type, so a local alias
 * (`type B = BuildRunnable`) or an intersection is seen through: the name of
 * the brand type that declares a `[BRAND]` member it has.
 */
function brandOf(type: ts.Type): string | undefined {
   for (const prop of checker.getPropertiesOfType(type)) {
      for (const decl of prop.declarations ?? []) {
         if (srcRel(decl.getSourceFile().fileName) !== MODULE) continue;
         for (let p: ts.Node | undefined = decl.parent; p; p = p.parent) {
            if (ts.isTypeAliasDeclaration(p)) {
               if (BRANDS.has(p.name.text)) return p.name.text;
               break;
            }
         }
      }
   }
   return undefined;
}

/** `Class.method` (or the function) enclosing `node`. */
function enclosing(node: ts.Node): string {
   const names: string[] = [];
   for (let p: ts.Node | undefined = node.parent; p; p = p.parent) {
      if (
         (ts.isMethodDeclaration(p) || ts.isFunctionDeclaration(p)) &&
         p.name
      ) {
         names.unshift(p.name.getText());
      } else if (ts.isClassDeclaration(p) && p.name) {
         names.unshift(p.name.text);
      }
   }
   return names.join(".");
}

interface Use {
   name: string;
   at: string;
   call: boolean;
}

/**
 * Every reference to a guarded function outside the brand module (an
 * import or export specifier is not one), and every cast to a brand.
 */
function scan(): { uses: Use[]; casts: string[] } {
   const uses: Use[] = [];
   const casts: string[] = [];
   for (const sf of files) {
      const file = srcRel(sf.fileName);
      if (file === MODULE) continue;
      const visit = (node: ts.Node): void => {
         if (
            ts.isIdentifier(node) &&
            !ts.isImportSpecifier(node.parent) &&
            !ts.isExportSpecifier(node.parent)
         ) {
            const name = declaredIn(
               checker.getSymbolAtLocation(node),
               MODULE,
               GUARDED,
            );
            if (name) {
               uses.push({
                  name,
                  at: `${file} ${enclosing(node)}`,
                  call:
                     ts.isCallExpression(node.parent) &&
                     node.parent.expression === node,
               });
            }
         }
         if (ts.isAsExpression(node) || ts.isTypeAssertionExpression(node)) {
            {
               const name = brandOf(checker.getTypeFromTypeNode(node.type));
               if (name) {
                  const line =
                     sf.getLineAndCharacterOfPosition(node.getStart()).line + 1;
                  casts.push(`${file}:${line} ${name}`);
               }
            }
         }
         ts.forEachChild(node, visit);
      };
      visit(sf);
   }
   return { uses, casts };
}

/** Where `declaredBuild` may be called: the build and declaration modules. */
const DECLARATION_MODULES = [
   /^service\/materialization\/plan\//,
   /^service\/materialization\/run\//,
   /^service\/extracts\//,
];

/** Every reference to `declaredBuild` (through aliases), outside build_statement.ts. */
function declaredBuildUses(): string[] {
   const out: string[] = [];
   for (const sf of files) {
      const file = srcRel(sf.fileName);
      if (file === BUILD) continue;
      const visit = (node: ts.Node): void => {
         if (
            ts.isIdentifier(node) &&
            !ts.isImportSpecifier(node.parent) &&
            !ts.isExportSpecifier(node.parent) &&
            declaredIn(
               checker.getSymbolAtLocation(node),
               BUILD,
               new Set(["declaredBuild"]),
            )
         ) {
            out.push(`${file} ${enclosing(node)}`);
         }
         ts.forEachChild(node, visit);
      };
      visit(sf);
   }
   return out.sort();
}

/**
 * `${file} ${enclosing}` of each call of `QueryGovernor`'s `method`, by the
 * symbol the call resolves to (another class's method of the same name is
 * not one).
 */
function governorCalls(method: string): string[] {
   const out: string[] = [];
   for (const sf of files) {
      const visit = (node: ts.Node): void => {
         if (
            ts.isCallExpression(node) &&
            ts.isPropertyAccessExpression(node.expression) &&
            node.expression.name.text === method
         ) {
            const target = resolved(
               checker,
               checker.getSymbolAtLocation(node.expression.name),
            );
            const decl = target?.declarations?.[0];
            if (
               decl &&
               srcRel(decl.getSourceFile().fileName) === GOVERNOR &&
               ts.isClassDeclaration(decl.parent) &&
               decl.parent.name?.text === "QueryGovernor"
            ) {
               out.push(`${srcRel(sf.fileName)} ${enclosing(node)}`);
            }
         }
         ts.forEachChild(node, visit);
      };
      visit(sf);
   }
   return out.sort();
}

/** `${file} ${enclosing}` of each call of a method named `method`. */
function callsOfMethod(method: string): string[] {
   const out: string[] = [];
   for (const sf of files) {
      const visit = (node: ts.Node): void => {
         if (
            ts.isCallExpression(node) &&
            ts.isPropertyAccessExpression(node.expression) &&
            node.expression.name.text === method
         ) {
            out.push(`${srcRel(sf.fileName)} ${enclosing(node)}`);
         }
         ts.forEachChild(node, visit);
      };
      visit(sf);
   }
   return out.sort();
}

describe("CallerRunnable and BuildRunnable minting and unwrapping", () => {
   it("each guarded function is called only where the rule allows, never passed as a value", () => {
      const { uses } = scan();
      const values = uses
         .filter((u) => !u.call)
         .map((u) => `${u.name} @ ${u.at}`);
      expect(values).toEqual([]);
      const where = (name: string) =>
         uses
            .filter((u) => u.name === name)
            .map((u) => u.at)
            .sort();
      // The bypass branch and the one non-bypass exit (`bound`).
      expect(where("mintCallerRunnable")).toEqual([
         `${GOVERNOR} QueryGovernor.authorizeAndBindRunnable`,
         `${GOVERNOR} QueryGovernor.authorizeAndBindRunnable`,
      ]);
      expect(where("mintBuildRunnable")).toEqual(
         [
            `${BUILD} declaredBuild`,
            `${GOVERNOR} QueryGovernor.decideBuild`,
         ].sort(),
      );
      const files = (name: string) =>
         [...new Set(where(name).map((w) => w.split(" ")[0]))].sort();
      expect(files("callerMaterializer")).toEqual([GOVERNOR, EXECUTION].sort());
      expect(files("buildSourceOf")).toEqual([BUILD]);
      // A check's result: minted from what the governor decided, unwrapped
      // only into `compiledSQL`'s SQL text, never run.
      expect(where("mintCheckedRunnable")).toEqual([
         `${GOVERNOR} QueryGovernor.assertAuthorizedForAllSources`,
         `${GOVERNOR} QueryGovernor.check`,
      ]);
      expect(files("checkedMaterializer")).toEqual([EXECUTION]);
   });

   it("no production file casts to CallerRunnable or BuildRunnable", () => {
      expect(scan().casts).toEqual([]);
   });

   it("govern() and check() have the callers they have, and decide() only them", () => {
      // A new caller of govern() gets a runnable it may run; of check(), a
      // result it may only read SQL text from. Either is noticed here.
      expect(governorCalls("govern")).toEqual([
         `${GOVERNOR} QueryGovernor.assertAuthorizedForAllSources`,
         `${SERVING} ModelServing.govern`,
         `${SERVING} ModelServing.retryLive`,
      ]);
      expect(governorCalls("check")).toEqual([
         `${GOVERNOR} QueryGovernor.assertAuthorizedForAllSources`,
         `${GOVERNOR} QueryGovernor.assertAuthorizedFromCompiledRunnable`,
      ]);
      expect(governorCalls("decide")).toEqual([
         `${GOVERNOR} QueryGovernor.check`,
         `${GOVERNOR} QueryGovernor.govern`,
      ]);
   });

   it("authorizeAndBindRunnable is private and called only by decide()", () => {
      const governor = files.find((f) => srcRel(f.fileName) === GOVERNOR)!;
      let modifiers: string[] | undefined;
      const visit = (node: ts.Node): void => {
         if (
            ts.isMethodDeclaration(node) &&
            node.name.getText() === "authorizeAndBindRunnable"
         ) {
            modifiers = node.modifiers?.map((m) => m.getText());
         }
         ts.forEachChild(node, visit);
      };
      visit(governor);
      expect(modifiers).toContain("private");
      expect(callsOfMethod("authorizeAndBindRunnable")).toEqual([
         `${GOVERNOR} QueryGovernor.decide`,
      ]);
   });

   it("declaredBuild is called only from the build and declaration modules", () => {
      const uses = declaredBuildUses();
      expect(uses.length).toBeGreaterThan(0);
      expect(
         uses.filter(
            (use) =>
               !DECLARATION_MODULES.some((m) => m.test(use.split(" ")[0])),
         ),
      ).toEqual([]);
   });

   it("only decideBuild makes a governed build, and only compileStoredRoute and an extract's live read ask for one", () => {
      expect(callsOfMethod("decideBuild")).toEqual([
         `${GOVERNOR} QueryGovernor.governBuild`,
      ]);
      expect(callsOfMethod("governBuild")).toEqual([
         `${SERVING} ModelServing.compileStoredRoute`,
         `${SERVING} ModelServing.liveBuildRead`,
      ]);
   });
});

describe("the audit catches every way around it", () => {
   it("an aliased or angle-bracket cast, and an aliased minter called or passed", () => {
      const probe = probeProgram(
         path.join(SRC, "service", "zz_k1_audit_probe.ts"),
         [
            `import type { QueryMaterializer } from "@malloydata/malloy";`,
            `import {`,
            `   mintCallerRunnable as mint,`,
            `   type CallerRunnable as C,`,
            `   type BuildRunnable,`,
            `} from "./governance/governed_runnable";`,
            `export const a = (q: QueryMaterializer) => q as unknown as C;`,
            `export const b = (q: unknown) => <BuildRunnable>q;`,
            `export function c(q: QueryMaterializer) { return mint(q); }`,
            `export const d = [mint];`,
            `type Local = BuildRunnable;`,
            `export const f = (q: unknown) => q as Local;`,
            `import { declaredBuild as declared } from "./governance/build_statement";`,
            `export function e(q: QueryMaterializer) { return declared(q); }`,
         ].join("\n"),
      );
      const saved = { checker, files };
      checker = probe.checker;
      files = [probe.sourceFile];
      try {
         const { uses, casts } = scan();
         expect(casts).toEqual([
            "service/zz_k1_audit_probe.ts:7 CallerRunnable",
            "service/zz_k1_audit_probe.ts:8 BuildRunnable",
            "service/zz_k1_audit_probe.ts:12 BuildRunnable",
         ]);
         expect(declaredBuildUses()).toEqual([
            "service/zz_k1_audit_probe.ts e",
         ]);
         expect(uses.map((u) => `${u.name} ${u.at} ${u.call}`)).toEqual([
            "mintCallerRunnable service/zz_k1_audit_probe.ts c true",
            "mintCallerRunnable service/zz_k1_audit_probe.ts  false",
         ]);
      } finally {
         ({ checker, files } = saved);
      }
   });
});
