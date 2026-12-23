// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Who imports what from the server's source: the reading behind
 * export_ratchet.spec.ts. Names, not symbols: an import is matched to the file
 * its relative specifier resolves to, and a module read whole (a namespace
 * used whole, `export *`, a dynamic `import()`) counts as importing every
 * name it exports. Untracked files count too (not ignored ones), so a stray
 * probe file can fail a local run that CI, on a clean checkout, passes.
 */

import { spawnSync } from "child_process";
import * as fs from "fs";
import * as path from "path";
import * as ts from "typescript";

const SERVER_DIR = path.resolve(__dirname, "../..");
const SRC_DIR = path.join(SERVER_DIR, "src");
const REPO_DIR = path.resolve(SERVER_DIR, "../..");

const CODE = /\.(ts|tsx|mts|cts|js|mjs|cjs)$/;

const isSpec = (f: string) => /\.spec\.tsx?$/.test(f);
const srcRel = (f: string) =>
   path.relative(SRC_DIR, f).split(path.sep).join("/");

/** Every code file in the repository git tracks or would (untracked, not ignored), absolute. */
function trackedCodeFiles(): string[] {
   const out = spawnSync(
      "git",
      ["ls-files", "-z", "--cached", "--others", "--exclude-standard"],
      {
         cwd: REPO_DIR,
         encoding: "utf8",
         maxBuffer: 64 * 1024 * 1024,
      },
   );
   if (out.status !== 0) throw new Error(`git ls-files: ${out.stderr}`);
   return out.stdout
      .split("\0")
      .filter((f) => CODE.test(f) && !f.endsWith(".d.ts"))
      .map((f) => path.join(REPO_DIR, f))
      .filter((f) => fs.existsSync(f));
}

/**
 * The files whose imports can reach the server's source: everything in
 * packages/server, and any other file that spells a path into it.
 */
function importingFiles(): string[] {
   const serverPrefix = SERVER_DIR + path.sep;
   return trackedCodeFiles().filter(
      (f) =>
         f.startsWith(serverPrefix) ||
         fs.readFileSync(f, "utf8").includes("server/src"),
   );
}

/** The server's production-tree modules an export can live in. */
function exportingFiles(): string[] {
   const prefix = SRC_DIR + path.sep;
   return trackedCodeFiles().filter(
      (f) => f.startsWith(prefix) && /\.tsx?$/.test(f) && !isSpec(f),
   );
}

function parse(file: string): ts.SourceFile {
   return ts.createSourceFile(
      file,
      fs.readFileSync(file, "utf8"),
      ts.ScriptTarget.Latest,
      true,
   );
}

function resolveModule(from: string, spec: string): string | undefined {
   if (!spec.startsWith(".")) return undefined;
   const p = path
      .resolve(path.dirname(from), spec)
      .replace(/\.(js|mjs|ts)$/, "");
   for (const c of [`${p}.ts`, `${p}.tsx`, path.join(p, "index.ts"), p]) {
      if (fs.existsSync(c) && fs.statSync(c).isFile()) return c;
   }
   return undefined;
}

const hasExport = (n: ts.Node) =>
   ts.canHaveModifiers(n) &&
   (ts.getModifiers(n) ?? []).some(
      (m) => m.kind === ts.SyntaxKind.ExportKeyword,
   );

const isNamedDeclaration = (
   st: ts.Statement,
): st is
   | ts.FunctionDeclaration
   | ts.ClassDeclaration
   | ts.InterfaceDeclaration
   | ts.TypeAliasDeclaration
   | ts.EnumDeclaration =>
   ts.isFunctionDeclaration(st) ||
   ts.isClassDeclaration(st) ||
   ts.isInterfaceDeclaration(st) ||
   ts.isTypeAliasDeclaration(st) ||
   ts.isEnumDeclaration(st);

/** The names a file exports, by its own declarations and export lists. */
function exportedNames(sf: ts.SourceFile): string[] {
   const out: string[] = [];
   for (const st of sf.statements) {
      if (ts.isExportDeclaration(st)) {
         if (st.exportClause && ts.isNamedExports(st.exportClause)) {
            for (const e of st.exportClause.elements) out.push(e.name.text);
         }
         continue;
      }
      if (!hasExport(st)) continue;
      if (ts.isVariableStatement(st)) {
         for (const d of st.declarationList.declarations) {
            if (ts.isIdentifier(d.name)) out.push(d.name.text);
         }
      } else if (isNamedDeclaration(st) && st.name) {
         out.push(st.name.text);
      }
   }
   return out;
}

/** file → the names other files import from it ("*" for all of them). */
function importedNames(files: string[]): Map<string, Set<string>> {
   const used = new Map<string, Set<string>>();
   const mark = (target: string | undefined, name: string) => {
      if (!target) return;
      let s = used.get(target);
      if (!s) used.set(target, (s = new Set()));
      s.add(name);
   };
   for (const file of files) {
      const sf = parse(file);
      const namespaces = new Map<string, string | undefined>();
      const visit = (n: ts.Node): void => {
         if (
            (ts.isImportDeclaration(n) || ts.isExportDeclaration(n)) &&
            n.moduleSpecifier &&
            ts.isStringLiteral(n.moduleSpecifier)
         ) {
            const target = resolveModule(file, n.moduleSpecifier.text);
            if (ts.isImportDeclaration(n)) {
               const clause = n.importClause;
               if (clause?.name) mark(target, "default");
               const b = clause?.namedBindings;
               if (b && ts.isNamespaceImport(b)) {
                  namespaces.set(b.name.text, target);
               }
               if (b && ts.isNamedImports(b)) {
                  for (const e of b.elements)
                     mark(target, (e.propertyName ?? e.name).text);
               }
            } else if (n.exportClause && ts.isNamedExports(n.exportClause)) {
               for (const e of n.exportClause.elements)
                  mark(target, (e.propertyName ?? e.name).text);
            } else {
               mark(target, "*");
            }
         }
         if (
            ts.isCallExpression(n) &&
            (n.expression.kind === ts.SyntaxKind.ImportKeyword ||
               (ts.isIdentifier(n.expression) &&
                  n.expression.text === "require")) &&
            n.arguments[0] &&
            ts.isStringLiteral(n.arguments[0])
         ) {
            mark(resolveModule(file, n.arguments[0].text), "*");
         }
         if (
            ts.isImportTypeNode(n) &&
            ts.isLiteralTypeNode(n.argument) &&
            ts.isStringLiteral(n.argument.literal)
         ) {
            const target = resolveModule(file, n.argument.literal.text);
            mark(
               target,
               n.qualifier && ts.isIdentifier(n.qualifier)
                  ? n.qualifier.text
                  : "*",
            );
         }
         ts.forEachChild(n, visit);
      };
      visit(sf);
      if (namespaces.size === 0) continue;
      const readNamespace = (n: ts.Node): void => {
         if (
            ts.isIdentifier(n) &&
            namespaces.has(n.text) &&
            !ts.isNamespaceImport(n.parent)
         ) {
            const target = namespaces.get(n.text);
            if (
               ts.isPropertyAccessExpression(n.parent) &&
               n.parent.expression === n
            ) {
               mark(target, n.parent.name.text);
            } else if (ts.isQualifiedName(n.parent) && n.parent.left === n) {
               mark(target, n.parent.right.text);
            } else {
               mark(target, "*");
            }
         }
         ts.forEachChild(n, readNamespace);
      };
      readNamespace(sf);
   }
   return used;
}

/**
 * Whether code in `sf` outside the declaration of `name` refers to it. Not a
 * reference: a declaration's own name, an export clause, a property name, or
 * a use inside the declaration itself. A local that shadows the name still
 * counts: the check reads names, not symbols.
 */
function usedInOwnFile(sf: ts.SourceFile, name: string): boolean {
   const declarations = sf.statements.filter(
      (st) =>
         hasExport(st) &&
         (ts.isVariableStatement(st)
            ? st.declarationList.declarations.some(
                 (d) => ts.isIdentifier(d.name) && d.name.text === name,
              )
            : isNamedDeclaration(st) && st.name?.text === name),
   );
   const notAReference = (n: ts.Identifier): boolean => {
      const p = n.parent;
      return (
         ts.isExportSpecifier(p) ||
         (ts.isPropertyAccessExpression(p) && p.name === n) ||
         (ts.isQualifiedName(p) && p.right === n) ||
         ((ts.isPropertyAssignment(p) ||
            ts.isPropertySignature(p) ||
            ts.isPropertyDeclaration(p) ||
            ts.isMethodDeclaration(p) ||
            ts.isMethodSignature(p)) &&
            p.name === n)
      );
   };
   let found = false;
   const visit = (n: ts.Node): void => {
      if (found || declarations.includes(n as ts.Statement)) return;
      if (ts.isIdentifier(n) && n.text === name && !notAReference(n)) {
         found = true;
         return;
      }
      ts.forEachChild(n, visit);
   };
   visit(sf);
   return found;
}

/** Test code: a spec, a test helper, a fixture, or a test or bench suite. */
function isTestCode(f: string): boolean {
   const rel = path.relative(REPO_DIR, f).split(path.sep).join("/");
   return (
      /\.(spec|test)\.[cm]?[jt]sx?$/.test(rel) ||
      /(^|\/)(test_helpers|__fixtures__|tests|e2e|hammer|k6-tests|\.bench)\//.test(
         rel,
      )
   );
}

/**
 * A production importer: any code that is not test code, in this package (its
 * source, its build and its scripts) or in another one.
 */
const isProductionImporter = (f: string) => !isTestCode(f);

export interface ExportUse {
   /** "<path under src/>#<name>". */
   key: string;
   file: string;
   name: string;
   /** Some file other than its own imports it. */
   imported: boolean;
   /** Code that is not test code imports it (see isTestCode). */
   importedByProduction: boolean;
   usedInOwnFile: boolean;
}

/** Every export of the server's source, with who uses it. */
export function exportUses(): ExportUse[] {
   const importers = importingFiles();
   const production = importedNames(importers.filter(isProductionImporter));
   const tests = importedNames(importers.filter(isTestCode));
   const has = (m: Map<string, Set<string>>, file: string, name: string) =>
      !!(m.get(file)?.has("*") || m.get(file)?.has(name));
   const out: ExportUse[] = [];
   for (const file of exportingFiles()) {
      const sf = parse(file);
      for (const name of new Set(exportedNames(sf))) {
         const byProduction = has(production, file, name);
         out.push({
            key: `${srcRel(file)}#${name}`,
            file,
            name,
            imported: byProduction || has(tests, file, name),
            importedByProduction: byProduction,
            usedInOwnFile: usedInOwnFile(sf, name),
         });
      }
   }
   return out;
}
