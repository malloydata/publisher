// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The server's production sources as one type-checked TypeScript program,
 * built once per test process: what the architecture specs that decide by
 * type (rule K-1's `sql_generation_sites.spec.ts` and
 * `governed_runnable_audit.spec.ts`) read. Production files only: no spec,
 * nothing under `test_helpers/`.
 */

import * as fs from "fs";
import * as path from "path";
import * as ts from "typescript";

const SERVER = path.resolve(__dirname, "..", "..");
export const SRC = path.join(SERVER, "src");

/** `file` relative to src, with forward slashes. */
export const srcRel = (file: string): string =>
   path.relative(SRC, file).split(path.sep).join("/");

function productionFiles(dir: string): string[] {
   return fs.readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) {
         return entry.name === "node_modules" ? [] : productionFiles(full);
      }
      return /\.ts$/.test(full) && !/\.spec\.ts$/.test(full) ? [full] : [];
   });
}

export interface ServerProgram {
   program: ts.Program;
   checker: ts.TypeChecker;
   /** Every production source file, test helpers left out. */
   files: ts.SourceFile[];
}

let built: ServerProgram | undefined;

/** The program, built on first use. */
export function serverProgram(): ServerProgram {
   if (built) return built;
   const config = ts.readConfigFile(
      path.join(SERVER, "tsconfig.json"),
      ts.sys.readFile,
   );
   const parsed = ts.parseJsonConfigFileContent(config.config, ts.sys, SERVER);
   const roots = productionFiles(SRC).filter(
      (f) => !srcRel(f).startsWith("test_helpers/"),
   );
   const program = ts.createProgram(roots, {
      ...parsed.options,
      noEmit: true,
   });
   built = {
      program,
      checker: program.getTypeChecker(),
      files: roots
         .map((f) => program.getSourceFile(f))
         .filter((sf): sf is ts.SourceFile => sf !== undefined),
   };
   return built;
}

/**
 * A program over one probe module at `file` (under src, so its imports
 * resolve), whose text is `text`: what a spec checks its own scan with.
 */
export function probeProgram(
   file: string,
   text: string,
): { checker: ts.TypeChecker; sourceFile: ts.SourceFile } {
   const options = serverProgram().program.getCompilerOptions();
   const host = ts.createCompilerHost(options);
   const getSourceFile = host.getSourceFile.bind(host);
   const fileExists = host.fileExists.bind(host);
   const readFile = host.readFile.bind(host);
   // TypeScript hands the host its own spelling of a path (forward slashes
   // on Windows too), so the probe is matched by the file it resolves to.
   const probe = path.resolve(file);
   const isProbe = (f: string) => path.resolve(f) === probe;
   host.fileExists = (f) => isProbe(f) || fileExists(f);
   host.readFile = (f) => (isProbe(f) ? text : readFile(f));
   host.getSourceFile = (f, version, onError, create) =>
      isProbe(f)
         ? ts.createSourceFile(f, text, version, true)
         : getSourceFile(f, version, onError, create);
   const program = ts.createProgram([file], options, host);
   const sourceFile = program.getSourceFile(file);
   if (!sourceFile) throw new Error(`the probe ${file} is not in its program`);
   return { checker: program.getTypeChecker(), sourceFile };
}

/** `symbol`, through any import alias, to what it names. */
export function resolved(
   checker: ts.TypeChecker,
   symbol: ts.Symbol | undefined,
): ts.Symbol | undefined {
   if (!symbol) return undefined;
   return symbol.flags & ts.SymbolFlags.Alias
      ? checker.getAliasedSymbol(symbol)
      : symbol;
}

/**
 * The module each import, re-export or dynamic `import()` in `sf` names,
 * resolved to a file under src (a `.js` or `.ts` specifier, or none), with
 * the names it binds (`*` for a namespace, a bare or dynamic import).
 */
export function importsOf(
   sf: ts.SourceFile,
): { file: string; names: string[] }[] {
   const out: { file: string; names: string[] }[] = [];
   const resolve = (spec: string): string | undefined => {
      if (!spec.startsWith(".")) return undefined;
      const base = path
         .resolve(path.dirname(sf.fileName), spec)
         .replace(/\.(js|ts)$/, "");
      for (const candidate of [`${base}.ts`, path.join(base, "index.ts")]) {
         if (fs.existsSync(candidate)) return candidate;
      }
      return undefined;
   };
   const visit = (node: ts.Node): void => {
      if (
         (ts.isImportDeclaration(node) || ts.isExportDeclaration(node)) &&
         node.moduleSpecifier &&
         ts.isStringLiteral(node.moduleSpecifier)
      ) {
         const file = resolve(node.moduleSpecifier.text);
         if (file) {
            const names: string[] = [];
            if (ts.isImportDeclaration(node)) {
               const clause = node.importClause;
               if (clause?.name) names.push("default");
               const bindings = clause?.namedBindings;
               if (bindings && ts.isNamedImports(bindings)) {
                  for (const el of bindings.elements) {
                     names.push((el.propertyName ?? el.name).text);
                  }
               } else if (bindings || !clause) {
                  names.push("*");
               }
            } else if (
               node.exportClause &&
               ts.isNamedExports(node.exportClause)
            ) {
               for (const el of node.exportClause.elements) {
                  names.push((el.propertyName ?? el.name).text);
               }
            } else {
               names.push("*");
            }
            out.push({ file, names });
         }
      }
      if (
         ts.isCallExpression(node) &&
         node.expression.kind === ts.SyntaxKind.ImportKeyword &&
         node.arguments[0] &&
         ts.isStringLiteralLike(node.arguments[0])
      ) {
         const file = resolve(node.arguments[0].text);
         if (file) out.push({ file, names: ["*"] });
      }
      ts.forEachChild(node, visit);
   };
   visit(sf);
   return out;
}
