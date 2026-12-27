// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `unrecordedAudit()` hands a spec an audit with no record behind it. A route
 * that used it would run a query nobody is owed an access record for, so only
 * specs and their helpers may call it; every route gets its audit from
 * `withAccessRecord`.
 */
import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import * as ts from "typescript";

const SRC = path.resolve(__dirname, "../..");

function sourceFiles(dir: string): string[] {
   return fs.readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) return sourceFiles(full);
      return full.endsWith(".ts") && !full.endsWith(".spec.ts") ? [full] : [];
   });
}

describe("runUnrecorded", () => {
   it("is called only by the value-index build, which no caller asked for", () => {
      const callers = sourceFiles(SRC)
         .map((file) => path.relative(SRC, file))
         .filter(
            (file) =>
               file !==
                  path.join("service", "governance", "access_record.ts") &&
               fs
                  .readFileSync(path.join(SRC, file), "utf8")
                  .includes("runUnrecorded("),
         );
      expect(callers).toEqual([path.join("usecases", "query.ts")]);
   });
});

/**
 * Each call of `previewUnrecorded` in production code, by file and the
 * method or function that makes it: the import is followed, aliases
 * included, and a namespace import's `ns.previewUnrecorded(` too.
 */
function previewCallers(): string[] {
   const out: string[] = [];
   for (const file of sourceFiles(SRC)) {
      const rel = path.relative(SRC, file);
      if (rel === path.join("service", "governance", "access_record.ts"))
         continue;
      const text = fs.readFileSync(file, "utf8");
      if (!text.includes("previewUnrecorded")) continue;
      const sf = ts.createSourceFile(file, text, ts.ScriptTarget.Latest, true);
      const local = new Set<string>();
      const namespaces = new Set<string>();
      for (const stmt of sf.statements) {
         if (!ts.isImportDeclaration(stmt)) continue;
         const bindings = stmt.importClause?.namedBindings;
         if (bindings && ts.isNamedImports(bindings)) {
            for (const el of bindings.elements) {
               if ((el.propertyName ?? el.name).text === "previewUnrecorded") {
                  local.add(el.name.text);
               }
            }
         } else if (bindings && ts.isNamespaceImport(bindings)) {
            namespaces.add(bindings.name.text);
         }
      }
      const owner = (node: ts.Node): string => {
         for (let n: ts.Node | undefined = node.parent; n; n = n.parent) {
            if (
               (ts.isMethodDeclaration(n) || ts.isFunctionDeclaration(n)) &&
               n.name
            ) {
               return n.name.getText(sf);
            }
         }
         return "<module>";
      };
      const visit = (node: ts.Node): void => {
         if (ts.isCallExpression(node)) {
            const callee = node.expression;
            const named =
               (ts.isIdentifier(callee) && local.has(callee.text)) ||
               (ts.isPropertyAccessExpression(callee) &&
                  callee.name.text === "previewUnrecorded" &&
                  ts.isIdentifier(callee.expression) &&
                  namespaces.has(callee.expression.text));
            if (named) out.push(`${rel}#${owner(node)}`);
         }
         ts.forEachChild(node, visit);
      };
      visit(sf);
   }
   return out.sort();
}

describe("previewUnrecorded", () => {
   it("is called only by Model.routedSql, the compile preview, which runs nothing", () => {
      expect(previewCallers()).toEqual([
         `${path.join("service", "package", "model.ts")}#routedSql`,
      ]);
   });
});

describe("unrecordedAudit", () => {
   it("is called by no production file", () => {
      const callers = sourceFiles(SRC)
         .map((file) => path.relative(SRC, file))
         .filter(
            (file) =>
               file !==
                  path.join("service", "governance", "access_record.ts") &&
               !file.startsWith("test_helpers"),
         )
         .filter((file) =>
            fs
               .readFileSync(path.join(SRC, file), "utf8")
               .includes("unrecordedAudit("),
         );
      expect(callers).toEqual([]);
   });
});
