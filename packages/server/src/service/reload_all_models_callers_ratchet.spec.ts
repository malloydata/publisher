// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `Package.reloadAllModels` recompiles a package's files in place, without the
 * load gates, so it may install only the text those gates passed
 * (package_rebind_gated.spec.ts). This spec pins both halves:
 *
 * - its only callers outside specs are the paths that move a manifest over a
 *   loaded package: a bind, a run's commit, a store rebind or clear, a
 *   simulated bind, and a version a host takes over. An author's edit is
 *   served by a load (a reload of the package), never through here; a new
 *   caller is a decision, made by adding it below.
 * - the method checks what it read (`readsGatedText`) before it installs
 *   anything (`this.models = `), with no install on the way.
 *
 * It reads the non-test sources with the TypeScript parser.
 */

import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import * as ts from "typescript";

const SRC = path.resolve(__dirname, "..");

/** Each caller, as `file:enclosing method`, and how many calls it makes. */
const CALLERS: Record<string, number> = {
   "service/environment.ts:simulateAndBind": 1,
   "service/environment.ts:bindStoreEntries": 1,
   "service/environment.ts:bindLocalStoreOrLive": 1,
   "service/environment.ts:markVersionHostOwned": 1,
   "service/environment.ts:reloadAllModelsForPackage": 2,
   "service/environment.ts:loadRunManifest": 1,
   "service/environment.ts:rebindPackageFromStore": 1,
   "service/environment.ts:bindManifestUncounted": 1,
   "service/environment.ts:restoreDatabaseTier": 1,
};

function sources(dir: string): string[] {
   return fs.readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) return sources(full);
      return entry.name.endsWith(".ts") &&
         !entry.name.endsWith(".spec.ts") &&
         !entry.name.endsWith(".d.ts")
         ? [full]
         : [];
   });
}

function parse(file: string): ts.SourceFile {
   return ts.createSourceFile(
      file,
      fs.readFileSync(file, "utf8"),
      ts.ScriptTarget.Latest,
      true,
   );
}

function enclosingMethod(node: ts.Node): string {
   for (let at: ts.Node | undefined = node; at; at = at.parent) {
      if (
         (ts.isMethodDeclaration(at) || ts.isFunctionDeclaration(at)) &&
         at.name
      ) {
         return at.name.getText();
      }
   }
   return "<top level>";
}

describe("Package.reloadAllModels", () => {
   it("is called only by the paths that move a manifest over a loaded package", () => {
      const found: Record<string, number> = {};
      for (const file of sources(SRC)) {
         if (file.includes(`${path.sep}test_helpers${path.sep}`)) continue;
         const visit = (node: ts.Node): void => {
            if (
               ts.isCallExpression(node) &&
               ts.isPropertyAccessExpression(node.expression) &&
               node.expression.name.text === "reloadAllModels"
            ) {
               const key = `${path.relative(SRC, file).split(path.sep).join("/")}:${enclosingMethod(node)}`;
               found[key] = (found[key] ?? 0) + 1;
            }
            ts.forEachChild(node, visit);
         };
         visit(parse(file));
      }
      expect(found).toEqual(CALLERS);
   });

   it("checks what it read against what the load gates passed before it installs a model", () => {
      const file = parse(path.join(SRC, "service/package.ts"));
      let body: ts.Block | undefined;
      const find = (node: ts.Node): void => {
         if (
            ts.isMethodDeclaration(node) &&
            // reloadAllModels runs this under its deadline.
            node.name.getText() === "reloadAllModelsBounded"
         ) {
            body = node.body;
         }
         ts.forEachChild(node, find);
      };
      find(file);
      expect(body).toBeDefined();
      const text = body!.getText();
      const check = text.indexOf("this.readsGatedText(outcome)");
      const install = text.indexOf("this.models = ");
      expect(check).toBeGreaterThan(-1);
      expect(install).toBeGreaterThan(check);
      // The worker's outcome is the only thing installed, and it is read
      // once, before the check.
      expect(text.indexOf("getPackageLoadPool().loadPackage(")).toBeLessThan(
         check,
      );
      expect(text.indexOf("getPackageLoadPool().loadPackage(", check)).toBe(-1);
   });
});
