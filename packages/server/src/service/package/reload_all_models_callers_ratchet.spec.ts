// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `Package.reloadAllModels` recompiles a package's files in place, without the
 * load gates, so it may install only the text those gates passed
 * (package_rebind_gated.spec.ts). This spec pins both halves:
 *
 * - its only caller outside specs is the binding coordinator, which every
 *   path that moves a manifest over a loaded package goes through (a bind,
 *   a run's commit, a store rebind or clear, a simulated bind, and a
 *   version a host takes over), each under its row of BIND_POLICY. So is
 *   `bindCompiled`'s, outside the copy's own reload. An author's edit is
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

const SRC = path.resolve(__dirname, "../..");

/** Each caller, as `file:enclosing method`, and how many calls it makes. */
const CALLERS: Record<string, number> = {
   "service/environment/binding/binding_coordinator.ts:applyTiers": 1,
   "service/environment/binding/binding_coordinator.ts:goLive": 1,
};

/**
 * Each caller of `bindCompiled` outside the binding lifecycle, the package
 * facade and the copy's own reload: the coordinator, the one writer of a
 * loaded copy's tiers. A site in the environment that moved a tier itself
 * would bypass its row of BIND_POLICY.
 */
const BIND_COMPILED_CALLERS: Record<string, number> = {
   "service/environment/binding/binding_coordinator.ts:applyTiers": 2,
   "service/environment/binding/binding_coordinator.ts:goLive": 1,
   "service/package/package.ts:reloadAllModelsBounded": 3,
   "service/package/package.ts:keepModelsThroughRefusedReload": 1,
   "service/package/package.ts:bindOverGatedModels": 1,
};

/**
 * Each writer of a copy's binding status outside the materialization
 * itself: the coordinator, which writes it with the tiers.
 */
const STATUS_WRITERS: Record<string, Record<string, number>> = {
   markServingLive: {
      "service/environment/binding/binding_coordinator.ts:goLive": 2,
   },
   markStoreBound: {
      "service/environment/binding/binding_coordinator.ts:apply": 1,
   },
   markManifestBound: {
      "service/environment/binding/binding_coordinator.ts:markBound": 1,
   },
   recordManifestBound: {
      "service/environment/binding/binding_coordinator.ts:markBound": 1,
   },
   markManifestBindFailed: {
      "service/environment/binding/binding_coordinator.ts:markBindFailed": 1,
   },
   markManifestSkippedUnderSimulation: {
      "service/environment/binding/binding_coordinator.ts:markSkippedUnderSimulation": 1,
   },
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

/** Each call of a method named `name` outside specs and test helpers, as `file:enclosing method`. */
function callersOf(name: string): Record<string, number> {
   const found: Record<string, number> = {};
   for (const file of sources(SRC)) {
      if (file.includes(`${path.sep}test_helpers${path.sep}`)) continue;
      const visit = (node: ts.Node): void => {
         if (
            ts.isCallExpression(node) &&
            ts.isPropertyAccessExpression(node.expression) &&
            node.expression.name.text === name
         ) {
            const key = `${path.relative(SRC, file).split(path.sep).join("/")}:${enclosingMethod(node)}`;
            found[key] = (found[key] ?? 0) + 1;
         }
         ts.forEachChild(node, visit);
      };
      visit(parse(file));
   }
   return found;
}

describe("Package.reloadAllModels", () => {
   it("is called only by the paths that move a manifest over a loaded package", () => {
      expect(callersOf("reloadAllModels")).toEqual(CALLERS);
   });

   it("shares its tiers' one writer with bindCompiled", () => {
      const found = callersOf("bindCompiled");
      // The lifecycle's own forwarding call, and the facade's.
      delete found[
         "service/materialization/package_materialization.ts:bindCompiled"
      ];
      expect(found).toEqual(BIND_COMPILED_CALLERS);
   });

   it("leaves every binding status to the same writer, which writes it with the tiers", () => {
      for (const [method, expected] of Object.entries(STATUS_WRITERS)) {
         const found = Object.fromEntries(
            Object.entries(callersOf(method)).filter(
               ([key]) => !key.startsWith("service/materialization/"),
            ),
         );
         expect({ method, found }).toEqual({ method, found: expected });
      }
   });

   it("checks what it read against what the load gates passed before it installs a model", () => {
      const file = parse(path.join(SRC, "service/package/package.ts"));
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
