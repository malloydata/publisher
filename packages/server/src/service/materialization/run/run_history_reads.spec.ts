// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The whole run history of a package is read without a limit in one place,
// readRunHistory, which keeps it in memory per slot. Every other
// `.listMaterializations(` call in the server names a `limit`, or is one of
// the pass-throughs of the list route's own options.
import { describe, expect, it } from "bun:test";
import { readdirSync, readFileSync, statSync } from "node:fs";
import path from "node:path";

const SRC = path.resolve(import.meta.dir, "../../..");

/** Files that may call it with no limit, and why. */
const ALLOWED = new Map<string, string>([
   ["service/materialization/run/run_history.ts", "the one fold"],
   [
      "controller/materialization.controller.ts",
      "passes the list route's options through",
   ],
]);

function sourceFiles(dir: string): string[] {
   return readdirSync(dir).flatMap((name) => {
      const full = path.join(dir, name);
      if (statSync(full).isDirectory()) {
         return name === "node_modules" ? [] : sourceFiles(full);
      }
      return /\.tsx?$/.test(name) && !/\.(spec|test)\.tsx?$/.test(name)
         ? [full]
         : [];
   });
}

/** The text of each `.listMaterializations(` call in `source`, to its closing paren. */
export function listMaterializationsCalls(source: string): string[] {
   const calls: string[] = [];
   const open = /\.listMaterializations\(/g;
   for (let m = open.exec(source); m; m = open.exec(source)) {
      let depth = 1;
      let i = open.lastIndex;
      for (; i < source.length && depth > 0; i++) {
         if (source[i] === "(") depth++;
         else if (source[i] === ")") depth--;
      }
      calls.push(source.slice(m.index, i));
   }
   return calls;
}

/** The calls in `source` that name no `limit`. */
export function unboundedCalls(source: string): string[] {
   return listMaterializationsCalls(source).filter((c) => !/\blimit\b/.test(c));
}

describe("reads of a package's run history", () => {
   it("go through readRunHistory, never an unbounded listMaterializations", () => {
      const offenders: string[] = [];
      for (const file of sourceFiles(SRC)) {
         const rel = path.relative(SRC, file).split(path.sep).join("/");
         if (ALLOWED.has(rel)) continue;
         for (const call of unboundedCalls(readFileSync(file, "utf8"))) {
            offenders.push(`${rel}: ${call.replace(/\s+/g, " ")}`);
         }
      }
      expect(offenders).toEqual([]);
   });

   it("catches an unbounded call planted outside the fold", () => {
      const planted = `
         const runs = await this.repository.listMaterializations(
            environmentId,
            packageName,
         );
         const page = await repo.listMaterializations(e, p, { limit: 50 });
         const own = await repo.listMaterializations(e, p, { version: v });
      `;
      expect(unboundedCalls(planted)).toHaveLength(2);
      expect(unboundedCalls(planted)[0]).toContain("environmentId");
   });
});
