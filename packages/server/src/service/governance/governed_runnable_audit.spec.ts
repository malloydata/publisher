// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `CallerRunnable` and `BuildRunnable` are type brands, so the compiler
 * cannot stop a file from minting or unwrapping one: this spec does (rule
 * K-1, docs/materialization-architecture.md, "Policy over data").
 *
 * - Only `QueryGovernor.authorizeAndBindRunnable` (which holds the explicit
 *   bypass branch too) calls `mintCallerRunnable`, and only
 *   `QueryGovernor.govern` calls that.
 * - Only `QueryGovernor.decideBuild` (behind `governBuild`) and
 *   `declaredBuild` (`build_statement.ts`) call `mintBuildRunnable`.
 * - Only `query_execution.ts` and the governor unwrap a CallerRunnable;
 *   only `build_statement.ts` unwraps a BuildRunnable.
 * - `governBuild` is called only by `ModelServing.compileStoredRoute`.
 * - No production file casts to either brand.
 *
 * A new minter or unwrapper is a new way to run a query nobody governed;
 * adding one means changing this spec on purpose.
 */
import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";

/** Source text with LF line endings, whatever the checkout (Windows uses CRLF). */
function readSource(file: string): string {
   return fs.readFileSync(file, "utf8").replace(/\r\n/g, "\n");
}

const SRC = path.resolve(__dirname, "..", "..");
const MODULE = path.join("service", "governance", "governed_runnable.ts");
const GOVERNOR = path.join("service", "governance", "query_governor.ts");

function sourceFiles(dir: string): string[] {
   return fs.readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) return sourceFiles(full);
      return full.endsWith(".ts") && !full.endsWith(".spec.ts") ? [full] : [];
   });
}

const production = () =>
   sourceFiles(SRC)
      .map((file) => path.relative(SRC, file))
      .filter((file) => !file.startsWith("test_helpers"))
      .map((file) => ({
         file,
         text: readSource(path.join(SRC, file)),
      }));

/** The body of `QueryGovernor.authorizeAndBindRunnable`, up to its closing brace. */
function authorizeAndBindBody(text: string): { start: number; end: number } {
   const start = text.indexOf("   private async authorizeAndBindRunnable(");
   expect(start).toBeGreaterThan(-1);
   const end = text.indexOf("\n   }\n", start);
   expect(end).toBeGreaterThan(start);
   return { start, end };
}

describe("CallerRunnable minting", () => {
   it("only the QueryGovernor calls mintCallerRunnable", () => {
      const callers = production()
         .filter(
            ({ file, text }) =>
               file !== MODULE && text.includes("mintCallerRunnable("),
         )
         .map(({ file }) => file);
      expect(callers).toEqual([GOVERNOR]);
   });

   it("every mint in the governor is inside authorizeAndBindRunnable", () => {
      const text = readSource(path.join(SRC, GOVERNOR));
      const { start, end } = authorizeAndBindBody(text);
      const sites: number[] = [];
      for (
         let i = text.indexOf("mintCallerRunnable(");
         i !== -1;
         i = text.indexOf("mintCallerRunnable(", i + 1)
      ) {
         sites.push(i);
      }
      // The bypass branch and the one non-bypass exit (`bound`).
      expect(sites).toHaveLength(2);
      for (const site of sites) {
         expect(site > start && site < end).toBe(true);
      }
   });

   it("authorizeAndBindRunnable is private and called only by govern()", () => {
      const text = readSource(path.join(SRC, GOVERNOR));
      expect(text).not.toContain("public async authorizeAndBindRunnable(");
      const govern = text.indexOf("   public async govern(");
      expect(govern).toBeGreaterThan(-1);
      const governEnd = text.indexOf("\n   }\n", govern);
      const calls: number[] = [];
      for (
         let i = text.indexOf("this.authorizeAndBindRunnable(");
         i !== -1;
         i = text.indexOf("this.authorizeAndBindRunnable(", i + 1)
      ) {
         calls.push(i);
      }
      expect(calls).toHaveLength(1);
      expect(calls[0] > govern && calls[0] < governEnd).toBe(true);
      // Nothing outside the governor reaches the bind.
      const outside = production()
         .filter(
            ({ file, text }) =>
               file !== GOVERNOR && text.includes(".authorizeAndBindRunnable("),
         )
         .map(({ file }) => file);
      expect(outside).toEqual([]);
   });

   it("no production file casts to CallerRunnable or BuildRunnable", () => {
      const casts = production()
         .filter(
            ({ file, text }) =>
               file !== MODULE &&
               /as\s+(?:unknown\s+as\s+)?(?:CallerRunnable|BuildRunnable)\b/.test(
                  text,
               ),
         )
         .map(({ file }) => file);
      expect(casts).toEqual([]);
   });

   it("only the SQL modules and the governor unwrap a brand", () => {
      const callersOf = (fn: string) =>
         production()
            .filter(
               ({ file, text }) => file !== MODULE && text.includes(`${fn}(`),
            )
            .map(({ file }) => file)
            .sort();
      expect(callersOf("callerMaterializer")).toEqual(
         [GOVERNOR, path.join("service", "query_execution.ts")].sort(),
      );
      expect(callersOf("buildSourceOf")).toEqual([
         path.join("service", "build_statement.ts"),
      ]);
   });
});

describe("BuildRunnable minting", () => {
   it("only decideBuild and declaredBuild call mintBuildRunnable", () => {
      const callers = production()
         .filter(
            ({ file, text }) =>
               file !== MODULE && text.includes("mintBuildRunnable("),
         )
         .map(({ file }) => file)
         .sort();
      expect(callers).toEqual(
         [GOVERNOR, path.join("service", "build_statement.ts")].sort(),
      );
      const governor = readSource(path.join(SRC, GOVERNOR));
      const decide = governor.indexOf("   private async decideBuild(");
      expect(decide).toBeGreaterThan(-1);
      const decideEnd = governor.indexOf("\n   }\n", decide);
      const mints = [...governor.matchAll(/mintBuildRunnable\(/g)].map(
         (m) => m.index!,
      );
      // The import names it without a call; the one call is in decideBuild.
      expect(mints.filter((i) => i > decide && i < decideEnd)).toHaveLength(1);
      expect(mints.filter((i) => i < decide || i > decideEnd)).toHaveLength(0);
      expect(governor.match(/this\.decideBuild\(/g)).toHaveLength(1);
   });

   it("only compileStoredRoute calls governBuild", () => {
      const callers = production()
         .filter(
            ({ file, text }) =>
               file !== MODULE && text.includes(".governBuild("),
         )
         .map(({ file }) => file);
      expect(callers).toEqual([path.join("service", "model_serving.ts")]);
      const serving = readSource(path.join(SRC, "service", "model_serving.ts"));
      const route = serving.indexOf("   async compileStoredRoute(");
      const routeEnd = serving.indexOf("\n   }\n", route);
      const call = serving.indexOf(".governBuild(");
      expect(call > route && call < routeEnd).toBe(true);
   });

   it("prepareAndRun accepts only a CallerRunnable", () => {
      const text = fs.readFileSync(
         path.join(SRC, "service", "query_execution.ts"),
         "utf8",
      );
      expect(text).toMatch(
         /export async function prepareAndRun\(\s*(?:\/\*\*[^]*?\*\/\s*)?runnable: CallerRunnable,/,
      );
   });
});
