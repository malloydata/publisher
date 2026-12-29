// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Names the part of a version's load that each sampled stack belongs to.
import { readFileSync } from "fs";

/** The module each line of a bundle came from: the bundler leaves a comment before each one. */
export function modules(bundle: string): (line: number) => string {
   const starts: [number, string][] = [];
   readFileSync(bundle, "utf8")
      .split("\n")
      .forEach((l, i) => {
         const m =
            /^\/\/ ((?:\.\.\/|src\/|node_modules\/)\S+\.(?:[cm]?[jt]s|json))$/.exec(
               l,
            );
         if (m) starts.push([i + 1, m[1]!]);
      });
   return (line) => {
      let lo = 0;
      let hi = starts.length;
      while (lo < hi) {
         const mid = (lo + hi) >> 1;
         if (starts[mid]![0] <= line) lo = mid + 1;
         else hi = mid;
      }
      return starts[lo - 1]?.[1] ?? "";
   };
}

export const PARTS = [
   "1 read, hash, types",
   "2 compile: parse",
   "2 compile: translate",
   "2 compile: files imported again",
   "3 derived data",
   "4 access rules",
   "5 build plan",
   "6 save",
   "7 main thread",
   "9 served forms",
   "other",
] as const;
export type Part = (typeof PARTS)[number];

/** Tried in turn on each frame, from the outermost: the first of the server's own steps names the part. */
const STEPS: [Part, RegExp, RegExp][] = [
   ["9 served forms", /served_copy|served_form/, /./],
   [
      "6 save",
      /./,
      /^(packSave|unpackSave|encodeGraph|decodeGraph|saveModel|readSave)/,
   ],
   ["6 save", /package\/compiled\//, /./],
   [
      "2 compile: files imported again",
      /./,
      /^(getCachedModelDef|setCachedModelDef)$/,
   ],
   ["4 access rules", /service\/governance\/|authorize|access_filter/, /./],
   ["5 build plan", /service\/materialization\/|service\/address\//, /./],
   [
      "5 build plan",
      /./,
      /^(finishWorkerBuildPlan|collectPlanParts|.*[Bb]uildPlan.*)$/,
   ],
   [
      "3 derived data",
      /service\/(entities|reports|model|core\/annotations|freshness)\//,
      /./,
   ],
   [
      "3 derived data",
      /./,
      /^(prepareForMainThread|digestRenderTagResults|planEntitiesForMainThread|modelInfoOf|workerIndexReach)$/,
   ],
   [
      "3 derived data",
      /malloy-render|malloy-tag|malloydata\/(render|malloy-interfaces)/,
      /./,
   ],
   [
      "1 read, hash, types",
      /service\/package\/(load\/(job_files|job_readings|check_reads|served_content_sha|schema_cache)|inputs|contract)|service\/(skills|inputs)\//,
      /./,
   ],
   [
      "1 read, hash, types",
      /./,
      /^(listPackageFiles|readPackageMetadata|fileTextDigests|servedContentSha|captureContract|checkReadsOf|compileOrder|readPackageURL|confinedPackagePath|listPackageTree)$/,
   ],
];
const PARSE =
   /antlr|lib\/Malloy(Lexer|Parser)|malloy-parser|run-malloy-parser|lang\/parse/i;

export function partOf(
   stack: string,
   thread: string,
   moduleOf: (line: number) => string,
): Part {
   if (/^(compileServedCopy|runServedCopyJob)\|/m.test(stack))
      return "9 served forms";
   if (thread === "main") return "7 main thread";
   const frames = stack.split("\n").map((f) => {
      const [name = "", url = "", line = "0"] = f.split("|");
      return {
         name,
         module: /package_load_worker|server\.mjs/.test(url)
            ? moduleOf(Number(line))
            : url,
      };
   });
   for (const f of [...frames].reverse())
      for (const [part, inModule, named] of STEPS)
         if (f.module && inModule.test(f.module) && named.test(f.name))
            return part;
   if (frames.some((f) => PARSE.test(f.module))) return "2 compile: parse";
   if (
      frames.some(
         (f) => /malloy/.test(f.module) && !/malloy-publisher/.test(f.module),
      )
   )
      return "2 compile: translate";
   if (
      frames.some((f) =>
         /^(readFile|open|stat|readdir|realpath|digest|update|createHash)/.test(
            f.name,
         ),
      )
   )
      return "1 read, hash, types";
   return "other";
}
