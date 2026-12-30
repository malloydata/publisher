// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Every reader of a package's build plan either reads the one plan, extracts
 * included, or says it skips them (materialization-architecture divergence
 * 1). A call `getBuildPlan({ mechanism: "stored" })` says so at the call;
 * a call `getBuildPlan()` reads the one plan, and is allowed only where it
 * is listed below with why extracts belong in what it reads. Any other form
 * of the call, or an unlisted one-plan read, fails: a new reader decides
 * which plan it means.
 */

import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";

const SRC = path.resolve(__dirname, "../..");

/** The one-plan reads, by file, each with why it reads extracts too. */
const ONE_PLAN_READERS: Record<string, { count: number; why: string }> = {
   "controller/package.controller.ts": {
      count: 1,
      why: "a dry run's buildPlan serves the one plan; GET …/build-plan reads it through the package's getBuildPlanWithExtracts",
   },
   "controller/model.controller.ts": {
      count: 1,
      why: "model info reads facts from the plan /build-plan serves",
   },
   "service/compile/compile_source.ts": {
      count: 1,
      why: "the compile check runs when the package plans any table, an extract included",
   },
   "service/package/package.ts": {
      count: 2,
      why: "the package's own overload forwards to the facade's, and getBuildPlanWithExtracts, for GET …/build-plan, reads it where the extracts were planned",
   },
   "service/materialization/package_materialization.ts": {
      count: 1,
      why: "the served indexes are rendered against the one plan",
   },
   "service/materialization/run/materialization_service.ts": {
      count: 1,
      why: "a standalone run's sourceNames name stored sources and extracts alike",
   },
};

const STORED = /^\(\s*\{\s*mechanism:\s*"stored"\s*\}\s*\)/;
const ONE_PLAN = /^\(\s*\)/;

function sourceFiles(dir: string): string[] {
   return fs.readdirSync(dir, { withFileTypes: true }).flatMap((e) => {
      const full = path.join(dir, e.name);
      if (e.isDirectory()) {
         return e.name === "test_helpers" ? [] : sourceFiles(full);
      }
      return e.name.endsWith(".ts") && !e.name.endsWith(".spec.ts")
         ? [full]
         : [];
   });
}

/** Each `.getBuildPlan(` call in `text`, as the text after the name. */
function callsIn(text: string): string[] {
   const calls: string[] = [];
   const re = /\.getBuildPlan(?=\s*\()/g;
   for (let m = re.exec(text); m; m = re.exec(text)) {
      calls.push(text.slice(m.index + m[0].length).trimStart());
   }
   return calls;
}

describe("every build-plan reader says which plan it reads", () => {
   const found: Record<string, number> = {};
   const unexplained: string[] = [];
   for (const file of sourceFiles(SRC)) {
      const rel = path.relative(SRC, file).split(path.sep).join("/");
      for (const call of callsIn(fs.readFileSync(file, "utf8"))) {
         if (STORED.test(call)) continue;
         if (ONE_PLAN.test(call)) {
            found[rel] = (found[rel] ?? 0) + 1;
            continue;
         }
         unexplained.push(`${rel}: getBuildPlan${call.slice(0, 40)}`);
      }
   }

   it("passes no argument but the explicit stored skip", () => {
      expect(unexplained).toEqual([]);
   });

   it("reads the one plan only where listed, with why", () => {
      expect(found).toEqual(
         Object.fromEntries(
            Object.entries(ONE_PLAN_READERS).map(([f, r]) => [f, r.count]),
         ),
      );
   });
});
