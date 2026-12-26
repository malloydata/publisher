// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Code and specs reach a load through a few functions, so that how a package
 * is loaded can change in one place: `packageFromFolder`, `packageToAnswer`
 * and `withModel` (load_package.ts) and, for a spec that needs one model
 * alone, `modelFromFile` (test_helpers/model_from_file.ts). Each file that
 * calls what is behind them is listed here with its calls; a new one goes
 * through the function instead.
 */

import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";

const SERVER = path.resolve(__dirname, "../../..");

/** The files of `calls` that are no spec and no test helper. */
function served(calls: Record<string, number>): Record<string, number> {
   return Object.fromEntries(
      Object.entries(calls).filter(
         ([file]) => !/^tests\/|\/test_helpers\/|\.spec\.ts$/.test(file),
      ),
   );
}

/** Every source file, spec and helper of the server that matches, with its matches. */
function callsOf(pattern: RegExp): Record<string, number> {
   const found: Record<string, number> = {};
   for (const root of ["src", "tests"]) {
      const names = fs.readdirSync(path.join(SERVER, root), {
         recursive: true,
         encoding: "utf8",
      });
      for (const name of names) {
         if (!name.endsWith(".ts") || name.endsWith(".d.ts")) continue;
         const text = fs.readFileSync(path.join(SERVER, root, name), "utf8");
         const calls = text.match(pattern)?.length;
         if (calls) found[[root, ...name.split(path.sep)].join("/")] = calls;
      }
   }
   return found;
}

describe("a load is reached", () => {
   it("from a package's folder through packageFromFolder", () => {
      expect(callsOf(/\bPackage\s*\.create\(/g)).toEqual({
         "src/service/package/load_package.ts": 1,
      });
   });

   it("for one model through modelFromFile, but for the compile of edited text", () => {
      expect(callsOf(/\bModel\s*\.create\(/g)).toEqual({
         "src/service/compile/compile_source.ts": 2,
         "src/test_helpers/model_from_file.ts": 1,
      });
   });

   it("for an answer through packageToAnswer", () => {
      expect(served(callsOf(/(?:nvironment|\benv)\s*\.getPackage\(/g))).toEqual(
         {
            "src/service/package/load_package.ts": 1,
            // A reload, which makes a new copy.
            "src/controller/package.controller.ts": 1,
            "src/controller/watch-mode.controller.ts": 1,
            // Through the module's own port (host.ts).
            "src/service/materialization/run/materialization_service.ts": 3,
            "src/service/materialization/run/reclaimer.ts": 1,
         },
      );
   });

   it("for one of its models through withModel", () => {
      const reads =
         /\b(?:pkg|p|_package|loaded|reloaded)\s*\.(?:getModel|getCompileAuthorizationModel)\(/g;
      expect(served(callsOf(reads))).toEqual({
         "src/service/package/load_package.ts": 1,
         // These keep the model, or its compiled form, after the call.
         "src/retrieval/model/catalog.ts": 1,
         "src/service/compile/compile_source.ts": 2,
         "src/usecases/run_model_query.ts": 1,
      });
   });
});
