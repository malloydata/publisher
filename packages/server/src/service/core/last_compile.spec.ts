// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   ConnectionAuthError,
   ModelCompilationError,
   UnconfiguredConnectionError,
} from "../../errors";
import {
   failedCompile,
   failedCompileOf,
   findingLines,
   lastCompileField,
   MAX_COMPILE_ERROR_LENGTH,
} from "./last_compile";

describe("a failed compile's stored text", () => {
   it("is what the request that failed was answered", () => {
      const error = new UnconfiguredConnectionError("nope", {
         known: ["finance_db"],
      });
      expect(failedCompileOf(error)?.error).toBe(error.callerMessage);
      expect(
         failedCompileOf(new ModelCompilationError({ message: "'x' is bad" }))
            ?.error,
      ).toBe("'x' is bad");
   });

   it("is not kept for a refused login", () => {
      expect(
         failedCompileOf(new ConnectionAuthError("login failed for bob")),
      ).toBeUndefined();
   });

   it("is cut to a fixed length, and keeps the codes of what was cut", () => {
      const line = "x".repeat(MAX_COMPILE_ERROR_LENGTH);
      const compile = failedCompile(`A. [first]\n${line}\nB. [second]`);
      expect(compile.error.length).toBeLessThan(MAX_COMPILE_ERROR_LENGTH + 100);
      expect(lastCompileField(compile).error?.codes).toEqual([
         "first",
         "second",
      ]);
      const short = "y".repeat(MAX_COMPILE_ERROR_LENGTH);
      expect(failedCompile(short).error).toBe(short);
   });

   it("says once that files were refused, by code", () => {
      const lines = findingLines([
         { code: "load-model-refused" },
         { code: "load-model-refused" },
         { code: "load-import-refused" },
      ]).split("\n");
      expect(lines).toHaveLength(2);
      expect(lines[0]).toEndWith(" [load-model-refused]");
      expect(lines[1]).toEndWith(" [load-import-refused]");
   });
});
