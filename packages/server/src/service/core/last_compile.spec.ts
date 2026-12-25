// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   ConnectionAuthError,
   ConnectionSecretUnreadableError,
   DatabaseBusyError,
   ModelCompilationError,
   ServiceUnavailableError,
   UnconfiguredConnectionError,
   VersionFilesMissingError,
} from "../../errors";
import {
   compileFailureOf,
   failedCompile,
   findingLines,
   holdsFailedRead,
   lastCompileField,
   lastReadFailureField,
   MAX_COMPILE_ERROR_LENGTH,
} from "./last_compile";

const compileError = (code: string, message: string) =>
   new ModelCompilationError({
      message,
      problems: [{ code, message }],
   } as never);

describe("a failed compile's stored text", () => {
   it("is what the request that failed was answered", () => {
      expect(
         compileFailureOf(new ModelCompilationError({ message: "'x' is bad" })),
      ).toMatchObject({ result: "failed", error: "'x' is bad" });
   });

   it("is not kept for an error that says nothing of the package or its database", () => {
      for (const error of [
         new VersionFilesMissingError("gone"),
         new ServiceUnavailableError("busy"),
         new Error("socket hang up"),
      ]) {
         expect(compileFailureOf(error)).toBeUndefined();
      }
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

describe("a compile that could not read the database", () => {
   it("is told by Malloy's code, whatever the message says", () => {
      for (const code of [
         "failed-to-fetch-table-schema",
         "failed-to-fetch-sql-source-schema",
         "invalid-connection-for-table-source",
         "invalid-connection-for-sql-source",
         "invalid-sql-source",
      ]) {
         const error = compileError(code, "'x' is not defined");
         expect(holdsFailedRead(error.problems)).toBe(true);
         expect(compileFailureOf(error)).toEqual({
            result: "unread",
            finishedAt: expect.any(Date),
         });
      }
      expect(
         compileFailureOf(
            compileError("field-not-found", "password authentication failed"),
         )?.result,
      ).toBe("failed");
   });

   it("is told by the error's class when the load stopped at the read", () => {
      for (const error of [
         new ConnectionAuthError("login failed for bob"),
         new ConnectionSecretUnreadableError("warehouse", "password"),
         new DatabaseBusyError("wh", "canceling statement"),
         new UnconfiguredConnectionError("nope", { known: [] }),
      ]) {
         expect(compileFailureOf(error)?.result).toBe("unread");
      }
   });

   it("is unread though the same error holds a mistake, and not for a warning", () => {
      const both = (severity: string) =>
         new ModelCompilationError({
            message: "two problems",
            problems: [
               { code: "field-not-found", message: "'x' is not defined" },
               { code: "invalid-sql-source", message: "no", severity },
            ],
         } as never);
      expect(compileFailureOf(both("error"))?.result).toBe("unread");
      expect(compileFailureOf(both("warn"))?.result).toBe("failed");
   });

   it("is answered in fixed words, with a code and its time", () => {
      expect(lastReadFailureField(new Date(0))).toEqual({
         code: "compile-read-failed",
         message: expect.stringContaining("says nothing about the package"),
         finishedAt: "1970-01-01T00:00:00.000Z",
      });
   });
});
