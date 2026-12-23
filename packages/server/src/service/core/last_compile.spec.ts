// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   ConnectionAuthError,
   DatabaseBusyError,
   ModelCompilationError,
   ServiceUnavailableError,
   UnconfiguredConnectionError,
   VersionFilesMissingError,
} from "../../errors";
import {
   failedCompile,
   failedCompileOf,
   findingLines,
   holdsFailedRead,
   lastCompileField,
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
         failedCompileOf(new ModelCompilationError({ message: "'x' is bad" }))
            ?.error,
      ).toBe("'x' is bad");
   });

   it("lists no other connection of the environment", () => {
      const { message } = new UnconfiguredConnectionError("nope", {
         known: ["finance_db", "hr_db"],
      });
      const failed = failedCompileOf(
         compileError("failed-to-fetch-table-schema", message),
      );
      expect(failed?.error).toBe('No connection named "nope" found in config');
   });

   it("is not kept for an error that is not the package's", () => {
      for (const error of [
         new ConnectionAuthError("login failed for bob"),
         new VersionFilesMissingError("gone"),
         new DatabaseBusyError("wh", "canceling statement"),
         new ServiceUnavailableError("busy"),
         new Error("socket hang up"),
      ]) {
         expect(failedCompileOf(error)).toBeUndefined();
      }
   });

   // As each driver words it, under the code Malloy gives a failed read.
   for (const words of [
      'Error fetching schema for public.t: password authentication failed for user "u"',
      "Error fetching schema for public.t: getaddrinfo ENOTFOUND db.invalid",
      'Error fetching schema for public.t: role "u" does not exist',
      'Error fetching schema for public.t: database "d" does not exist',
      "Error fetching schema for public.t: permission denied for schema public",
      "Error fetching schema for d.t: Access denied for user 'u'@'10.0.0.1' (using password: YES)",
      "Error fetching schema for table dbo.t: Login failed for user 'u'.",
      "Incorrect username or password was specified.",
      "JWT token is invalid.",
      "invalid_grant: Bad Request",
      "SQL compilation error: Object 'T' does not exist or not authorized.",
      "The operation was aborted.",
      "Query exceeded the timeout",
      'Failed to attach database pgx: IO Error: Unable to connect to Postgres at "host=h": FATAL: password authentication failed for user "u"',
      "IO Error: Could not establish connection error for HTTP HEAD to 'https://h/x.parquet'",
   ]) {
      it(`is not kept for a read that failed with: ${words}`, () => {
         for (const error of [
            compileError("failed-to-fetch-table-schema", words),
            compileError("invalid-sql-source", `Invalid SQL, ${words}`),
         ]) {
            expect(failedCompileOf(error)).toBeUndefined();
         }
      });
   }

   for (const words of [
      "Catalog Error: Table with name zzz does not exist!",
      'IO Error: No files found that match the pattern "data/zzz.csv"',
      'Binder Error: Referenced column "zz" not found in FROM clause!',
      'relation "public.t" does not exist',
      'syntax error at or near "selec"',
      "Not found: Table p:d.t was not found in location US",
      "SQL compilation error: error line 1 at position 7 invalid identifier 'ZZ'",
      "'duckdb' is a locked-down DuckDB connection: raw SQL on it runs only as a single SELECT, and it is not a SELECT.",
   ]) {
      it(`is kept for a read that failed with: ${words}`, () => {
         const error = compileError("invalid-sql-source", words);
         expect(failedCompileOf(error)?.error).toContain(words);
         expect(holdsFailedRead(error.problems)).toBe(true);
      });
   }

   it("is not kept when one of several reads says nothing of the package", () => {
      expect(
         failedCompileOf(
            new ModelCompilationError({
               message: "two problems",
               problems: [
                  { code: "field-not-found", message: "'x' is not defined" },
                  { code: "invalid-sql-source", message: "socket hang up" },
               ],
            } as never),
         ),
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
