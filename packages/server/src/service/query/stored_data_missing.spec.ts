// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it, spyOn } from "bun:test";
import { logger } from "../../logger";
import {
   BadRequestError,
   internalErrorToHttpError,
   StoredDataMissingError,
} from "../../errors";
import { mapRunError } from "./query_execution";

/**
 * A data file deleted under a stored table or an extract is the table's
 * fault, never the query's: 409 STORED_DATA_MISSING, not the generic 400.
 * The integration form is
 * tests/integration/extracts/managed_database_deleted.integration.spec.ts.
 */
describe("a missing data file under a query's read", () => {
   const map = (error: Error, readsStoredData: boolean) => {
      try {
         mapRunError(error, {
            packageName: "p",
            modelPath: "m.malloy",
            failurePrefix: "Query execution failed",
            subject: "orders",
            readsStoredData,
            passThrough: [],
            logFailure: () => undefined,
         });
      } catch (thrown) {
         return thrown;
      }
   };
   const MISSING = [
      'IO Error: Cannot open file "/data/lake/extracts/t/ducklake-1.parquet": No such file or directory',
      "HTTP Error: HTTP GET error on 's3://lake/extracts/t/ducklake-1.parquet' (HTTP 404 Not Found)",
      "HTTP Error: HTTP GET error reading 'gs://lake/extracts/t/ducklake-1.parquet' in region '' (HTTP 404 Not Found)",
      'IO Error: Unable to connect to URL "https://lake.example.com/t/ducklake-1.parquet": 404 (Not Found)',
      "IO Error: AzureBlobStorageFileSystem could not open file 'az://lake/t/ducklake-1.parquet', BlobNotFound",
   ];

   it("is a 409 STORED_DATA_MISSING when the query read a stored table or an extract, on disk or in an object store", () => {
      for (const text of MISSING) {
         const error = map(new Error(text), true);
         expect([text, error]).toEqual([
            text,
            expect.any(StoredDataMissingError),
         ]);
         const answer = internalErrorToHttpError(error as Error, {
            log: false,
         });
         expect([answer.status, answer.json.reason]).toEqual([
            409,
            "STORED_DATA_MISSING",
         ]);
      }
   });

   it("names the source and never the file, in its message, which is what is logged", () => {
      const error = map(new Error(MISSING[0]), true) as StoredDataMissingError;
      expect(error.message).toBe(
         `A data file of the stored table source "orders" reads is missing from its database's storage, so it cannot answer until the table is rebuilt. The query and the model are fine.`,
      );
      expect((error.cause as Error).message).toBe(MISSING[0]);
   });

   it("stays the query's 400 when it read none: a path the query names itself", () => {
      expect(map(new Error(MISSING[0]), false)).toBeInstanceOf(BadRequestError);
   });

   it("is not a 404 that is not an object's: a refused access stays a 403", () => {
      const refused = new Error(
         "HTTP Error: HTTP GET error on 's3://lake/t/ducklake-1.parquet' (HTTP 403 Forbidden)",
      );
      expect(map(refused, true)).not.toBeInstanceOf(StoredDataMissingError);
   });

   it("logs the file's path at debug only, its signed URL's credentials masked", () => {
      const levels = ["error", "warn", "info", "debug"] as const;
      const spies = levels.map((level) => spyOn(logger, level));
      try {
         const signed = new Error(
            "HTTP Error: HTTP GET error on 's3://lake/t/ducklake-1.parquet?X-Amz-Signature=abc123' (HTTP 404 Not Found)",
         );
         map(signed, true);
         const logged = (i: number) =>
            JSON.stringify(spies[i].mock.calls).includes("ducklake-1.parquet");
         expect(levels.map((level, i) => [level, logged(i)])).toEqual([
            ["error", false],
            ["warn", false],
            ["info", false],
            ["debug", true],
         ]);
         expect(JSON.stringify(spies[3].mock.calls)).not.toContain("abc123");
      } finally {
         for (const spy of spies) spy.mockRestore();
      }
   });
});
