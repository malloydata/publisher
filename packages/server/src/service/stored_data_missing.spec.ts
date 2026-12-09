// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { BadRequestError, StoredDataMissingError } from "../errors";
import { mapRunError } from "./query_execution";

/**
 * A data file deleted under a stored table or an extract is the table's
 * fault, never the query's: 503 STORED_DATA_MISSING, not the generic 400.
 * The integration form is
 * tests/integration/extracts/managed_database_deleted.integration.spec.ts.
 */
describe("a missing data file under a query's read", () => {
   const missing = new Error(
      'IO Error: Cannot open file "/data/lake/extracts/t/ducklake-1.parquet": No such file or directory',
   );
   const map = (readsStoredData: boolean) => {
      try {
         mapRunError(missing, {
            packageName: "p",
            modelPath: "m.malloy",
            failurePrefix: "Query execution failed",
            subject: "orders",
            readsStoredData,
            passThrough: [],
            logFailure: () => undefined,
         });
      } catch (error) {
         return error;
      }
   };

   it("is StoredDataMissingError when the query read a stored table or an extract", () => {
      const error = map(true);
      expect(error).toBeInstanceOf(StoredDataMissingError);
      expect((error as StoredDataMissingError).callerMessage).toBe(
         `A data file of the stored table source "orders" reads is missing from its database's storage, so it cannot answer. The query and the model are fine; the table answers once it is rebuilt.`,
      );
   });

   it("stays the query's 400 when it read none: a path the query names itself", () => {
      expect(map(false)).toBeInstanceOf(BadRequestError);
   });
});
