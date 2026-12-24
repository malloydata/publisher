// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { BadRequestError, internalErrorToHttpError } from "../../errors";
import { mapRunError } from "./query_execution";

/**
 * A DuckDB INTERNAL or FATAL error the instance survived is never marked a
 * killer (duckdb_hard_close.spec.ts, "duckdb_fatal_survived"), so it reaches
 * the generic 400. Its text can quote a value or a server path the caller
 * never wrote: the 400 carries fixed words in its place (#2379). Any other
 * class keeps the text that tells the caller what to fix.
 */
describe("a query's 400 for a DuckDB error", () => {
   const answer = (error: Error) => {
      try {
         mapRunError(error, {
            packageName: "p",
            modelPath: "m.malloy",
            failurePrefix: "Query execution failed",
            passThrough: [],
            logFailure: () => undefined,
         });
      } catch (thrown) {
         return thrown;
      }
      throw new Error("mapRunError returned");
   };
   const VALUE = "alice@example.com";
   const PATH = "/srv/publisher/data/orders.parquet";

   it.each([
      [
         "INTERNAL",
         `INTERNAL Error: Attempted to compare '${VALUE}' in ${PATH}`,
      ],
      ["FATAL", `FATAL Error: Failed to read ${PATH} near '${VALUE}'`],
      [
         "INTERNAL",
         `Malloy query failed: INTERNAL Error: Attempted to compare '${VALUE}'\nStack trace: ${PATH}`,
      ],
   ])(
      "withholds a survived %s error's text, at the top or wrapped",
      (type, message) => {
         const thrown = answer(new Error(message));
         expect(thrown).toBeInstanceOf(BadRequestError);
         const { status, json } = internalErrorToHttpError(thrown as Error);
         expect(status).toBe(400);
         const body = JSON.stringify(json);
         expect(body).not.toContain(VALUE);
         expect(body).not.toContain(PATH);
         expect((thrown as Error).message).toStartWith(
            `Query execution failed: ${type} Error: `,
         );
         expect((thrown as Error).message).toContain("text is withheld");
      },
   );

   it("withholds a fatal cause under an error of another class", () => {
      const thrown = answer(
         new Error("query failed", {
            cause: new Error(`INTERNAL Error: '${VALUE}'`),
         }),
      ) as Error;
      expect(thrown).toBeInstanceOf(BadRequestError);
      expect(thrown.message).toStartWith(
         "Query execution failed: INTERNAL Error: ",
      );
   });

   it.each([
      'Catalog Error: Table with name "ordrs" does not exist!\nDid you mean "orders"?',
      'Binder Error: Referenced column "totl" not found in FROM clause!',
      'Parser Error: syntax error at or near "FROM"',
      "FATAL Error: Failed: database has been invalidated because of a previous fatal error. The database must be restarted prior to being used again.",
   ])("keeps the text of any other error: %s", (message) => {
      const thrown = answer(new Error(message)) as Error;
      expect(thrown).toBeInstanceOf(BadRequestError);
      expect(thrown.message).toBe(`Query execution failed: ${message}`);
   });
});
