// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Q6: `API.util.wrapResult` is not total over the rows a driver can return.
 *
 * A. A record key the result schema declares but a row omits reads as
 *    `undefined` and throws ("Cannot convert undefined to number") instead of
 *    reading as null. Snowflake returns such rows: OBJECT_CONSTRUCT drops a
 *    NULL-valued key.
 * B. A value that does not fit its declared type throws an untyped error
 *    (here a `RangeError`) with no code and no field path.
 * C. Text in a number column that does not read as a number is no error:
 *    it becomes `NaN` (null in JSON), and empty text becomes 0.
 *
 * Malloy issues: malloydata/malloy#3249 (A) and malloydata/malloy#3327 (B).
 * When A fails, delete what
 * `result_records.ts fitRowsToSchema` fills;
 * when B fails, delete the message and stack-frame matching in
 * `query_execution.ts isValueConversionFailure` for the error's code;
 * when C fails (malloydata/publisher#3576), delete `result_records.ts
 * refuseText`.
 */

import { API, SingleConnectionRuntime } from "@malloydata/malloy";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, describe, expect, it } from "bun:test";

const conn = new DuckDBConnection("duckdb", ":memory:");
afterAll(() => conn.close());

const materializer = new SingleConnectionRuntime({ connection: conn })
   .loadModel(`
source: s is duckdb.sql("""
  select {'a': 1, 'b': NULL::INTEGER} as rec
""")
`);

function thrown(
   wrap: () => unknown,
): { name: string; message: string; code: unknown } | undefined {
   try {
      wrap();
      return undefined;
   } catch (e) {
      const error = e as Error & { code?: unknown };
      return {
         name: error.constructor.name,
         message: error.message,
         code: error.code,
      };
   }
}

describe("Q6: wrapping a result", () => {
   it("A. throws on a declared record key the row omits", async () => {
      const result = await materializer
         .loadQuery("run: s -> { select: rec }")
         .run();
      const row = result.data.rawData[0] as { rec: Record<string, unknown> };
      delete row.rec.b;
      expect(thrown(() => API.util.wrapResult(result))).toEqual({
         name: "Error",
         message: "Cannot convert undefined to number: undefined",
         code: undefined,
      });
   });

   it("B. throws an untyped error with no code on a value that does not fit", async () => {
      const result = await materializer
         .loadQuery("run: s -> { select: d is @2024-01-01 }")
         .run();
      (result.data.rawData[0] as Record<string, unknown>).d = "not a date";
      expect(thrown(() => API.util.wrapResult(result))).toEqual({
         name: "RangeError",
         message: "Invalid Date",
         code: undefined,
      });
   });

   it("C. makes a number of text that is none", async () => {
      const result = await materializer
         .loadQuery("run: s -> { select: x is 1, y is 2 }")
         .run();
      Object.assign(result.data.rawData[0], { x: "x0", y: "" });
      expect(API.util.wrapResult(result).data).toMatchObject({
         array_value: [
            { record_value: [{ number_value: NaN }, { number_value: 0 }] },
         ],
      });
   });
});
