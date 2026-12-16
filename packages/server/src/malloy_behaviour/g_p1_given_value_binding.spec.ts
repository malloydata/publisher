// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * G-P1: Malloy's given binder checks a supplied value against the declared
 * type before anything compiles. A wrong scalar or array shape is refused
 * with `runtime-given-bad-value`, an unknown name with `runtime-given-unknown`
 * and a suggestion.
 *
 * Malloy issue: none needed; the binder is the reference. What Publisher
 * lacks is a public `Model.bindGivens` to call it outside a query.
 * When Malloy exposes one, Publisher's own given-value checks outside a query
 * (`authorize_lock.ts`, `discovery_lock.ts` `termAdmits`, discovery's
 * `String()` coercion, `checkDeclaredInputs`) can be deleted for it. This pins
 * the binder's verdicts, read through the public `run({ givens })`.
 */

import { SingleConnectionRuntime } from "@malloydata/malloy";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, describe, expect, it } from "bun:test";

const conn = new DuckDBConnection("duckdb", ":memory:");
afterAll(() => conn.close());

const materializer = new SingleConnectionRuntime({ connection: conn })
   .loadModel(`##! experimental.givens
given:
  G :: string is "x"
  GS :: string[] is ["x"]
source: s is duckdb.sql("select 'x' as c") extend { where: c = $G }
`);

function run(givens: Record<string, unknown>) {
   return materializer
      .loadQuery("run: s -> { group_by: c }")
      .run({ givens: givens as never });
}

/** The binder's problems for a refused value; any other outcome fails. */
async function refusal(givens: Record<string, unknown>): Promise<string[]> {
   const error = await run(givens).then(
      () => {
         throw new Error(`givens ${JSON.stringify(givens)} were accepted`);
      },
      (e: unknown) => e,
   );
   const problems = (
      error as { problems?: { code: string; message: string }[] }
   ).problems;
   if (!problems?.length) throw error;
   return problems.map((p) => `${p.code}: ${p.message}`);
}

describe("G-P1: binding a given value", () => {
   it("refuses a value of the wrong type or shape", async () => {
      expect(await refusal({ G: 5 })).toEqual([
         "runtime-given-bad-value: givens.G: expected string, got number",
      ]);
      expect(await refusal({ G: ["admin"] })).toEqual([
         "runtime-given-bad-value: givens.G: expected string, got array",
      ]);
      expect(await refusal({ GS: "admin" })).toEqual([
         "runtime-given-bad-value: givens.GS: expected array, got string",
      ]);
      expect(await refusal({ GS: [1] })).toEqual([
         "runtime-given-bad-value: givens.GS[0]: expected string, got number",
      ]);
   });

   it("refuses an unknown name with a suggestion", async () => {
      expect(await refusal({ Gx: "a" })).toEqual([
         "runtime-given-unknown: givens: unknown given 'Gx' (did you mean 'G'?). Model surfaces [G, GS]",
      ]);
   });

   it("accepts a well-typed value", async () => {
      const result = await run({ G: "x", GS: ["y"] });
      expect(result.data.toObject()).toEqual([{ c: "x" }]);
   });
});
