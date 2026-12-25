// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { countStatements, serializeSQL } from "./single_select";

/**
 * DuckDB 2.0.1 parses each of these in milliseconds. DuckDB 1.5.5 took
 * seconds, and a query's time limit does not stop a parse. No check of ours
 * refuses such SQL, so a DuckDB that is slow again must be noticed here.
 */
const LIMIT_MS = 1_000;

const TEXTS = {
   "signs in a row": `SELECT 1${"+-".repeat(1_500)}1`,
   "one sign in a row": `SELECT 1 ${"+".repeat(3_000)} 1`,
   "comments that open": `SELECT 1 ${"/*".repeat(20_000)}`,
   "empty comments": `SELECT 1${"/**/".repeat(20_000)}`,
};

async function expectQuick(
   parse: (sql: string) => Promise<unknown>,
   sql: string,
): Promise<void> {
   await serializeSQL("SELECT 1"); // opens the parser's instance
   const start = performance.now();
   await parse(sql);
   const took = performance.now() - start;
   expect(took, `${parse.name} took ${took} ms`).toBeLessThan(LIMIT_MS);
}

describe("DuckDB's parser on a long run of operators or comments", () => {
   for (const [name, sql] of Object.entries(TEXTS)) {
      it(`is quick on ${name}`, async () => {
         await expectQuick(serializeSQL, sql);
         await expectQuick(countStatements, sql);
      }, 120_000);
   }

   // The signs above are refused at DuckDB's expression depth limit; these are
   // under it and parse to the end. Serialized, they outgrow the parser's memory.
   it("is quick on many shorter runs of signs", async () => {
      const sql = `SELECT ${`1${"+-".repeat(450)}1, `.repeat(20)}1`;
      await expectQuick(countStatements, sql);
      expect(await countStatements(sql)).toBe(1);
   }, 120_000);
});
