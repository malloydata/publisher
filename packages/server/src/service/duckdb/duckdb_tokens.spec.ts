// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { BadRequestError } from "../../errors";
import { assertOperatorRunsParse, tokenizeDuckDBSQL } from "./duckdb_tokens";
import { assertSingleSelect, countStatements } from "./single_select";

const passes = (sql: string) => {
   try {
      assertOperatorRunsParse(sql);
      return true;
   } catch (error) {
      expect(error).toBeInstanceOf(BadRequestError);
      return false;
   }
};

describe("tokenizeDuckDBSQL", () => {
   it("says where each token lies", () => {
      const sql = `SELECT e'\\x41', $t$ b $t$ /* c */, "d""e"-1 -- f\n+'g''h'`;
      expect(
         tokenizeDuckDBSQL(sql).map(({ start, end }) => sql.slice(start, end)),
      ).toEqual([
         "SELECT",
         "e'\\x41'",
         ",",
         "$t$ b $t$",
         "/* c */",
         ",",
         '"d""e"',
         "-",
         "1",
         "-- f",
         "+",
         "'g''h'",
      ]);
   });
});

describe("assertOperatorRunsParse", () => {
   it("refuses more than 100 operators or comments with nothing between them", () => {
      for (const unit of ["+-", "-+", "+", "@+", "/**/", "/*", "/*a*/"]) {
         const run = (count: number) =>
            unit.repeat(
               Math.ceil(count / (/^\/\*/.test(unit) ? 1 : unit.length)),
            );
         expect(passes(`SELECT 1${run(100)}1`), `100 of ${unit}`).toBe(true);
         expect(passes(`SELECT 1${run(102)}1`), `102 of ${unit}`).toBe(
            unit === "/*a*/",
         );
      }
      expect(passes(`SELECT 1 /* ${"/*".repeat(101)}`)).toBe(false);
      expect(passes(`SELECT 'it''s' ${"+-".repeat(51)}1`)).toBe(false);
      expect(passes(`SELECT 1 -- a\n${"+-".repeat(51)}1`)).toBe(false);
   });

   it("counts a string's text where DuckDB may end the string elsewhere", () => {
      const run = `${"+-".repeat(51)}1`;
      const nbsp = String.fromCharCode(0xa0);
      for (const sql of [
         `SELECT E'a'\n'\\''${run}`,
         `SELECT e'a' \t-- b\r\n -- c\n '\\''${run}`,
         `SELECT E'a'${nbsp}\n'\\''${run}`,
         `SELECT E''\n'\\''${run}`,
         `SELECT $${nbsp}$$${run}`,
      ]) {
         expect(passes(sql), JSON.stringify(sql.slice(0, 40))).toBe(false);
      }
      for (const sql of [
         `SELECT E'a\\n', '${run}'`,
         `SELECT E'a',\n'${run}'`,
         `SELECT E'a' '${run}'`,
         `SELECT E'a' /* b\n */ '${run}'`,
         `SELECT 'a'\n'${run}'`,
         `SELECT '$5', '${run}'`,
         `SELECT $1, '${run}'`,
      ]) {
         expect(passes(sql), JSON.stringify(sql.slice(0, 40))).toBe(true);
      }
   });

   it("leaves strings, quoted names, banners and separated operators alone", () => {
      const long = "+-/*".repeat(500);
      for (const sql of [
         `SELECT '${long}'`,
         `SELECT E'\\'${long}'`,
         `SELECT $a$${long}$a$`,
         `SELECT 1 AS "${long}"`,
         `SELECT 1 -- ${long}\n`,
         `/${"*".repeat(500)}/ SELECT 1`,
         `/${"*".repeat(500)}\n * a\n ${"*".repeat(500)}/ SELECT 1`,
         `/* ${"=".repeat(500)} */ SELECT 1`,
         `${"-".repeat(500)}\nSELECT 1`,
         `SELECT ${"- ".repeat(500)}1`,
         `SELECT ${"(".repeat(500)}1${")".repeat(500)}`,
         `SELECT 1 ${"/* a */ ".repeat(500)}`,
         "SELECT j->>'a', j#>>'{a}', a @> b, a <=> b, s !~~* 'x', s ~* '^a', 2**3, a//b",
      ]) {
         expect(passes(sql), sql.slice(0, 60)).toBe(true);
      }
   });

   it("is linear in the text", () => {
      const start = performance.now();
      for (const unit of ["+-", "/*", "/**/", " +", `${"+".repeat(100)} `]) {
         passes(`SELECT 1${unit.repeat(Math.ceil(500_000 / unit.length))}`);
      }
      // An E'…' string and a run in a string, so that every part of the check runs.
      const before = `SELECT E'a', '${"+-".repeat(60)}' `;
      for (const unit of [
         "-- '",
         "--'\n",
         "'\n",
         "\n",
         "E'a'--b\n",
         "$",
         "$a",
         "'",
         "/*",
      ]) {
         passes(`${before}\n${unit.repeat(500_000 / unit.length)}`);
         passes(`${before}' ${unit.repeat(500_000 / unit.length)}`);
      }
      expect(performance.now() - start).toBeLessThan(5_000);
   });

   it("comes before DuckDB's parser, as a 400 that says what to change", async () => {
      const sql = `SELECT 1${"+-".repeat(51)}1`;
      for (const run of [
         () =>
            assertSingleSelect("duckdb", sql, "locked-down DuckDB connection"),
         () => countStatements(sql),
      ]) {
         await expect(run()).rejects.toThrow(
            /^The SQL has more than 100 operator characters or comments in a row with nothing between them\. Put a space between them/,
         );
      }
   });
});
