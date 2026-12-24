// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which `~` in DuckDB SQL is the regular expression match, and that the
 * DuckDB this repository runs agrees: the operators that changed in DuckDB 2,
 * and the ones that did not.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { duckDBRegexMatches } from "./duckdb_regex_match";

let connection: DuckDBConnection;
beforeAll(() => {
   connection = new DuckDBConnection("duckdb");
});
afterAll(() => connection.close());

/** What DuckDB answers for the expression, or `error`. */
async function answer(expression: string): Promise<unknown> {
   try {
      const { rows } = await connection.runSQL(`SELECT ${expression} AS v`);
      return rows[0].v;
   } catch {
      return "error";
   }
}

const operatorsIn = (sql: string) =>
   duckDBRegexMatches(sql).map((match) => match.operator);

describe("the operators DuckDB 2 changed", () => {
   for (const [expression, value, found] of [
      // Changed with no error: 1.5.5 answers false, true and false.
      ["'abc' ~ 'b'", true, ["~"]],
      ["'abc' !~ 'b'", false, ["!~"]],
      ["'abc'~'b'", true, ["~"]],
      // New in 2.0: 1.5.5 has neither, so nothing relies on an old meaning.
      ["'ABC' ~* 'b'", true, []],
      ["'ABC' !~* 'b'", false, []],
      // The same in both.
      ["'abc' SIMILAR TO 'b'", false, []],
      ["'abc' SIMILAR TO 'a.c'", true, []],
      ["'abc' NOT SIMILAR TO 'b'", true, []],
      ["'abc' ~~ 'b'", false, []],
      ["'abc' ~~ '%b%'", true, []],
      ["'abc' !~~ 'b'", true, []],
      ["'ABC' ~~* '%b%'", true, []],
      ["'ABC' !~~* '%b%'", false, []],
      ["'abc' ~~~ '*b*'", true, []],
      ["~5", -6, []],
      ["5 & ~3", 4, []],
      ["regexp_matches('abc', 'b')", true, []],
      ["regexp_full_match('abc', 'b')", false, []],
      // No such operator in either.
      ["5 @~ 3", "error", []],
      ["5 &~ 3", "error", []],
      ["'a' ~= 'a'", "error", []],
   ] as const) {
      it(expression, async () => {
         expect(await answer(expression)).toBe(value);
         expect(operatorsIn(`SELECT ${expression}`)).toEqual([...found]);
      });
   }
});

describe("a ~ that is the match", () => {
   for (const sql of [
      "SELECT x ~ 'b' FROM (SELECT 'abc' AS x)",
      "SELECT x.y ~ 'b' FROM (SELECT {'y': 'abc'} AS x)",
      "SELECT x[1] ~ 'b' FROM (SELECT ['abc'] AS x)",
      "SELECT {'y': 'abc'}.y ~ 'b'",
      "SELECT ('abc') ~ ('b')",
      "SELECT \"select\" ~ 'b' FROM (SELECT 'abc' AS \"select\")",
      "SELECT x::VARCHAR ~ 'b' FROM (SELECT 'abc' AS x)",
      "SELECT CASE WHEN true THEN 'abc' END ~ 'b'",
      "SELECT NOT 'abc' ~ 'z'",
      "SELECT $$abc$$ ~ $$b$$",
      "SELECT E'abc' ~ 'b'",
      "SELECT 'abc' /* ~ */ ~ -- !~\n 'b'",
      "SELECT COLUMNS(*) ~ 'b' FROM (SELECT 'abc' AS a)",
      "SELECT list_filter(['abc'], lambda x: x ~ 'b')",
   ]) {
      it(sql, async () => {
         expect(operatorsIn(sql)).toEqual(["~"]);
         await connection.runSQL(sql);
      });
   }

   // DuckDB takes any of these as a column after a dot, and the prefix's list
   // holds only words it does not take as a column on their own.
   for (const word of [
      ...["all", "and", "by", "case", "distinct", "else", "for", "from"],
      ...["glob", "having", "ilike", "in", "like", "limit", "not", "offset"],
      ...["on", "or", "qualify", "returning", "select", "then", "to", "when"],
      "where",
   ]) {
      it(`after a column called ${word}`, async () => {
         const from = `FROM (SELECT 'abc' AS "${word}") t`;
         for (const dotted of [`t.${word}`, `t . /* c */ ${word}`]) {
            const sql = `SELECT ${dotted} ~ 'b' AS v ${from}`;
            expect((await connection.runSQL(sql)).rows).toEqual([{ v: true }]);
            expect(operatorsIn(sql)).toEqual(["~"]);
         }
         expect(
            connection.runSQL(`SELECT ${word} ~ 'b' ${from}`),
         ).rejects.toThrow();
         expect(operatorsIn(`SELECT 1 ${word} ~5`)).toEqual([]);
      });
   }

   it("after a bare column that is a keyword elsewhere", async () => {
      for (const word of [
         "between",
         "if",
         "rows",
         "range",
         "escape",
         "values",
      ]) {
         const sql = `SELECT ${word} ~ 'b' AS v FROM (SELECT 'abc' AS "${word}")`;
         expect((await connection.runSQL(sql)).rows).toEqual([{ v: true }]);
         expect(operatorsIn(sql)).toEqual(["~"]);
      }
   });

   it("when it picks columns after an EXCLUDE, the whole name in 1.5.5", async () => {
      const sql =
         "SELECT * EXCLUDE (n) ~ 'x' FROM (SELECT 1 AS n, 2 AS x, 3 AS xa)";
      // 1.5.5 answers x alone.
      expect((await connection.runSQL(sql)).rows).toEqual([{ x: 2, xa: 3 }]);
      expect(operatorsIn(sql)).toEqual(["~"]);
   });

   it("is found in each place, at its offset", () => {
      const sql = "SELECT a ~ 'x', ~b, c !~ 'y ~ z' -- d ~ e";
      expect(duckDBRegexMatches(sql)).toEqual([
         { operator: "~", start: sql.indexOf("~") },
         { operator: "!~", start: sql.indexOf("!~") },
      ]);
   });

   it("is found after a parameter and a number", () => {
      for (const sql of [
         "SELECT ? ~ 'b'",
         "SELECT $1 ~ 'b'",
         "SELECT 12 ~ 'b'",
      ]) {
         expect(operatorsIn(sql)).toEqual(["~"]);
      }
   });
});

describe("a ~ that is not the match", () => {
   for (const sql of [
      "SELECT 'a ~ b', 'it''s ~', E'\\' ~ ', $$ a ~ b $$, $t$ ~ $t$",
      'SELECT "a ~ b" FROM (SELECT 1 AS "a ~ b")',
      "SELECT 1 -- a ~ b\n",
      "SELECT 1 /* a ~ b /* c ~ d */ e ~ f */",
      // The prefix, after everything an expression can follow.
      "SELECT ~5",
      // The columns a pattern names, any part of the name in 1.5.5 too.
      "SELECT * ~ 'a' FROM (SELECT 1 AS a, 2 AS xa)",
      "SELECT t.* ~ 'a' FROM (SELECT 1 AS a, 2 AS xa) t",
      "SELECT DISTINCT ~5",
      "SELECT ALL ~5",
      "SELECT (~5), [~5], {'a': ~5}, abs(~5), 1 + ~5, 5 * ~3, ~ ~5",
      "SELECT CASE ~5 WHEN ~5 THEN ~5 ELSE ~6 END",
      "SELECT 'a' GLOB CAST(~5 AS VARCHAR), 5 IN (~5), 5 = ~3, NOT ~5 = 3",
      "SELECT a FROM (SELECT 1 AS a) WHERE ~a < 0 AND ~a < 1 OR ~a < 2",
      "SELECT a FROM (SELECT 1 AS a) GROUP BY ~a, a HAVING ~a < 0 ORDER BY ~a",
      "SELECT a FROM (SELECT 1 AS a) QUALIFY ~a < row_number() OVER ()",
      "SELECT a.x FROM (SELECT 1 AS x) a JOIN (SELECT 1 AS x) b ON ~a.x = ~b.x",
   ]) {
      it(sql, async () => {
         expect(operatorsIn(sql)).toEqual([]);
         await connection.runSQL(sql);
      });
   }
});
