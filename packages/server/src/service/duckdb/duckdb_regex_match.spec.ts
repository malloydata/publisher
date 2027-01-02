// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which `~` in DuckDB SQL is the regular expression match, and that the
 * DuckDB this repository runs agrees: the operators that changed in DuckDB 2,
 * and the ones that did not.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import "../connections/connection";
import {
   duckDBRegexMatches,
   regexMatchRefusal,
   regexRefusalAdvice,
   regexRewrites,
} from "./duckdb_regex_match";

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
      // As in 1.5.5; 2.0's own defaults answer the opposite.
      ["'abc' ~ 'b'", false, ["~"]],
      ["'abc' !~ 'b'", true, ["!~"]],
      ["'abc'~'b'", false, ["~"]],
      // New in 2.0, and the option applies to them too.
      ["'ABC' ~* 'b'", false, ["~*"]],
      ["'ABC' !~* 'b'", true, ["!~*"]],
      ["'abc' NOT ~ 'b'", true, ["NOT ~"]],
      ["'ABC' NOT /* c */ ~* 'b'", true, ["NOT ~*"]],
      // The same in both.
      ["'abc' SIMILAR TO 'b'", false, []],
      ["'abc' SIMILAR TO 'a.c'", true, []],
      ["'abc' NOT SIMILAR TO 'b'", true, []],
      ["'abc' ~~ 'b'", false, []],
      ["'abc' ~~ '%b%'", true, []],
      ["'abc' !~~ 'b'", true, []],
      ["'ABC' ~~* '%b%'", true, []],
      ["'ABC' !~~* '%b%'", false, []],
      ["'abc' NOT ~~ 'b'", true, []],
      ["NOT ~5 = 3", true, []],
      ["5 NOT IN (~5)", true, []],
      ["'abc' ~~~ '*b*'", true, []],
      ["~5", -6, []],
      ["5 & ~3", 4, []],
      ["regexp_matches('abc', 'b')", true, []],
      ["regexp_full_match('abc', 'b')", false, []],
      // No such operator in either.
      [`'abc' "~" ANY (['b'])`, "error", []],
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
   it("is read in time that grows with the text's length", () => {
      const sql = `SELECT ${"(".repeat(30_000)}x${") ~ 'a'".repeat(30_000)}`;
      const started = performance.now();
      expect(duckDBRegexMatches(sql)).toHaveLength(30_000);
      expect(performance.now() - started).toBeLessThan(2_000);
   });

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
            expect((await connection.runSQL(sql)).rows).toEqual([{ v: false }]);
            expect(operatorsIn(sql)).toEqual(["~"]);
         }
         expect(
            connection.runSQL(`SELECT ${word} ~ 'b' ${from}`),
         ).rejects.toThrow();
         // `1 NOT ~5` is the match, negated.
         expect(operatorsIn(`SELECT 1 ${word} ~5`)).toEqual(
            word === "not" ? ["NOT ~"] : [],
         );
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
         expect((await connection.runSQL(sql)).rows).toEqual([{ v: false }]);
         expect(operatorsIn(sql)).toEqual(["~"]);
      }
   });

   // Under the option, as 1.5.5 answers but for "* ~" and "* SIMILAR TO",
   // which took every column with an x in its name there.
   it.each([
      ["* ~ 'x'", "* ~", ["x"]],
      ["t.* ~ 'x'", "* ~", ["x"]],
      ["(*) ~ 'x'", "* ~", ["x"]],
      ["DISTINCT * /* c */ ~ 'x'", "* ~", ["x"]],
      ["1 AS o, * ~ 'x'", "* ~", ["o", "x"]],
      ["* SIMILAR TO 'x'", "* SIMILAR TO", ["x"]],
      ["* !~ 'x'", "* !~", ["n", "xa"]],
      ["* NOT ~ 'x'", "* !~", ["n", "xa"]],
      ["* EXCLUDE (n) ~ 'x'", "* EXCLUDE ~", ["x"]],
      ["* EXCLUDE n ~ 'x'", "* EXCLUDE ~", ["x"]],
      ["t.* EXCLUDE (n) !~ 'x'", "* EXCLUDE !~", ["xa"]],
   ] as const)(
      "when it picks columns: %s",
      async (picks, operator, columns) => {
         const sql = `SELECT ${picks} FROM (SELECT 1 AS n, 2 AS x, 3 AS xa) t`;
         expect(operatorsIn(sql)).toEqual([operator]);
         const { rows } = await connection.runSQL(sql);
         expect(Object.keys(rows[0])).toEqual([...columns]);
      },
   );

   it("whose rewrites pick the columns of 1.5.5, whatever the option", async () => {
      const from = "FROM (SELECT 1 AS n, 2 AS x, 3 AS xa) t";
      for (const [operator, part, whole] of [
         ["* ~", ["x", "xa"], ["x"]],
         ["* SIMILAR TO", ["x", "xa"], ["x"]],
         ["* !~", ["n"], ["n", "xa"]],
         ["* EXCLUDE ~", ["x", "xa"], ["x"]],
      ] as const) {
         const rewrites = regexRewrites(operator);
         for (const semantics of ["full", "partial"]) {
            await connection.runRawSQL(
               `SET regex_match_operator_semantics='${semantics}'`,
            );
            const picked = async (columns: string) =>
               Object.keys(
                  (await connection.runSQL(`SELECT ${columns} ${from}`))
                     .rows[0],
               );
            expect(await picked(rewrites.part)).toEqual([...part]);
            expect(await picked(rewrites.whole)).toEqual([...whole]);
         }
      }
      await connection.runRawSQL("RESET regex_match_operator_semantics");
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

describe("a connection that refuses the match", () => {
   const refusal = (sql: string): string | undefined => {
      try {
         regexMatchRefusal("md")(sql);
         return undefined;
      } catch (error) {
         return (error as Error).message;
      }
   };

   it("gives what to write back from its own refusal, and from no other text", () => {
      expect(regexRefusalAdvice(refusal("SELECT a ~ 'b' FROM t")!)).toBe(
         "Write `regexp_full_match(text, pattern)` for that, or `regexp_matches(text, pattern)` to match any part",
      );
      expect(regexRefusalAdvice(refusal("SELECT a !~* 'b' FROM t")!)).toBe(
         "Write `NOT regexp_full_match(text, pattern, 'i')` for that, or `NOT regexp_matches(text, pattern, 'i')` to match any part",
      );
      expect(regexRefusalAdvice("Parser Error: syntax error")).toBeUndefined();
   });

   it("refuses it in SQL a function runs from a string", async () => {
      for (const sql of [
         "FROM query('SELECT ''abc'' ~ ''b'' AS v')",
         "FROM main.\"query\" /* c */ ($$SELECT 'abc' NOT ~ 'b' AS v$$)",
         "FROM query(E'SELECT \\'abc\\' \\x7e \\'b\\' AS v')",
         "FROM query('FROM query(''SELECT ''''abc'''' ~ ''''b'''' AS v'')')",
         "FROM json_execute_serialized_sql(json_serialize_sql('SELECT ''abc'' ~ ''b'' AS v'))",
         "FROM query('SELECT ''abc'' ' || '~ ''b'' AS v')",
         "FROM query('SELECT ''abc'' ' || chr(126) || ' ''b'' AS v')",
      ]) {
         // DuckDB runs each one.
         expect((await connection.runSQL(sql)).rows).toHaveLength(1);
         expect(refusal(sql)).toContain("Connection 'md' refuses");
      }
   });

   it("runs other SQL from one plain string, and names called query", () => {
      for (const sql of [
         "FROM query('SELECT regexp_matches(''a~b'', ''b'')')",
         "SELECT query, 'query(1) ~ 2' FROM t",
         "SELECT json_extract(j, '$.a') FROM query_table('t')",
      ]) {
         expect(refusal(sql)).toBeUndefined();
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
