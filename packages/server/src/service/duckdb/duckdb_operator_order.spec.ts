// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which operators side by side DuckDB 2 groups otherwise than DuckDB 1.5.
 * How 1.5.5 groups each is written here from its own parse tree; how DuckDB
 * 2 does is read from the DuckDB this repository runs.
 */

import { DuckDBInstance, type DuckDBConnection } from "@duckdb/node-api";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { DUCKDB_1_5_SQL_OPTIONS } from "../../config";
import { isOperatorPair } from "./duckdb_operator_order";
import { duckDBOldForms } from "./duckdb_old_sql_forms";

let instance: DuckDBInstance;
let session: DuckDBConnection;
beforeAll(async () => {
   instance = await DuckDBInstance.create(":memory:", {
      ...DUCKDB_1_5_SQL_OPTIONS,
   });
   session = await instance.connect();
});
afterAll(() => {
   session.closeSync();
   instance.closeSync();
});

/** The expression as DuckDB groups it, each operator in brackets. */
async function grouped(expression: string): Promise<string> {
   const read = await session.runAndReadAll(
      `SELECT json_deserialize_sql(json_serialize_sql($$SELECT ${expression}$$))`,
   );
   return String(read.getRowsJson()[0][0]);
}

/** Each pair found, as `pair@offset`. */
const pairs = (sql: string) =>
   duckDBOldForms(sql)
      .filter((use) => isOperatorPair(use.form))
      .map((use) => `${use.form}@${use.start}`);

describe("operators DuckDB 2 groups otherwise", () => {
   it.each([
      ["a = b ->> c", "= … ->>@6", "(a = b) ->> c", "a = (b ->> c)"],
      ["a AND b -> c", "AND … ->@8", "(a AND b) -> c", "a AND (b -> c)"],
      ["a OR b ->> c", "OR … ->>@7", "(a OR b) ->> c", "a OR (b ->> c)"],
      ["NOT a ->> b", "NOT … ->>@6", "(NOT a) ->> b", "NOT (a ->> b)"],
      ["a <> b -> c", "<> … ->@7", "(a <> b) -> c", "a <> (b -> c)"],
      [
         "a LIKE b ->> c",
         "LIKE … ->>@9",
         "(a LIKE b) ->> c",
         "a LIKE (b ->> c)",
      ],
      ["a ~ b ->> c", "~ … ->>@6", "(a ~ b) ->> c", "a ~ (b ->> c)"],
      ["a !~~ b ->> c", "!~~ … ->>@8", "(a !~~ b) ->> c", "a !~~ (b ->> c)"],
      ["a IN b ->> c", "IN … ->>@7", "(a IN b) ->> c", "a IN b->>c"],
      [
         "a BETWEEN b AND c ->> d",
         "BETWEEN … ->>@18",
         "(a BETWEEN b AND c) ->> d",
         "a BETWEEN b AND (c ->> d)",
      ],
      [
         "a IS DISTINCT FROM b -> c",
         "IS DISTINCT FROM … ->@21",
         "(a IS DISTINCT FROM b) -> c",
         "a IS DISTINCT FROM (b -> c)",
      ],
      ["a == b IN (c)", "== … IN@7", "(a == b) IN (c)", "a == (b IN (c))"],
      [
         "a == b NOT IN (c)",
         "== … IN@11",
         "(a == b) NOT IN (c)",
         "a == (b NOT IN (c))",
      ],
      [
         "a == b BETWEEN c AND d",
         "== … BETWEEN@7",
         "(a == b) BETWEEN c AND d",
         "a == (b BETWEEN c AND d)",
      ],
      ["a == b LIKE c", "== … LIKE@7", "(a == b) LIKE c", "a == (b LIKE c)"],
      ["a == b ~ c", "== … ~@7", "(a == b) ~ c", "a == (b ~ c)"],
      ["a == b || c", "== … ||@7", "(a == b) || c", "a == (b || c)"],
      ["a LIKE b == c", "LIKE … ==@9", "a LIKE (b == c)", "(a LIKE b) == c"],
      [
         "a SIMILAR TO b == c",
         "SIMILAR TO … ==@15",
         "a SIMILAR TO (b == c)",
         "(a SIMILAR TO b) == c",
      ],
      ["a ~ b || c", "~ … ||@6", "(a ~ b) || c", "a ~ (b || c)"],
      ["a IN b || c", "IN … ||@7", "(a IN b) || c", "a IN b||c"],
      ["a IN b::INT[]", "IN … ::@6", "(a IN b)::INT[]", "a IN b :: INT[]"],
   ])("are found: %s", async (sql, found, in15, now) => {
      expect(pairs(sql)).toEqual([found]);
      expect(await grouped(sql)).toBe(await grouped(now));
      expect(await grouped(sql)).not.toBe(await grouped(in15));
      expect(pairs(in15)).toEqual([]);
   });

   it.each([
      "a = (b ->> c)",
      "a ->> b = c AND (d -> e) = f",
      "a || b -> c",
      "a = b || c",
      "a == b AND c LIKE d OR e IN (f)",
      "a == b IS NULL",
      "a LIKE b || c",
      "a IN (b) AND c",
      "a IS NOT NULL",
      "a = ~b || c",
      "'a = b ->> c' /* a = b ->> c */",
      't."and" -> a, t.and -> b',
      "CASE WHEN a = b THEN c -> d ELSE e -> f END -> g",
      "extract(year FROM a = b) -> c",
      "[x || a FOR x IN b || c]",
      "list_filter(a, x -> x = b)",
      "list_filter(a, lambda x: x -> b)",
   ])("are not found: %s", async (sql) => {
      expect(pairs(sql)).toEqual([]);
      expect(await grouped(sql)).toStartWith("SELECT ");
   });

   it("are found in a lambda's body, not at its arrow", () => {
      expect(pairs("list_filter(a, x -> x = b ->> c)")).toEqual(["= … ->>@26"]);
      expect(pairs("list_filter(a, lambda x: x = b ->> c)")).toEqual([
         "= … ->>@31",
      ]);
   });

   it("are found once in an expression, and in each one", () => {
      expect(
         pairs(
            "SELECT a = 1 AND b ->> c = 2 AND d ->> e, f = g -> h WHERE i = j -> k",
         ),
      ).toEqual(["AND … ->>@19", "= … ->@48", "= … ->@65"]);
   });

   it("are found in time that grows with the text's length", () => {
      const many = 50_000;
      const sql = `${"(a = b ".repeat(many)}${"->> c)".repeat(many)}`;
      const started = performance.now();
      expect(pairs(sql)).toHaveLength(many);
      expect(performance.now() - started).toBeLessThan(2_000);
   });
});
