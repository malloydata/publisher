// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which SQL uses a form DuckDB 2 changed. Each arrow lambda and division here
 * is also run on DuckDB with its own defaults, which refuse it, and with
 * Publisher's options, which answer it. `~` is duckdb_regex_match.spec.ts's.
 */

import { DuckDBInstance, type DuckDBConnection } from "@duckdb/node-api";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { DUCKDB_1_5_SQL_OPTIONS } from "../../config";
import { duckDBOldForms, LAMBDA_FUNCTIONS } from "./duckdb_old_sql_forms";

const instances: DuckDBInstance[] = [];
let asIs: DuckDBConnection;
let asOn15: DuckDBConnection;
beforeAll(async () => {
   const open = async (options: Record<string, string>) => {
      const instance = await DuckDBInstance.create(":memory:", options);
      instances.push(instance);
      const session = await instance.connect();
      await session.run(
         `CREATE TABLE t AS SELECT 7 AS n, 0 AS d, [1, 2] AS l, '{"a": 1}'::JSON AS j`,
      );
      return session;
   };
   asIs = await open({});
   asOn15 = await open({ ...DUCKDB_1_5_SQL_OPTIONS });
});
afterAll(() => {
   asIs.closeSync();
   asOn15.closeSync();
   for (const instance of instances) instance.closeSync();
});

/** Each use as `form@offset`. */
const uses = (sql: string) =>
   duckDBOldForms(sql).map((use) => `${use.form}@${use.start}`);
const answers = (session: DuckDBConnection, sql: string) =>
   session.runAndReadAll(sql).then(
      () => true,
      () => false,
   );

describe("an old form", () => {
   it.each([
      ["SELECT list_transform(l, x -> x + 1) FROM t", ["->@27"]],
      ["SELECT l.list_filter(x -> x > 1) FROM t", ["->@23"]],
      ["SELECT list_reduce(l, (a, b) -> a + b) FROM t", ["->@29"]],
      ['SELECT APPLY(l, "x" -> x) FROM t', ["->@20"]],
      [
         "SELECT list_transform([l], x -> list_filter(x, y -> y > 1)) FROM t",
         ["->@29", "->@49"],
      ],
      ["SELECT COLUMNS(c -> c = 'n') FROM t", ["->@17"]],
      ["SELECT n // d FROM t", ["//@9"]],
      ["SELECT n % d FROM t", ["%@9"]],
      ["SELECT n % -d FROM t", ["%@9"]],
      ["SELECT n % 0 FROM t", ["%@9"]],
      ["SELECT n % (d) /* % 2 */ FROM t", ["%@9"]],
      ["SELECT mod(n, d), divide(n, d) FROM t", ["mod()@7", "divide()@18"]],
      ["SELECT mod(n, 2 - 2) FROM t", ["mod()@7"]],
      ["SELECT n.mod(d) FROM t", ["mod()@9"]],
      ["SELECT list_transform(l, lambda x: x % d) FROM t", ["%@37"]],
   ])("is found: %s", async (sql, expected) => {
      expect(uses(sql)).toEqual(expected);
      expect(await answers(asIs, sql)).toBe(false);
      expect(await answers(asOn15, sql)).toBe(true);
   });

   it.each([
      "SELECT list_transform(l, lambda x: x + 1), [x + 1 FOR x IN l] FROM t",
      "SELECT j -> 'a', j->>'a', j -> '$.a' FROM t",
      "SELECT list_transform([j], lambda x: x -> 'a') FROM t",
      "SELECT list_filter([j -> 'a'], lambda x: true) FROM t",
      "SELECT n % 2, n // 2.5, n % 1_0, mod(n, 3), n / d, fdiv(n, d) FROM t",
      "SELECT n % nullif(d, 0), mod(n, nullif(d, 0)), TRY(n % d) FROM t",
      "SELECT 'n % d', 1 AS \"x -> y\" /* n // d */ FROM t -- n // d",
      "SELECT n FROM t LIMIT 10%",
      "SELECT n FROM t LIMIT 10% OFFSET 0",
      "SELECT n FROM t USING SAMPLE (10%)",
      "SELECT n FROM t WHERE 'a%' LIKE '%'",
   ])("is not found where DuckDB 2 answers: %s", async (sql) => {
      expect(uses(sql)).toEqual([]);
      expect(await answers(asIs, sql)).toBe(true);
   });

   it("is a lambda in each function that takes one", async () => {
      const taking = await asIs.runAndReadAll(
         "SELECT DISTINCT function_name FROM duckdb_functions() WHERE list_contains(parameter_types, 'LAMBDA')",
      );
      const names = taking.getRowsJson().map(([name]) => String(name));
      // `invoke` is new in DuckDB 2; `COLUMNS` is syntax, not a function.
      expect(
         [...names, "columns"].filter((n) => n !== "invoke").sort(),
      ).toEqual([...LAMBDA_FUNCTIONS].sort());
   });

   it("is found in time that grows with the text's length", () => {
      const sql = `SELECT ${"mod((".repeat(20_000)}${"x % d, y -> 1),".repeat(20_000)}`;
      const started = performance.now();
      expect(duckDBOldForms(sql).length).toBeGreaterThan(19_000);
      expect(performance.now() - started).toBeLessThan(2_000);
   });

   it("is one lambda, in such time, where arrows follow each other", () => {
      const many = `${"x -> ".repeat(100_000)}x`;
      const started = performance.now();
      expect(duckDBOldForms(`SELECT list_filter(l, ${many})`)).toHaveLength(1);
      expect(performance.now() - started).toBeLessThan(2_000);
   });
});
