// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** The read of a DuckDB instance's collations, against a real one. */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { askStrings, stringQuestions } from "../string_answers";
import { DUCKDB_COLLATIONS_HELD } from "../../domain/collation";

describe("the read of a DuckDB instance's collations", () => {
   let duckdb: DuckDBConnection;
   const run = async (sql: string) => (await duckdb.runSQL(sql)).rows;

   beforeAll(async () => {
      duckdb = new DuckDBConnection("duckdb", ":memory:");
      const columns = Array.from(
         { length: 50 },
         (_, i) => `c${i} STRUCT(a VARCHAR)`,
      );
      await run(`CREATE TABLE wide (${columns.join(", ")})`);
      await run(`CREATE TABLE "o'd ""name" (l VARCHAR[], n INT)`);
      await run("CREATE TABLE flat (a VARCHAR, n INT)");
   });
   afterAll(() => duckdb.close());

   it("plans each table that holds nested text once, however many such columns it has", async () => {
      const [row] = await run(
         `EXPLAIN (ANALYZE, FORMAT json) ${DUCKDB_COLLATIONS_HELD}`,
      );
      type Operator = {
         intermediate_rows: number;
         extra_info: Record<string, unknown>;
         children?: Operator[];
      };
      const all = (o: Operator): Operator[] => [
         o,
         ...(o.children ?? []).flatMap(all),
      ];
      const { operator } = JSON.parse(String(row!.explain_value)) as {
         operator: Operator[];
      };
      const operators = operator.flatMap(all);
      // The select list that makes the plans, by its names, runs over a row
      // for each of two tables: `wide`, and the one with a list.
      const planning = operators.filter(
         (o) => JSON.stringify(o.extra_info.Projections) === '["name","plan"]',
      );
      expect(planning.map((o) => o.intermediate_rows)).toEqual([2]);
      // No filter makes one: DuckDB may run a filter before the DISTINCT.
      expect(
         operators.filter((o) =>
            JSON.stringify(o.extra_info).includes("json_serialize_plan"),
         ),
      ).toEqual([]);
   });

   it("finds none, then one in a list", async () => {
      expect(await run(DUCKDB_COLLATIONS_HELD)).toMatchObject([
         { n: "0", unplanned: null },
      ]);
      await run("CREATE TABLE ci AS SELECT ['a' COLLATE NOCASE] AS l");
      expect(await run(DUCKDB_COLLATIONS_HELD)).toMatchObject([
         { n: "1", unplanned: null },
      ]);
      await run("DROP TABLE ci");
   });

   it("finds none in a database with no nested text", async () => {
      const empty = new DuckDBConnection("empty", ":memory:");
      try {
         expect((await empty.runSQL(DUCKDB_COLLATIONS_HELD)).rows).toEqual([
            { n: "0", unplanned: null },
         ]);
      } finally {
         await empty.close();
      }
   });

   it("counts a table that cannot be planned, and tells its full name once", async () => {
      const real = duckdb.runSQL.bind(duckdb);
      // The plan is asked of a name that no table has.
      duckdb.runSQL = (sql, options) =>
         real(
            sql.replace('"{}" WHERE false', '"{}_gone" WHERE false'),
            options,
         );
      try {
         const told: unknown[] = [];
         const questions = stringQuestions(
            [
               {
                  sourceID: "s",
                  connection: "duckdb",
                  dialect: "duckdb",
                  reached: ["s"],
               },
            ],
            new Set(["s"]),
            () => "id",
         );
         const answers = await askStrings(questions, duckdb, {
            signal: new AbortController().signal,
            onUnplanned: (unplanned) => told.push(unplanned),
         });
         expect([...answers.values()]).toMatchObject([
            { of: "connection", said: { noCollateDefinitions: false } },
         ]);
         expect(told).toEqual([
            {
               connectionName: "duckdb",
               tables: `memory.main.o'd "name, memory.main.wide`,
            },
         ]);
      } finally {
         duckdb.runSQL = real;
      }
   });
});
