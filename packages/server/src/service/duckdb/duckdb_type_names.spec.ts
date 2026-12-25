// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { mkdtempSync, rmSync, writeFileSync } from "fs";
import { tmpdir } from "os";
import { join } from "path";
import { dbDuckDBConnectionMembersMatch } from "./duckdb_hard_close";
import { installDuckDBTypeNames } from "./duckdb_schema_names";
import { renamedColumnsOf, renamedTypes } from "./duckdb_type_names";

describe("renamedTypes", () => {
   const names = { NULL: "INTEGER", TIMESTAMPTZ_NS: "T" };
   it("renames a type at any depth", () => {
      for (const [type, now] of [
         ['"NULL"', "INTEGER"],
         [
            'STRUCT(a "NULL", "b c" "NULL"[])[]',
            'STRUCT(a INTEGER, "b c" INTEGER[])[]',
         ],
         ["MAP(TIMESTAMPTZ_NS, TIMESTAMPTZ_NS[3])", "MAP(T, T[3])"],
         ['UNION(k "NULL")', "UNION(k INTEGER)"],
      ]) {
         expect(renamedTypes(type, names)).toBe(now);
      }
   });
   it("keeps an enum's labels and a member's name", () => {
      for (const type of [
         `ENUM('"NULL"', 'TIMESTAMPTZ_NS', 'it''s, "NULL"')`,
         'STRUCT("NULL" VARCHAR, TIMESTAMPTZ_NS DATE)',
         'STRUCT("a ""NULL"", TIMESTAMPTZ_NS)" DATE)',
      ]) {
         expect(renamedTypes(type, names)).toBe(type);
      }
   });
});

describe("a DuckDB schema with an untyped NULL", () => {
   installDuckDBTypeNames();
   const dir = mkdtempSync(join(tmpdir(), "duckdb-type-names-"));
   const file = join(dir, "x.json");
   writeFileSync(file, '[{"n":null,"r":{"a":1,"n":null},"l":[{"n":null}]}]');
   let conn: DuckDBConnection;
   beforeAll(() => {
      conn = new DuckDBConnection("duckdb", join(dir, "names.duckdb"));
   });
   afterAll(async () => {
      await conn.close();
      rmSync(dir, { recursive: true, force: true });
   });
   const table = async (path: string) => {
      const { schemas, errors } = await conn.fetchSchemaForTables(
         { x: path },
         {},
      );
      expect(errors).toEqual({});
      return schemas.x;
   };

   it("adds no member the hard close would refuse", () => {
      expect(dbDuckDBConnectionMembersMatch()).toBe(true);
   });

   it("reads a JSON file's as JSON, and keeps the record's other fields", async () => {
      const schema = await table(`'${file}'`);
      expect(schema.fields).toMatchObject([
         { name: "n", type: "sql native", rawType: "JSON" },
         {
            name: "r",
            type: "record",
            fields: [
               { name: "a", type: "number" },
               { name: "n", type: "sql native", rawType: "JSON" },
            ],
         },
         { name: "l", type: "array" },
      ]);
      expect([...renamedColumnsOf(schema)!]).toEqual([
         ["n", '"NULL"'],
         ["r", 'STRUCT(a BIGINT, n "NULL")'],
         ["l", 'STRUCT(n "NULL")[]'],
      ]);
   });

   it("reads nanoseconds as 1.x did, but a table's TIME_NS as itself", async () => {
      await conn.runSQL(
         "CREATE TABLE t AS SELECT '03:04:05'::TIME_NS AS clock, now()::TIMESTAMPTZ_NS AS at",
      );
      const parquet = join(dir, "t.parquet");
      await conn.runSQL(`COPY t TO '${parquet}'`);
      expect((await table("t")).fields).toMatchObject([
         { name: "clock", type: "sql native", rawType: "TIME_NS" },
         { name: "at", type: "timestamptz" },
      ]);
      expect((await table(`'${parquet}'`)).fields).toMatchObject([
         { name: "clock", type: "string" },
         { name: "at", type: "timestamptz" },
      ]);
   });

   it("reads any other as INTEGER", async () => {
      await conn.runSQL(
         "CREATE VIEW v AS SELECT NULL AS n, {'a': NULL, 'b': 'x'} AS r",
      );
      expect((await table("v")).fields).toMatchObject([
         { name: "n", type: "number", numberType: "integer" },
         {
            name: "r",
            type: "record",
            fields: [
               { name: "a", type: "number", numberType: "integer" },
               { name: "b", type: "string" },
            ],
         },
      ]);
   });
});
