// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which columns DuckDB and, when `PUBLISHER_TEST_POSTGRES_URL` names one, Postgres
 * say are stored columns of a table. For BigQuery and Snowflake the statement runs over
 * a catalog of the shape that they document, so this does not show that they answer so.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { PostgresConnection } from "@malloydata/db-postgres";
import type { Connection } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { readRealColumns } from "./real_columns";

const read = async (connection: Connection, tables: string[]) =>
   Object.fromEntries(
      await readRealColumns(connection.dialectName, tables, async (sql) => {
         const { rows } = await connection.runSQL(sql, { rowLimit: 1000 });
         return rows as Record<string, unknown>[];
      }),
   );

describe("the real columns of DuckDB's tables", () => {
   let folder: string;
   let db: DuckDBConnection;
   beforeAll(async () => {
      folder = fs.mkdtempSync(path.join(os.tmpdir(), "real-columns-"));
      db = new DuckDBConnection("d", ":memory:", folder);
      fs.writeFileSync(path.join(folder, "a.csv"), "id\n1\n");
      for (const sql of [
         "CREATE TABLE t (id int, g varchar GENERATED ALWAYS AS (id::varchar) VIRTUAL)",
         "CREATE VIEW v AS SELECT id FROM t",
         "CREATE SCHEMA s",
         "CREATE TABLE s.t (other int)",
         `ATTACH '${path.join(folder, "more.db")}' AS more`,
         "CREATE TABLE more.t (away int)",
         "CREATE TABLE shadowed (id int)",
         "CREATE TEMP VIEW shadowed AS SELECT 1 AS id",
         'CREATE VIEW "b.csv" AS SELECT 1 AS id',
      ]) {
         await db.runSQL(sql);
      }
   });
   afterAll(async () => {
      await db.close();
      fs.rmSync(folder, { recursive: true, force: true });
   });

   it("lists a table's own, in each way to name it, and no computed one", async () => {
      expect(
         await read(db, ["t", "T", "main.t", "memory.main.t", "s.t", "more.t"]),
      ).toEqual({
         t: ["id"],
         T: ["id"],
         "main.t": ["id"],
         "memory.main.t": ["id"],
         "s.t": ["other"],
         "more.t": ["away"],
      });
   });

   it("takes a data file's columns as its own", async () => {
      expect(await read(db, ["a.csv", "s3://bucket/x.parquet"])).toEqual({
         "a.csv": "every",
         "s3://bucket/x.parquet": "every",
      });
   });

   it("lists none of a view, a shadowed table, or a name that is not there", async () => {
      const none = ["v", "shadowed", "b.csv", "nothing", "x' OR 'a' = 'a"];
      expect(await read(db, none)).toEqual({});
   });

   it("lists none where the read fails, or for a database it cannot ask", async () => {
      const fails = () => Promise.reject(new Error("no"));
      expect((await readRealColumns("duckdb", ["t"], fails)).size).toBe(0);
      const says = () => Promise.resolve([{ col: "id" }]);
      for (const dialect of ["databricks", "mysql", "trino", "tsql"]) {
         expect((await readRealColumns(dialect, ["t"], says)).size).toBe(0);
      }
   });
});

describe("the real columns of a DuckLake", () => {
   it("lists a table's own but its 128-bit integers, and none of a view", async () => {
      const folder = fs.mkdtempSync(path.join(os.tmpdir(), "real-lake-"));
      const db = new DuckDBConnection("d", ":memory:", folder);
      try {
         for (const sql of [
            "INSTALL ducklake",
            "LOAD ducklake",
            `ATTACH 'ducklake:${folder}/lake.db' AS lake (DATA_PATH '${folder}/files')`,
            "CREATE TABLE lake.t (id int, org varchar, wide hugeint)",
            "CREATE VIEW lake.v AS SELECT id FROM lake.t",
         ]) {
            await db.runSQL(sql);
         }
         expect(await read(db, ["lake.t", "lake.v"])).toEqual({
            "lake.t": ["id", "org"],
         });
      } finally {
         await db.close();
         fs.rmSync(folder, { recursive: true, force: true });
      }
   });
});

/** Runs a warehouse's catalog statement over `tables` and `columns`, which stand for it. */
async function overCatalog(
   setup: readonly string[],
   use: (rows: (sql: string) => Promise<Record<string, unknown>[]>) => unknown,
) {
   const db = new DuckDBConnection("d", ":memory:");
   try {
      for (const sql of setup) await db.runSQL(sql);
      await use(async (sql) => {
         const text = sql.replace(/\S+\.INFORMATION_SCHEMA\.(\w+)/g, "cat_$1");
         const { rows } = await db.runSQL(text, { rowLimit: 1000 });
         return rows as Record<string, unknown>[];
      });
   } finally {
      await db.close();
   }
}

describe("the real columns of BigQuery's tables", () => {
   const KINDS = {
      t: "BASE TABLE",
      copied: "CLONE",
      then: "SNAPSHOT",
      v: "VIEW",
      m: "MATERIALIZED VIEW",
      x: "EXTERNAL",
      odd: "SOMETHING NEW",
   };
   const COLUMNS = [
      ["org", "STRING", "'NULL'", "NEVER"],
      ["code", "STRING(10)", "NULL", "NEVER"],
      ["id", "INT64", "'NULL'", "NEVER"],
      ["ok", "BOOL", "'NULL'", "NEVER"],
      ["folded", "STRING", "'und:ci'", "NEVER"],
      ["amount", "NUMERIC", "'NULL'", "NEVER"],
      ["rate", "FLOAT64", "'NULL'", "NEVER"],
      ["tags", "ARRAY<STRING>", "'NULL'", "NEVER"],
      ["made", "STRING", "'NULL'", "ALWAYS"],
   ];
   const setup = [
      `CREATE OR REPLACE TABLE cat_TABLES AS SELECT * FROM (VALUES ${Object.entries(
         KINDS,
      )
         .map(([name, kind]) => `('${name}', '${kind}')`)
         .join()}) x(table_name, table_type)`,
      `CREATE OR REPLACE TABLE cat_COLUMNS AS SELECT table_name, y.* FROM cat_TABLES, (VALUES ${COLUMNS.map(
         ([name, type, collation, made]) =>
            `('${name}', '${type}', ${collation}, '${made}')`,
      ).join()}) y(column_name, data_type, collation_name, is_generated)`,
   ];
   const ALL = ["code", "id", "ok", "org"];
   const sorted = (found: ReadonlyMap<string, unknown>) =>
      Object.fromEntries(
         [...found].map(([table, columns]) => [
            table,
            [...(columns as string[])].sort(),
         ]),
      );

   it("lists text with no collation, whole numbers and booleans of a table", async () => {
      await overCatalog(setup, async (rows) => {
         const names = [...Object.keys(KINDS), "events_*", "t$20240101"];
         const asked = names.map((name) => `d.${name}`);
         expect(
            sorted(await readRealColumns("standardsql", asked, rows)),
         ).toEqual({ "d.t": ALL, "d.copied": ALL, "d.then": ALL });
         const without = { text: false };
         expect(
            sorted(
               await readRealColumns("standardsql", ["d.t"], rows, without),
            ),
         ).toEqual({ "d.t": ["id", "ok"] });
      });
   });

   it("asks each dataset once, by the name that the model has", async () => {
      const asked: string[] = [];
      await overCatalog(setup, async (rows) => {
         const found = await readRealColumns(
            "standardsql",
            [
               "my-proj.d.t",
               "`my-proj.d.t`",
               "my-proj.d.v",
               "e.t",
               "t",
               "a.b.c.t",
            ],
            (sql) => (asked.push(sql), rows(sql)),
         );
         expect([...found.keys()].sort()).toEqual(
            ["`my-proj.d.t`", "e.t", "my-proj.d.t"].sort(),
         );
      });
      expect(asked.map((sql) => /FROM (\S+)/.exec(sql)![1])).toEqual([
         "`my-proj`.`d`.INFORMATION_SCHEMA.COLUMNS",
         "`e`.INFORMATION_SCHEMA.COLUMNS",
      ]);
   });
});

describe("the real columns of Snowflake's tables", () => {
   const FLAGS = "IS_TEMPORARY, IS_DYNAMIC, IS_ICEBERG, IS_HYBRID";
   const TABLES = [
      ["T", "BASE TABLE", "NO,NO,NO,NO"],
      ["DYNAMIC", "BASE TABLE", "NO,YES,NO,NO"],
      ["ICEBERG", "BASE TABLE", "NO,NO,YES,NO"],
      ["HYBRID", "BASE TABLE", "NO,NO,NO,YES"],
      ["V", "VIEW", "NO,NO,NO,NO"],
      ["X", "EXTERNAL TABLE", "NO,NO,NO,NO"],
      ["HIDDEN", "BASE TABLE", "NO,NO,NO,NO"],
      ["HIDDEN", "TEMPORARY TABLE", "YES,NO,NO,NO"],
   ];
   const COLUMNS = [
      ["ORG", "TEXT", "NULL", "COLUMN"],
      ["FOLDED", "TEXT", "NULL", "COLUMN"],
      ["ID", "NUMBER", "0", "COLUMN"],
      ["OK", "BOOLEAN", "NULL", "COLUMN"],
      ["AMOUNT", "NUMBER", "2", "COLUMN"],
      ["RATE", "FLOAT", "NULL", "COLUMN"],
      ["MADE", "NUMBER", "0", "VIRTUAL_COLUMN"],
      ["KEPT", "NUMBER", "0", "VIRTUAL_COLUMN_MATERIALIZED"],
   ];
   const setup = [
      `CREATE OR REPLACE TABLE cat_TABLES AS SELECT 'S' AS TABLE_SCHEMA, x.* FROM (VALUES ${TABLES.map(
         ([name, kind, flags]) =>
            `('${name}', '${kind}', '${flags!.split(",").join("', '")}')`,
      ).join()}) x(TABLE_NAME, TABLE_TYPE, ${FLAGS})`,
      `CREATE OR REPLACE TABLE cat_COLUMNS AS SELECT DISTINCT TABLE_SCHEMA, TABLE_NAME, y.* FROM cat_TABLES, (VALUES ${COLUMNS.map(
         ([name, type, scale, kind]) =>
            `('${name}', '${type}', ${scale}, '${kind}')`,
      ).join()}) y(COLUMN_NAME, DATA_TYPE, NUMERIC_SCALE, KIND)`,
   ];
   const names = [...new Set(TABLES.map(([name]) => `db.s.${name}`))];

   it("lists whole numbers and booleans of a plain table, and no text", async () => {
      await overCatalog(setup, async (rows) => {
         const found = await readRealColumns(
            "snowflake",
            [...names, 'DB."s".T', "s.T", "T"],
            rows,
         );
         expect([...found.keys()]).toEqual(["db.s.T"]);
         expect([...(found.get("db.s.T") as string[])].sort()).toEqual([
            "ID",
            "OK",
         ]);
      });
   });

   it("would list text whose type names no collation, where no default gives one", async () => {
      const described = [
         { name: "ORG", type: "VARCHAR(16777216)", kind: "COLUMN" },
         {
            name: "FOLDED",
            type: "VARCHAR(20) COLLATE 'en-ci'",
            kind: "COLUMN",
         },
      ];
      const readWith = (says: { database?: string; schema?: string }) =>
         new Promise<string[]>((resolve, reject) => {
            overCatalog(setup, async (rows) => {
               const found = await readRealColumns(
                  "snowflake",
                  ["db.s.t"],
                  async (sql) => {
                     if (sql.startsWith("DESCRIBE")) return described;
                     if (!sql.startsWith("SHOW")) return rows(sql);
                     const value = sql.includes(" IN DATABASE ")
                        ? says.database
                        : says.schema;
                     return value === undefined ? [] : [{ value }];
                  },
                  { snowflakeText: true },
               );
               resolve([...((found.get("db.s.t") ?? []) as string[])].sort());
            }).catch(reject);
         });
      const none = ["ID", "OK"];
      expect(await readWith({ database: "", schema: "" })).toEqual([
         ...none,
         "ORG",
      ]);
      expect(await readWith({ database: "en-ci", schema: "" })).toEqual(none);
      expect(await readWith({ database: "", schema: "en-ci" })).toEqual(none);
      expect(await readWith({ database: "" })).toEqual(none);
      expect(await readWith({})).toEqual(none);
   });
});

const URL = process.env.PUBLISHER_TEST_POSTGRES_URL;
describe.skipIf(!URL)("the real columns of Postgres's tables", () => {
   let db: PostgresConnection;
   const S = "real_columns_spec";
   beforeAll(async () => {
      db = new PostgresConnection("p", {}, { connectionString: URL! } as never);
      for (const sql of [
         `DROP SCHEMA IF EXISTS ${S} CASCADE`,
         `CREATE SCHEMA ${S}`,
         "CREATE EXTENSION IF NOT EXISTS citext",
         `CREATE DOMAIN ${S}.word AS text`,
         `CREATE DOMAIN ${S}.folded AS citext`,
         `CREATE TYPE ${S}.kind AS ENUM ('x')`,
         `CREATE TABLE ${S}.typed (w ${S}.word, k ${S}.kind, c citext, f ${S}.folded, cs citext[])`,
         `CREATE TABLE ${S}.t (id int, gone int, g text GENERATED ALWAYS AS ('x') STORED)`,
         `ALTER TABLE ${S}.t DROP COLUMN gone`,
         `CREATE VIEW ${S}.v AS SELECT id FROM ${S}.t`,
         `CREATE MATERIALIZED VIEW ${S}.m AS SELECT id FROM ${S}.t`,
         `CREATE TABLE ${S}.p (id int) PARTITION BY LIST (id)`,
         `CREATE TABLE ${S}.p1 PARTITION OF ${S}.p FOR VALUES IN (1)`,
         `CREATE TABLE ${S}.q (id int) PARTITION BY LIST (id)`,
         "CREATE EXTENSION IF NOT EXISTS file_fdw",
         "CREATE SERVER IF NOT EXISTS real_columns_files FOREIGN DATA WRAPPER file_fdw",
         `CREATE FOREIGN TABLE ${S}.f (id int) SERVER real_columns_files OPTIONS (filename '/dev/null')`,
         `CREATE FOREIGN TABLE ${S}.q1 PARTITION OF ${S}.q FOR VALUES IN (1) SERVER real_columns_files OPTIONS (filename '/dev/null')`,
      ]) {
         await db.runSQL(sql);
      }
   });
   afterAll(async () => {
      await db.runSQL("DROP SERVER IF EXISTS real_columns_files CASCADE");
      await db.runSQL(`DROP SCHEMA IF EXISTS ${S} CASCADE`);
      await db.close();
   });

   it("lists those of tables and materialized views, and of no other relation", async () => {
      const names = ["t", "v", "m", "p", "q", "f", "typed", "nothing"];
      expect(
         await read(
            db,
            names.map((name) => `${S}.${name}`),
         ),
      ).toEqual({
         [`${S}.t`]: ["id", "g"],
         [`${S}.m`]: ["id"],
         [`${S}.p`]: ["id"],
         [`${S}.typed`]: ["w", "k"],
      });
   });
});
