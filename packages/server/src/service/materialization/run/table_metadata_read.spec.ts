// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { PostgresConnection } from "@malloydata/db-postgres";
import { TableNotFoundError } from "../../../errors";
import { readColumnMetadata, readTableStats } from "./table_metadata_read";
import { defaultCollationRead, tableStatsRead } from "./warehouse_sql";

/**
 * The connection resource's column metadata and table stats, for a direct
 * connection. DuckDB runs in process; Postgres runs when
 * PUBLISHER_TEST_POSTGRES_URL names a database; BigQuery and Snowflake
 * answer from stub connections that reply to the catalog statements the
 * reads send, as no warehouse credentials are at hand. Every answer is
 * checked to carry `method` and `asOf`, and no answer holds a row value.
 */

const NOW = () => new Date("2026-11-28T12:00:00.000Z");

type Rows = Record<string, unknown>[];

/** A connection of `dialect` answering each statement by the first matching rule. */
function stubConnection(
   dialect: string,
   rules: [RegExp, Rows | Error][],
   extra: Record<string, unknown> = {},
) {
   const sent: string[] = [];
   return {
      sent,
      connection: {
         dialectName: dialect,
         ...extra,
         async runSQL(sql: string) {
            sent.push(sql);
            const rule = rules.find(([re]) => re.test(sql));
            if (!rule) return { rows: [], totalRows: 0 };
            if (rule[1] instanceof Error) throw rule[1];
            return { rows: rule[1], totalRows: rule[1].length };
         },
      } as never,
   };
}

/** A value no answer may carry: a row of the table. */
const ROW_VALUE = "a-row-value-never-returned";

describe("DuckDB", () => {
   let duckdb: DuckDBConnection;
   // In-memory DuckDB instances are shared in process: a schema of its own.
   const S = `tmr_${Math.random().toString(36).slice(2, 8)}`;
   beforeAll(async () => {
      duckdb = new DuckDBConnection("duckdb", ":memory:");
      await duckdb.runSQL(`CREATE SCHEMA ${S}`);
      await duckdb.runSQL(
         `CREATE TABLE ${S}.orders (id INTEGER, email VARCHAR, code VARCHAR COLLATE nocase)`,
      );
      await duckdb.runSQL(
         `INSERT INTO ${S}.orders VALUES (1, '${ROW_VALUE}', 'x'), (2, 'b', 'y'), (3, 'c', 'z')`,
      );
   });
   afterAll(async () => {
      await duckdb.runSQL(`DROP SCHEMA ${S} CASCADE`);
      await duckdb.close();
   });

   it("answers each column's type and collation from the bind's read", async () => {
      const answer = await readColumnMetadata({
         connection: duckdb,
         tablePath: `${S}.orders`,
         now: NOW,
      });
      expect(answer).toEqual({
         status: "answered",
         resource: `${S}.orders`,
         method: "catalog",
         asOf: "2026-11-28T12:00:00.000Z",
         columns: [
            { name: "id", nativeType: "INTEGER", collation: null },
            { name: "email", nativeType: "VARCHAR", collation: "binary" },
            {
               name: "code",
               nativeType: "VARCHAR",
               collation: "duckdb:nocase",
            },
         ],
         defaultCollation: "binary",
      });
      expect(JSON.stringify(answer)).not.toContain(ROW_VALUE);
   });

   it("counts the table's rows, and says it counted", async () => {
      const answer = await readTableStats({
         connection: duckdb,
         tablePath: `${S}.orders`,
         now: NOW,
      });
      expect(answer).toEqual({
         status: "answered",
         resource: `${S}.orders`,
         method: "counted",
         asOf: "2026-11-28T12:00:00.000Z",
         rowCount: 3,
         bytes: null,
         lastModified: null,
      });
   });

   it("throws a not-found for a table that is not there", async () => {
      await expect(
         readColumnMetadata({ connection: duckdb, tablePath: `${S}.nope` }),
      ).rejects.toBeInstanceOf(TableNotFoundError);
   });
});

describe("a dialect whose metadata is not read", () => {
   it("answers unsupported with a reason, method and asOf", async () => {
      const { connection, sent } = stubConnection("mysql", []);
      for (const read of [readColumnMetadata, readTableStats]) {
         const answer = await read({
            connection,
            connectionType: "mysql",
            tablePath: "db.t",
            now: NOW,
         });
         expect(answer).toMatchObject({
            status: "unsupported",
            resource: "db.t",
            method: "catalog",
            asOf: "2026-11-28T12:00:00.000Z",
         });
         expect(answer.reason).toContain("mysql connections");
      }
      expect(sent).toEqual([]);
   });
});

describe("BigQuery", () => {
   const columns: Rows = [
      { table_name: "orders", column_name: "id", data_type: "INT64" },
      { table_name: "orders", column_name: "email", data_type: "STRING" },
   ];
   const collations: Rows = [
      { table_name: "orders", column_name: "id", collation_name: "NULL" },
      { table_name: "orders", column_name: "email", collation_name: "und:ci" },
   ];

   it("reads the dataset's own catalog for types, collations and the table default", async () => {
      const { connection, sent } = stubConnection("standardsql", [
         [/data_type FROM/, columns],
         [/collation_name FROM/, collations],
         [/TABLE_OPTIONS/, [{ option_value: '"und:ci"' }]],
      ]);
      const answer = await readColumnMetadata({
         connection,
         tablePath: "proj.sales.orders",
         now: NOW,
      });
      expect(answer.columns).toEqual([
         { name: "id", nativeType: "INT64", collation: null },
         { name: "email", nativeType: "STRING", collation: "bigquery:und:ci" },
      ]);
      expect(answer.defaultCollation).toBe("bigquery:und:ci");
      // Dataset-qualified reads only: never a region-wide view, which an
      // account scoped to the dataset is refused.
      expect(sent.every((s) => s.includes("`proj`.`sales`"))).toBe(true);
      expect(sent.some((s) => s.includes("region-"))).toBe(false);
   });

   it("falls back to tables.get when the dataset's INFORMATION_SCHEMA is refused", async () => {
      const refused = Object.assign(new Error("Access Denied"), {
         code: 403,
      });
      const asked: unknown[] = [];
      const bigQuery = {
         dataset(id: string, options: unknown) {
            asked.push([id, options]);
            return {
               table: (t: string) => ({
                  async getMetadata() {
                     asked.push(t);
                     return [
                        {
                           type: "TABLE",
                           defaultCollation: "und:ci",
                           numRows: "42",
                           numBytes: "1024",
                           lastModifiedTime: "1764331200000",
                           schema: {
                              fields: [
                                 { name: "id", type: "INTEGER" },
                                 {
                                    name: "email",
                                    type: "STRING",
                                    collation: "und:ci",
                                 },
                                 {
                                    name: "code",
                                    type: "STRING",
                                    maxLength: "4",
                                 },
                                 {
                                    name: "tags",
                                    type: "STRING",
                                    mode: "REPEATED",
                                 },
                              ],
                           },
                        },
                     ];
                  },
               }),
            };
         },
      };
      const { connection } = stubConnection("standardsql", [[/./, refused]], {
         bigQuery,
      });
      const metadata = await readColumnMetadata({
         connection,
         tablePath: "proj.sales.orders",
         now: NOW,
      });
      expect(metadata).toEqual({
         status: "answered",
         resource: "proj.sales.orders",
         method: "catalog",
         asOf: "2026-11-28T12:00:00.000Z",
         columns: [
            { name: "id", nativeType: "INT64", collation: null },
            {
               name: "email",
               nativeType: "STRING",
               collation: "bigquery:und:ci",
            },
            { name: "code", nativeType: "STRING(4)", collation: "binary" },
            { name: "tags", nativeType: "ARRAY<STRING>", collation: null },
         ],
         defaultCollation: "bigquery:und:ci",
      });
      expect(asked[0]).toEqual(["sales", { projectId: "proj" }]);
      const stats = await readTableStats({
         connection,
         tablePath: "proj.sales.orders",
         now: NOW,
      });
      expect(stats).toEqual({
         status: "answered",
         resource: "proj.sales.orders",
         method: "catalog",
         asOf: "2026-11-28T12:00:00.000Z",
         rowCount: 42,
         bytes: 1024,
         lastModified: "2025-11-28T12:00:00.000Z",
      });
   });

   it("reads stats from the dataset's __TABLES__, exact, with no band", async () => {
      const { connection, sent } = stubConnection("standardsql", [
         [
            /__TABLES__/,
            [
               {
                  row_count: 7,
                  size_bytes: 512,
                  last_modified_time: 1764331200000,
               },
            ],
         ],
      ]);
      const answer = await readTableStats({
         connection,
         tablePath: "sales.orders",
         now: NOW,
      });
      expect(answer).toEqual({
         status: "answered",
         resource: "sales.orders",
         method: "catalog",
         asOf: "2026-11-28T12:00:00.000Z",
         rowCount: 7,
         bytes: 512,
         lastModified: "2025-11-28T12:00:00.000Z",
      });
      expect(sent).toEqual([
         "SELECT row_count, size_bytes, last_modified_time FROM `sales`.__TABLES__ WHERE table_id = 'orders'",
      ]);
   });
});

describe("Snowflake", () => {
   it("answers types with collationUnsupported, and exact stats", async () => {
      const { connection } = stubConnection("snowflake", [
         [
            /information_schema\.columns/,
            [
               {
                  TABLE_CATALOG: "DB",
                  TABLE_SCHEMA: "PUBLIC",
                  TABLE_NAME: "ORDERS",
                  COLUMN_NAME: "ID",
                  DATA_TYPE: "NUMBER",
                  NUMERIC_PRECISION: 38,
                  NUMERIC_SCALE: 0,
               },
            ],
         ],
         [
            /information_schema\.tables/,
            [
               {
                  row_count: 10,
                  bytes: 2048,
                  last_altered: new Date("2026-11-01T00:00:00Z"),
               },
            ],
         ],
      ]);
      const metadata = await readColumnMetadata({
         connection,
         tablePath: "DB.PUBLIC.ORDERS",
         now: NOW,
      });
      expect(metadata).toMatchObject({
         status: "answered",
         columns: [{ name: "ID", nativeType: "NUMBER(38,0)" }],
      });
      expect(metadata.collationUnsupported).toContain("not read");
      expect(metadata.columns?.[0]).not.toHaveProperty("collation");
      const stats = await readTableStats({
         connection,
         tablePath: "DB.PUBLIC.ORDERS",
         now: NOW,
      });
      expect(stats).toMatchObject({
         method: "catalog",
         rowCount: 10,
         bytes: 2048,
         lastModified: "2026-11-01T00:00:00.000Z",
      });
   });

   it("refuses a name that matches tables in two schemas", async () => {
      const { connection } = stubConnection("snowflake", [
         [/information_schema\.tables/, [{ row_count: 1 }, { row_count: 2 }]],
      ]);
      await expect(
         readTableStats({ connection, tablePath: "ORDERS" }),
      ).rejects.toBeInstanceOf(TableNotFoundError);
   });
});

describe("the statements", () => {
   it("escape every name they put in a literal", () => {
      const parts = ["s'x", "t'y"];
      expect(tableStatsRead("postgres", parts)?.sql).toContain(
         `to_regclass('"s''x"."t''y"')`,
      );
      expect(tableStatsRead("snowflake", parts)?.sql).toContain(
         "lower('t''y')",
      );
      const bq = defaultCollationRead("standardsql", ["d", "t'y"]);
      expect(typeof bq === "object" && bq.sql).toContain("'t\\'y'");
   });

   it("read nothing for an unqualified BigQuery name or an unread dialect", () => {
      expect(tableStatsRead("standardsql", ["t"])).toBeUndefined();
      expect(tableStatsRead("trino", ["s", "t"])).toBeUndefined();
      expect(defaultCollationRead("duckdb", ["t"])).toBe("fromCollations");
   });

   it("give Postgres's estimate a band of its catalog's estimates", () => {
      const read = tableStatsRead("postgres", ["public", "t"])!;
      expect(
         read.read([
            {
               reltuples: 1000,
               relpages: 10,
               pages: 12,
               bytes: 98304,
               live: 1100,
            },
         ]),
      ).toEqual({
         rowCount: 1200,
         rowCountBand: { low: 1000, high: 1200 },
         bytes: 98304,
         lastModified: null,
      });
      // Never analyzed: reltuples -1, so only the collector's count.
      expect(
         read.read([
            { reltuples: -1, relpages: 0, pages: 0, bytes: 8192, live: 5 },
         ]),
      ).toEqual({
         rowCount: 5,
         rowCountBand: { low: 5, high: 5 },
         bytes: 8192,
         lastModified: null,
      });
      expect(read.read([])).toBe("not_found");
   });
});

const PG_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;

describe.skipIf(!PG_URL)("Postgres", () => {
   const schema = `tmr_${Math.random().toString(36).slice(2, 8)}`;
   let pg: PostgresConnection;
   beforeAll(async () => {
      pg = new PostgresConnection(
         "pg",
         () => ({}),
         async () => ({
            connectionString: PG_URL,
         }),
      );
      await pg.runSQL(`CREATE SCHEMA ${schema}`);
      await pg.runSQL(
         `CREATE TABLE ${schema}.orders (id integer, email varchar(40), code text COLLATE "C")`,
      );
      await pg.runSQL(
         `INSERT INTO ${schema}.orders SELECT g, '${ROW_VALUE}', 'c' FROM generate_series(1, 500) g`,
      );
      await pg.runSQL(`ANALYZE ${schema}.orders`);
   });
   afterAll(async () => {
      await pg.runSQL(`DROP SCHEMA ${schema} CASCADE`);
      await pg.close();
   });

   it("reads pg_attribute's types and collations, and the database default", async () => {
      const answer = await readColumnMetadata({
         connection: pg,
         tablePath: `${schema}.orders`,
         now: NOW,
      });
      expect(answer.status).toBe("answered");
      expect(answer.columns?.map((c) => [c.name, c.nativeType])).toEqual([
         ["id", "integer"],
         ["email", "character varying(40)"],
         ["code", "text"],
      ]);
      expect(answer.columns?.[0].collation).toBeNull();
      expect(answer.columns?.[2].collation).toBe("binary");
      expect(typeof answer.defaultCollation).toBe("string");
      // A column declaring no collation reads the database default's identity.
      expect(answer.columns?.[1].collation).toBe(answer.defaultCollation);
      expect(JSON.stringify(answer)).not.toContain(ROW_VALUE);
   });

   it("estimates rows from reltuples, with a band", async () => {
      const answer = await readTableStats({
         connection: pg,
         tablePath: `${schema}.orders`,
         now: NOW,
      });
      expect(answer).toMatchObject({
         status: "answered",
         method: "catalog",
         rowCount: 500,
         lastModified: null,
      });
      expect(answer.rowCountBand?.low).toBeLessThanOrEqual(500);
      expect(answer.rowCountBand?.high).toBeGreaterThanOrEqual(500);
      expect(answer.bytes).toBeGreaterThan(0);
   });

   it("throws a not-found for a table that is not there", async () => {
      await expect(
         readTableStats({ connection: pg, tablePath: `${schema}.nope` }),
      ).rejects.toBeInstanceOf(TableNotFoundError);
   });
});
