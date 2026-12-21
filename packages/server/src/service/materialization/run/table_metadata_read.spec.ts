// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { PostgresConnection } from "@malloydata/db-postgres";
import { TableNotFoundError } from "../../../errors";
import { readColumnCollations, readTableStats } from "./table_metadata_read";
import { TOO_MANY_FIELD_PATHS } from "../../connections/types/types";
import { bigqueryTableGetColumns } from "../domain/collation";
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
      const answer = await readColumnCollations({
         connection: duckdb,
         tablePath: `${S}.orders`,
         now: NOW,
      });
      expect(answer).toEqual({
         method: "catalog",
         asOf: "2026-11-28T12:00:00.000Z",
         relationKind: "table",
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
         readColumnCollations({ connection: duckdb, tablePath: `${S}.nope` }),
      ).rejects.toBeInstanceOf(TableNotFoundError);
   });

   it("declined a count, answers DuckDB's row-group estimate with a band from 0", async () => {
      const answer = await readTableStats({
         connection: duckdb,
         tablePath: `${S}.orders`,
         countRows: false,
         now: NOW,
      });
      expect(answer).toEqual({
         status: "answered",
         resource: `${S}.orders`,
         method: "catalog",
         asOf: "2026-11-28T12:00:00.000Z",
         rowCount: 3,
         rowCountBand: { low: 0, high: 3 },
         bytes: null,
         lastModified: null,
      });
      expect(JSON.stringify(answer)).not.toContain(ROW_VALUE);
   });

   it("keeps the estimate at or above the live rows after a delete, where the count is exact", async () => {
      await duckdb.runSQL(
         `CREATE TABLE ${S}.shrinking AS SELECT i AS id FROM range(1000) t(i)`,
      );
      await duckdb.runSQL(`DELETE FROM ${S}.shrinking WHERE id % 2 = 0`);
      const estimated = await readTableStats({
         connection: duckdb,
         tablePath: `${S}.shrinking`,
         countRows: false,
      });
      const counted = await readTableStats({
         connection: duckdb,
         tablePath: `${S}.shrinking`,
      });
      expect(counted).toMatchObject({ method: "counted", rowCount: 500 });
      expect(estimated).toMatchObject({
         method: "catalog",
         rowCount: 1000,
         rowCountBand: { low: 0, high: 1000 },
      });
   });

   it("declined a count, answers a view unsupported, as the count does", async () => {
      await duckdb.runSQL(
         `CREATE VIEW ${S}.orders_v AS SELECT id FROM ${S}.orders`,
      );
      const answer = await readTableStats({
         connection: duckdb,
         tablePath: `${S}.orders_v`,
         countRows: false,
      });
      expect(answer).toMatchObject({
         status: "unsupported",
         reason: "Stats are not read for a view",
      });
   });

   it("declined a count, answers unsupported for a table DuckDB does not store itself", async () => {
      // An attached catalog of another type stands in as a row the estimate
      // read does not admit: the stub answers no row, as DuckDB does for it.
      const { connection, sent } = stubConnection("duckdb", [
         [/duckdb_views\(\)/, [{ tables: 1, views: 0 }]],
         [/estimated_size/, []],
      ]);
      const answer = await readTableStats({
         connection,
         tablePath: "lite.main.t",
         countRows: false,
      });
      expect(answer).toMatchObject({ status: "unsupported" });
      expect(answer.reason).toContain("DuckDB's own storage");
      expect(sent.some((s) => /count\(\*\) AS n FROM/.test(s))).toBe(false);
      expect(sent.find((s) => s.includes("estimated_size"))).toContain(
         "type IN ('duckdb', 'motherduck')",
      );
   });
});

describe("a dialect whose metadata is not read", () => {
   it("answers unsupported stats, and collationUnsupported, with method and asOf", async () => {
      const { connection, sent } = stubConnection("mysql", []);
      const stats = await readTableStats({
         connection,
         connectionType: "mysql",
         tablePath: "db.t",
         now: NOW,
      });
      expect(stats).toMatchObject({
         status: "unsupported",
         resource: "db.t",
         method: "catalog",
         asOf: "2026-11-28T12:00:00.000Z",
      });
      expect(stats.reason).toContain("mysql connections");
      const collations = await readColumnCollations({
         connection,
         connectionType: "mysql",
         tablePath: "db.t",
         now: NOW,
      });
      expect(collations).toEqual({
         method: "catalog",
         asOf: "2026-11-28T12:00:00.000Z",
         collationUnsupported: "Collations are not read for mysql connections",
      });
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
      const answer = await readColumnCollations({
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
      const metadata = await readColumnCollations({
         connection,
         tablePath: "proj.sales.orders",
         now: NOW,
      });
      expect(metadata).toEqual({
         method: "catalog",
         asOf: "2026-11-28T12:00:00.000Z",
         relationKind: "table",
         // Not the catalog a build reads, so a proxy's simulation does not
         // trust it.
         collationRead: "table_metadata",
         columns: [
            { name: "id", nativeType: "INT64", collation: null },
            {
               name: "email",
               nativeType: "STRING",
               collation: "bigquery:und:ci",
            },
            { name: "code", nativeType: "STRING(4)", collation: "binary" },
            // An ARRAY<STRING> carries its elements' collation.
            { name: "tags", nativeType: "ARRAY<STRING>", collation: "binary" },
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

   it("does not fall back to tables.get when the catalog read failed for a passing reason", async () => {
      const reset = Object.assign(new Error("socket hang up"), {
         code: "ECONNRESET",
      });
      let gets = 0;
      const bigQuery = {
         dataset: () => ({
            table: () => ({
               async getMetadata() {
                  gets++;
                  return [
                     {
                        type: "TABLE",
                        schema: { fields: [{ name: "email", type: "STRING" }] },
                     },
                  ];
               },
            }),
         }),
      };
      const { connection } = stubConnection("standardsql", [[/./, reset]], {
         bigQuery,
      });
      const metadata = await readColumnCollations({
         connection,
         tablePath: "proj.sales.orders",
         now: NOW,
      });
      // Its kind still reads, so a proxy reads the failure as one to ask
      // again (`host_read_failed`), not as an answer that proves nothing.
      expect(gets).toBe(1);
      expect(metadata.relationKind).toBe("table");
      expect(metadata.collationRead).toBeUndefined();
      expect(metadata.collationUnsupported).toBe(
         "The catalog's column read failed",
      );
   });
   it("says what the relation is, and reports a view's columns typed with no collation", async () => {
      const kindOf = (type: string) => ({
         dataset: () => ({
            table: () => ({ getMetadata: async () => [{ type }] }),
         }),
      });
      const read = (type: string) => {
         const { connection, sent } = stubConnection(
            "standardsql",
            [
               [/data_type FROM/, columns],
               [/collation_name FROM/, collations],
            ],
            { bigQuery: kindOf(type) },
         );
         return readColumnCollations({
            connection,
            tablePath: "proj.sales.orders",
            now: NOW,
         }).then((answer) => ({ answer, sent }));
      };
      for (const type of ["TABLE", "SNAPSHOT", "CLONE"]) {
         const { answer } = await read(type);
         expect(answer.relationKind).toBe("table");
         expect(answer.collationUnsupported).toBeUndefined();
      }
      for (const [type, kind, words] of [
         ["VIEW", "view", "a view"],
         ["MATERIALIZED_VIEW", "materialized_view", "a materialized view"],
         ["EXTERNAL", "foreign_table", "an external table"],
      ] as const) {
         const { answer, sent } = await read(type);
         expect(answer).toEqual({
            method: "catalog",
            asOf: "2026-11-28T12:00:00.000Z",
            relationKind: kind,
            columns: [
               { name: "id", nativeType: "INT64" },
               { name: "email", nativeType: "STRING" },
            ],
            collationUnsupported: `Collations are not read for ${words}`,
         });
         expect(sent.some((s) => s.includes("COLUMN_FIELD_PATHS"))).toBe(false);
      }
   });

   it("lists each field below a STRUCT by dotted path, with its own collation", async () => {
      const nested: Rows = [
         { table_name: "orders", column_name: "id", data_type: "INT64" },
         {
            table_name: "orders",
            column_name: "req",
            data_type: "STRUCT<url STRING, q STRUCT<term STRING>>",
         },
      ];
      const fieldPaths: Rows = [
         { field_path: "id", data_type: "INT64", collation_name: "NULL" },
         {
            field_path: "req",
            data_type: "STRUCT<url STRING, q STRUCT<term STRING>>",
            collation_name: "NULL",
         },
         { field_path: "req.url", data_type: "STRING", collation_name: "NULL" },
         {
            field_path: "req.q",
            data_type: "STRUCT<term STRING>",
            collation_name: "NULL",
         },
         {
            field_path: "req.q.term",
            data_type: "STRING",
            collation_name: "und:ci",
         },
      ];
      const { connection, sent } = stubConnection("standardsql", [
         [/COLUMN_FIELD_PATHS/, fieldPaths],
         [/data_type FROM/, nested],
         [
            /collation_name FROM/,
            nested.map((c) => ({ ...c, collation_name: "NULL" })),
         ],
      ]);
      const answer = await readColumnCollations({
         connection,
         tablePath: "proj.sales.orders",
         now: NOW,
      });
      expect(answer.collationRead).toBe("information_schema");
      expect(answer.columns).toEqual([
         { name: "id", nativeType: "INT64", collation: null },
         {
            name: "req",
            nativeType: "STRUCT<url STRING, q STRUCT<term STRING>>",
            collation: null,
         },
         { name: "req.url", nativeType: "STRING", collation: "binary" },
         { name: "req.q", nativeType: "STRUCT<term STRING>", collation: null },
         {
            name: "req.q.term",
            nativeType: "STRING",
            collation: "bigquery:und:ci",
         },
      ]);
      expect(sent.filter((q) => q.includes("COLUMN_FIELD_PATHS"))).toEqual([
         "SELECT field_path, data_type, collation_name FROM `proj`.`sales`.INFORMATION_SCHEMA.COLUMN_FIELD_PATHS WHERE table_name = 'orders'",
      ]);
   });

   it("reports no collations for a table with a STRUCT whose fields did not read", async () => {
      const { connection } = stubConnection("standardsql", [
         [/COLUMN_FIELD_PATHS/, new Error("Access Denied")],
         [
            /data_type FROM/,
            [
               {
                  table_name: "orders",
                  column_name: "req",
                  data_type: "STRUCT<url STRING>",
               },
            ],
         ],
         [
            /collation_name FROM/,
            [
               {
                  table_name: "orders",
                  column_name: "req",
                  collation_name: "NULL",
               },
            ],
         ],
      ]);
      const answer = await readColumnCollations({
         connection,
         tablePath: "proj.sales.orders",
         now: NOW,
      });
      expect(answer.collationUnsupported).toBe(
         "The catalog's field path read failed",
      );
      expect(answer.collationRead).toBeUndefined();
   });

   it("says a table has too many fields to read, apart from a read that failed", async () => {
      const paths = Array.from({ length: 100_000 }, (_, i) => ({
         field_path: `req.f${i}`,
         data_type: "STRING",
         collation_name: "NULL",
      }));
      const { connection } = stubConnection("standardsql", [
         [/COLUMN_FIELD_PATHS/, paths],
         [
            /data_type FROM/,
            [
               {
                  table_name: "orders",
                  column_name: "req",
                  data_type: "STRUCT<url STRING>",
               },
            ],
         ],
         [
            /collation_name FROM/,
            [
               {
                  table_name: "orders",
                  column_name: "req",
                  collation_name: "NULL",
               },
            ],
         ],
      ]);
      const answer = await readColumnCollations({
         connection,
         tablePath: "proj.sales.orders",
         now: NOW,
      });
      // Reading it again gives the same answer, so a proxy labels it so.
      expect(answer.collationUnsupported).toBe(TOO_MANY_FIELD_PATHS);
      expect(answer.collationRead).toBeUndefined();
   });

   it("lists a STRUCT's fields from tables.get when the catalog is refused", async () => {
      const refused = Object.assign(new Error("Access Denied"), { code: 403 });
      const bigQuery = {
         dataset: () => ({
            table: () => ({
               getMetadata: async () => [
                  {
                     type: "TABLE",
                     schema: {
                        fields: [
                           {
                              name: "hits",
                              type: "RECORD",
                              mode: "REPEATED",
                              fields: [
                                 {
                                    name: "page",
                                    type: "STRING",
                                    collation: "und:ci",
                                 },
                              ],
                           },
                        ],
                     },
                  },
               ],
            }),
         }),
      };
      const { connection } = stubConnection("standardsql", [[/./, refused]], {
         bigQuery,
      });
      const answer = await readColumnCollations({
         connection,
         tablePath: "proj.sales.orders",
         now: NOW,
      });
      expect(answer.collationRead).toBe("table_metadata");
      expect(answer.columns).toEqual([
         {
            name: "hits",
            nativeType: "ARRAY<STRUCT<page STRING>>",
            collation: null,
         },
         {
            name: "hits.page",
            nativeType: "STRING",
            collation: "bigquery:und:ci",
         },
      ]);
   });

   /** A BigQuery client whose `tables.get` answers `resource`, counting calls. */
   function countingTableGet(resource: Record<string, unknown>) {
      const calls = { count: 0 };
      return {
         calls,
         bigQuery: {
            dataset: () => ({
               table: () => ({
                  async getMetadata() {
                     calls.count++;
                     return [resource];
                  },
               }),
            }),
         },
      };
   }

   it("types a view's columns from tables.get when the catalog is refused, reading it once", async () => {
      const refused = Object.assign(new Error("Access Denied"), { code: 403 });
      const { calls, bigQuery } = countingTableGet({
         type: "VIEW",
         schema: {
            fields: [
               { name: "id", type: "INTEGER" },
               { name: "email", type: "STRING", collation: "und:ci" },
            ],
         },
      });
      const { connection } = stubConnection("standardsql", [[/./, refused]], {
         bigQuery,
      });
      const answer = await readColumnCollations({
         connection,
         tablePath: "proj.sales.orders",
         now: NOW,
      });
      expect(answer).toEqual({
         method: "catalog",
         asOf: "2026-11-28T12:00:00.000Z",
         relationKind: "view",
         columns: [
            { name: "id", nativeType: "INT64" },
            { name: "email", nativeType: "STRING" },
         ],
         collationUnsupported: "Collations are not read for a view",
      });
      expect(calls.count).toBe(1);
   });

   it("reads tables.get once for a table whose catalog is refused", async () => {
      const refused = Object.assign(new Error("Access Denied"), { code: 403 });
      const { calls, bigQuery } = countingTableGet({
         type: "TABLE",
         schema: { fields: [{ name: "email", type: "STRING" }] },
      });
      const { connection } = stubConnection("standardsql", [[/./, refused]], {
         bigQuery,
      });
      const answer = await readColumnCollations({
         connection,
         tablePath: "proj.sales.orders",
         now: NOW,
      });
      expect(answer.collationRead).toBe("table_metadata");
      expect(answer.relationKind).toBe("table");
      expect(calls.count).toBe(1);
   });

   it("reads no field paths for a table with no STRUCT column", async () => {
      const { bigQuery } = countingTableGet({ type: "TABLE" });
      for (const extra of [
         [],
         [
            {
               table_name: "orders",
               column_name: "ids",
               data_type: "ARRAY<INT64>",
            },
            {
               table_name: "orders",
               column_name: "tags",
               data_type: "ARRAY<STRING>",
            },
         ],
      ]) {
         const { connection, sent } = stubConnection(
            "standardsql",
            [
               [/data_type FROM/, [...columns, ...extra]],
               [
                  /collation_name FROM/,
                  [
                     ...collations,
                     ...extra.map((c) => ({ ...c, collation_name: "NULL" })),
                  ],
               ],
            ],
            { bigQuery },
         );
         const answer = await readColumnCollations({
            connection,
            tablePath: "proj.sales.orders",
            now: NOW,
         });
         expect(answer.collationRead).toBe("information_schema");
         expect(answer.collationUnsupported).toBeUndefined();
         expect(sent.filter((q) => q.includes("COLUMN_FIELD_PATHS"))).toEqual(
            [],
         );
      }
   });

   it("names an external table the same way in its collations and its stats", async () => {
      const refused = Object.assign(new Error("Access Denied"), { code: 403 });
      const { bigQuery } = countingTableGet({ type: "EXTERNAL" });
      const { connection } = stubConnection("standardsql", [[/./, refused]], {
         bigQuery,
      });
      const request = { connection, tablePath: "proj.sales.orders", now: NOW };
      const collations = await readColumnCollations(request);
      const stats = await readTableStats(request);
      expect(collations.relationKind).toBe("foreign_table");
      expect(collations.collationUnsupported).toBe(
         "Collations are not read for an external table",
      );
      expect(stats).toMatchObject({
         status: "unsupported",
         reason: "Stats are not read for an external table",
      });
   });

   it("reads a tables.get with no type as a table for stats, and as unread for collations", async () => {
      const refused = Object.assign(new Error("Access Denied"), { code: 403 });
      const { bigQuery } = countingTableGet({
         numRows: "5",
         schema: { fields: [{ name: "email", type: "STRING" }] },
      });
      const { connection } = stubConnection("standardsql", [[/./, refused]], {
         bigQuery,
      });
      const request = { connection, tablePath: "proj.sales.orders", now: NOW };
      const collations = await readColumnCollations(request);
      expect(collations.relationKind).toBeUndefined();
      expect(collations.collationRead).toBe("table_metadata");
      expect(await readTableStats(request)).toMatchObject({
         status: "answered",
         rowCount: 5,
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
         "SELECT row_count, size_bytes, last_modified_time, type FROM `sales`.__TABLES__ WHERE table_id = 'orders'",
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
      const metadata = await readColumnCollations({
         connection,
         tablePath: "DB.PUBLIC.ORDERS",
         now: NOW,
      });
      expect(metadata).toMatchObject({
         method: "catalog",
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
         "table_name = 't''y' AND table_schema = 's''x'",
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
      const row = (r: Record<string, unknown>) => [
         { kind: "r", leaves: 1, analyzed: 1, counted: 1, ...r },
      ];
      expect(
         read.read(
            row({
               reltuples: 1000,
               scaled: 1200,
               live: 1100,
               heap: 98304,
               bytes: 98304,
            }),
         ),
      ).toEqual({
         rowCount: 1200,
         rowCountBand: { low: 1000, high: 1200 },
         bytes: 98304,
         lastModified: null,
      });
      // Never analyzed, with pages and no live count: nothing to say.
      expect(
         read.read(
            row({ analyzed: 0, counted: 1, live: 0, heap: 8192, bytes: 8192 }),
         ),
      ).toEqual({ rowCount: null, bytes: 8192, lastModified: null });
      // A partitioned parent, one leaf not analyzed: the collector's count.
      expect(
         read.read(
            row({
               kind: "p",
               leaves: 2,
               analyzed: 1,
               counted: 2,
               reltuples: 10,
               live: 30,
               heap: 16384,
               bytes: 16384,
            }),
         ),
      ).toEqual({
         rowCount: 30,
         rowCountBand: { low: 30, high: 30 },
         bytes: 16384,
         lastModified: null,
      });
      expect(read.read([{ kind: "i" }])).toEqual({ notATable: "index" });
      expect(read.read([{ kind: "S" }])).toEqual({ notATable: "sequence" });
      expect(read.read([{ kind: "v" }])).toEqual({ notATable: "view" });
      expect(read.read([{ kind: "f" }])).toEqual({
         notATable: "foreign table",
      });
      expect(read.read([])).toBe("not_found");
   });

   it("read BigQuery's and Snowflake's views as having no stats", () => {
      expect(
         tableStatsRead("standardsql", ["d", "v"])!.read([
            { row_count: 0, type: 2 },
         ]),
      ).toEqual({ notATable: "view" });
      // BigQuery's own name for it, not Postgres's.
      expect(
         tableStatsRead("standardsql", ["d", "e"])!.read([
            { row_count: 0, type: 3 },
         ]),
      ).toEqual({ notATable: "external table" });
      expect(
         tableStatsRead("snowflake", ["S", "V"])!.read([
            { table_type: "VIEW" },
         ]),
      ).toEqual({ notATable: "view" });
   });
});

describe("BigQuery tables.get types", () => {
   it("spells them as INFORMATION_SCHEMA does", () => {
      expect(
         bigqueryTableGetColumns({
            schema: {
               fields: [
                  {
                     name: "r",
                     type: "RANGE",
                     rangeElementType: { type: "DATE" },
                  },
                  {
                     name: "s",
                     type: "RECORD",
                     fields: [{ name: "a", type: "INTEGER" }],
                  },
                  { name: "n", type: "NUMERIC", precision: "10", scale: "2" },
               ],
            },
         }).columns,
      ).toEqual([
         { name: "r", nativeType: "RANGE<DATE>" },
         { name: "s", nativeType: "STRUCT<a INT64>" },
         { name: "n", nativeType: "NUMERIC(10, 2)" },
      ]);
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
      await pg.runSQL(
         `CREATE TABLE ${schema}.parted (id int) PARTITION BY RANGE (id)`,
      );
      await pg.runSQL(
         `CREATE TABLE ${schema}.parted_a PARTITION OF ${schema}.parted FOR VALUES FROM (0) TO (3000)`,
      );
      await pg.runSQL(
         `CREATE TABLE ${schema}.parted_b PARTITION OF ${schema}.parted FOR VALUES FROM (3000) TO (100000)`,
      );
      await pg.runSQL(
         `INSERT INTO ${schema}.parted SELECT g FROM generate_series(1, 5000) g`,
      );
      await pg.runSQL(`ANALYZE ${schema}.parted`);
      await pg.runSQL(
         `CREATE VIEW ${schema}.v AS SELECT * FROM ${schema}.orders`,
      );
      await pg.runSQL(`CREATE TABLE ${schema}."Mixed" (id int)`);
      await pg.runSQL(`CREATE TABLE ${schema}.lower_only (id int)`);
      await pg.runSQL(`CREATE INDEX idx_orders ON ${schema}.orders (id)`);
      await pg.runSQL(`CREATE SEQUENCE ${schema}.seq1`);
   });
   afterAll(async () => {
      await pg.runSQL(`DROP SCHEMA ${schema} CASCADE`);
      await pg.close();
   });

   it("reads pg_attribute's types and collations, and the database default", async () => {
      const answer = await readColumnCollations({
         connection: pg,
         tablePath: `${schema}.orders`,
         now: NOW,
      });
      expect(answer.collationUnsupported).toBeUndefined();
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

   it("sums a partitioned table's partitions", async () => {
      const answer = await readTableStats({
         connection: pg,
         tablePath: `${schema}.parted`,
      });
      expect(answer).toMatchObject({ status: "answered", rowCount: 5000 });
      expect(answer.bytes).toBeGreaterThan(0);
   });

   it("answers unsupported for a view's, an index's or a sequence's stats", async () => {
      for (const t of ["v", "idx_orders", "seq1"]) {
         const answer = await readTableStats({
            connection: pg,
            tablePath: `${schema}.${t}`,
         });
         expect(answer.status).toBe("unsupported");
      }
      for (const t of ["idx_orders", "seq1"]) {
         const answer = await readColumnCollations({
            connection: pg,
            tablePath: `${schema}.${t}`,
         });
         expect(answer.collationUnsupported).toContain("not read for");
         expect(answer.columns).toBeUndefined();
      }
      expect(
         (
            await readTableStats({
               connection: pg,
               tablePath: `${schema}.idx_orders`,
            })
         ).reason,
      ).toBe("Stats are not read for an index");
   });

   it("folds an unquoted name as Postgres does, and keeps a quoted one", async () => {
      expect(
         (
            await readColumnCollations({
               connection: pg,
               tablePath: `${schema}."Mixed"`,
            })
         ).collationUnsupported,
      ).toBe(undefined);
      expect(
         (
            await readColumnCollations({
               connection: pg,
               tablePath: `${schema}.LOWER_ONLY`,
            })
         ).collationUnsupported,
      ).toBe(undefined);
      await expect(
         readColumnCollations({ connection: pg, tablePath: `${schema}.Mixed` }),
      ).rejects.toBeInstanceOf(TableNotFoundError);
   });

   it("throws a not-found for a table that is not there, or a name that is not one", async () => {
      for (const t of [`${schema}.nope`, `${schema}.orders'); SELECT 1; --`]) {
         await expect(
            readTableStats({ connection: pg, tablePath: t }),
         ).rejects.toBeInstanceOf(TableNotFoundError);
      }
   });
});
