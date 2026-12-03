// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A Snowflake extract's read, with no account: the Snowflake SQL it sends,
 * the checks that refuse a build the passthrough would round, and its
 * DuckDB side run in DuckDB over a relation standing in for the
 * passthrough, in the types the passthrough is documented to deliver
 * (`NUMBER` as DECIMAL, timestamps as Arrow timestamps).
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   arrivedTypeProblems,
   finerThanMicroseconds,
   type SnowflakeReadColumn,
   snowflakeExtractRead,
   subMicrosecondCheckSql,
   subMicrosecondProblems,
} from "./snowflake_extract_read";

const COLUMNS: SnowflakeReadColumn[] = [
   { name: "id", originType: "NUMBER(38,0)", duckdbType: "DECIMAL(38,0)" },
   { name: "amount", originType: "NUMBER(12,2)", duckdbType: "DECIMAL(12,2)" },
   { name: "name", originType: "VARCHAR(100)", duckdbType: "VARCHAR" },
   {
      name: "created_at",
      originType: "TIMESTAMP_NTZ(9)",
      duckdbType: "TIMESTAMP",
   },
   {
      name: "paid_at",
      originType: "TIMESTAMP_TZ(3)",
      duckdbType: "TIMESTAMP WITH TIME ZONE",
   },
];

const SQL = `SELECT base."id" as "id" FROM D.S.T as base;`;

describe("snowflakeExtractRead", () => {
   it("checks each timestamp declared finer than a microsecond, at the origin", () => {
      expect(finerThanMicroseconds("TIMESTAMP_NTZ(9)")).toBe(true);
      expect(finerThanMicroseconds("TIMESTAMP_LTZ(7)")).toBe(true);
      expect(finerThanMicroseconds("TIMESTAMP_TZ")).toBe(true);
      expect(finerThanMicroseconds("TIMESTAMP_TZ(6)")).toBe(false);
      expect(finerThanMicroseconds("DATE")).toBe(false);
      const read = snowflakeExtractRead(SQL, COLUMNS);
      expect(read.checks).toEqual([
         { check: "__extract_sub_us_0", column: "created_at" },
      ]);
      expect(read.originSql).toBe(
         `SELECT q.*, COALESCE(MOD(DATE_PART(NANOSECOND, q."created_at"), 1000) <> 0, FALSE) AS "__extract_sub_us_0" FROM (SELECT base."id" as "id" FROM D.S.T as base) q`,
      );
   });

   it("sends the query as written when nothing needs a check, and never names a check after a column", () => {
      expect(snowflakeExtractRead(SQL, COLUMNS.slice(0, 3)).originSql).toBe(
         `SELECT base."id" as "id" FROM D.S.T as base`,
      );
      const clash = snowflakeExtractRead(SQL, [
         ...COLUMNS,
         {
            name: "__extract_sub_us_0",
            originType: "VARCHAR(1)",
            duckdbType: "VARCHAR",
         },
      ]);
      expect(clash.checks[0].check).toBe("___extract_sub_us_0");
   });
});

describe("arrivedTypeProblems", () => {
   const read = snowflakeExtractRead(SQL, COLUMNS);
   const exact = new Map([
      ["id", "DECIMAL(38,0)"],
      ["amount", "DECIMAL(12,2)"],
      ["name", "VARCHAR"],
      ["created_at", "TIMESTAMP_NS"],
      ["paid_at", "TIMESTAMP WITH TIME ZONE"],
      ["__extract_sub_us_0", "BOOLEAN"],
   ]);

   it("accepts what holds each value exactly: a DECIMAL of the same scale, an integer at scale 0, a finer timestamp", () => {
      expect(arrivedTypeProblems(COLUMNS, read, exact)).toEqual([]);
      expect(
         arrivedTypeProblems(
            COLUMNS,
            read,
            new Map([
               ...exact,
               ["id", "BIGINT"],
               ["amount", "DECIMAL(38,2)"],
               ["created_at", "TIMESTAMP"],
            ]),
         ),
      ).toEqual([]);
   });

   it("refuses a NUMBER read as a DOUBLE, a coarser timestamp, a zone gained or lost, and a missing column", () => {
      expect(
         arrivedTypeProblems(
            COLUMNS,
            read,
            new Map([
               ...exact,
               ["amount", "DOUBLE"],
               ["created_at", "TIMESTAMP_MS"],
               ["paid_at", "TIMESTAMP"],
            ]),
         ),
      ).toEqual([
         "amount (NUMBER(12,2)) arrived through the passthrough as DOUBLE, which does not hold it exactly as DECIMAL(12,2)",
         "created_at (TIMESTAMP_NTZ(9)) arrived through the passthrough as TIMESTAMP_MS, which does not hold it exactly as TIMESTAMP",
         "paid_at (TIMESTAMP_TZ(3)) arrived through the passthrough as TIMESTAMP, which does not hold it exactly as TIMESTAMP WITH TIME ZONE",
      ]);
      const missing = new Map(exact);
      missing.delete("name");
      missing.delete("__extract_sub_us_0");
      expect(arrivedTypeProblems(COLUMNS, read, missing)).toEqual([
         "name is not in what the passthrough read",
         "the check of created_at arrived through the passthrough as nothing, not BOOLEAN",
      ]);
      expect(
         arrivedTypeProblems(
            COLUMNS,
            read,
            new Map([...exact, ["amount", "DECIMAL(12,4)"]]),
         ),
      ).toHaveLength(1);
   });
});

describe("the read's DuckDB side, in DuckDB", () => {
   let duckdb: DuckDBConnection;
   const read = snowflakeExtractRead(SQL, COLUMNS);

   beforeAll(async () => {
      duckdb = new DuckDBConnection("duckdb", ":memory:");
      await duckdb.runSQL("SET TimeZone = 'UTC'");
   });
   afterAll(async () => {
      await duckdb.close();
   });

   /** A relation in the passthrough's types, standing in for snowflake_query(…). */
   async function stage(subMicro: boolean) {
      await duckdb.runSQL(`CREATE OR REPLACE TABLE passthrough AS SELECT
         4530000000000225187::DECIMAL(38,0) AS id,
         12345678.91::DECIMAL(38,2) AS amount,
         'Acme' AS name,
         '2262-04-10 23:47:16.854775'::TIMESTAMP_NS AS created_at,
         '2026-01-15 10:00:00.123-08:00'::TIMESTAMPTZ AS paid_at,
         ${subMicro} AS __extract_sub_us_0`);
   }

   it("stores every value exactly in its described type, and finds no sub-microsecond digit", async () => {
      await stage(false);
      const rows = await duckdb.runSQL(
         `SELECT id::VARCHAR AS id, amount::VARCHAR AS amount, typeof(id) AS id_type, typeof(amount) AS amount_type, typeof(created_at) AS ts_type, created_at::VARCHAR AS created_at, paid_at::VARCHAR AS paid_at FROM (${read.select("passthrough")})`,
      );
      expect(rows.rows[0]).toEqual({
         id: "4530000000000225187",
         amount: "12345678.91",
         id_type: "DECIMAL(38,0)",
         amount_type: "DECIMAL(12,2)",
         ts_type: "TIMESTAMP",
         created_at: "2262-04-10 23:47:16.854775",
         paid_at: "2026-01-15 18:00:00.123+00",
      });
      const check = subMicrosecondCheckSql(read, "passthrough");
      const r = await duckdb.runSQL(check!);
      expect(subMicrosecondProblems(read, r.rows[0])).toEqual([]);
   });

   it("names the column whose values a microsecond timestamp would round", async () => {
      await stage(true);
      const r = await duckdb.runSQL(
         subMicrosecondCheckSql(read, "passthrough")!,
      );
      expect(subMicrosecondProblems(read, r.rows[0])).toEqual([
         "created_at holds a timestamp with a digit past the microsecond, which DuckDB's timestamp would drop; cast it at the origin to a precision of 6 or less",
      ]);
   });

   it("has no check statement when the read checks nothing", () => {
      expect(
         subMicrosecondCheckSql(snowflakeExtractRead(SQL, []), "passthrough"),
      ).toBeUndefined();
   });
});
