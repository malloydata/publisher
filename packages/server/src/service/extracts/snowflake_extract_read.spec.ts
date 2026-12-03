// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A Snowflake extract's read, with no account: the Snowflake SQL it sends,
 * the checks that refuse a build the passthrough would round, and its
 * DuckDB side run in DuckDB over a relation standing in for the
 * passthrough, in the types the passthrough delivers for what the origin
 * sends (NUMBER as DECIMAL or an integer, each timestamp as its
 * microseconds since the epoch).
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { ORIGIN_STATE_CODES } from "./extract_origin_state";
import {
   arrivedTypeProblems,
   finerThanMicroseconds,
   type SnowflakeReadColumn,
   snowflakeExtractRead,
   subMicrosecondCheckSql,
   subMicrosecondFindings,
} from "./snowflake_extract_read";

const COLUMNS: SnowflakeReadColumn[] = [
   { name: "id", originType: "NUMBER(38,0)", duckdbType: "HUGEINT" },
   { name: "amount", originType: "NUMBER(12,2)", duckdbType: "DECIMAL(12,2)" },
   { name: "name", originType: "VARCHAR(100)", duckdbType: "VARCHAR" },
   {
      name: "created_at",
      originType: "TIMESTAMP_NTZ(9)",
      duckdbType: "TIMESTAMP",
   },
   { name: "seen_at", originType: "TIMESTAMP_LTZ(3)", duckdbType: "TIMESTAMP" },
   {
      name: "paid_at",
      originType: "TIMESTAMP_TZ(6)",
      duckdbType: "TIMESTAMP WITH TIME ZONE",
   },
];

const SQL = `SELECT base."id" as "id" FROM D.S.T as base -- a trailing comment;`;
const BODY = `SELECT base."id" as "id" FROM D.S.T as base -- a trailing comment`;

describe("snowflakeExtractRead", () => {
   it("ships every timestamp as its epoch microseconds, and checks each finer than a microsecond", () => {
      expect(finerThanMicroseconds("TIMESTAMP_NTZ(9)")).toBe(true);
      expect(finerThanMicroseconds("TIMESTAMP_LTZ(7)")).toBe(true);
      expect(finerThanMicroseconds("TIMESTAMP_TZ")).toBe(true);
      expect(finerThanMicroseconds("TIMESTAMP_TZ(6)")).toBe(false);
      expect(finerThanMicroseconds("DATE")).toBe(false);
      const read = snowflakeExtractRead(SQL, COLUMNS);
      expect(read.checks).toEqual([
         {
            check: "__extract_sub_us_0",
            column: "created_at",
            originType: "TIMESTAMP_NTZ(9)",
         },
      ]);
      expect(read.originSql).toBe(
         `SELECT q.* EXCLUDE ("created_at", "seen_at", "paid_at"), ` +
            `DATE_PART(EPOCH_MICROSECOND, q."created_at")::NUMBER(18,0) AS "created_at", ` +
            `DATE_PART(EPOCH_MICROSECOND, q."seen_at")::NUMBER(18,0) AS "seen_at", ` +
            `DATE_PART(EPOCH_MICROSECOND, q."paid_at")::NUMBER(18,0) AS "paid_at", ` +
            `IFF(MOD(DATE_PART(NANOSECOND, q."created_at"), 1000) <> 0, TO_VARCHAR(q."created_at", 'YYYY-MM-DD HH24:MI:SS.FF9'), NULL) AS "__extract_sub_us_0" ` +
            // A trailing `--` comment ends at the newline, before the `)`.
            `FROM (\n${BODY}\n) q`,
      );
   });

   it("sends the query as written when nothing is a timestamp, and never names a check after a column", () => {
      expect(snowflakeExtractRead(SQL, COLUMNS.slice(0, 3)).originSql).toBe(
         BODY,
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
      ["created_at", "BIGINT"],
      ["seen_at", "BIGINT"],
      ["paid_at", "DECIMAL(18,0)"],
      ["__extract_sub_us_0", "VARCHAR"],
   ]);

   it("accepts what holds every value: a DECIMAL of the same scale and as many digits, an integer whose range covers 10^p - 1", () => {
      expect(arrivedTypeProblems(COLUMNS, read, exact)).toEqual([]);
      expect(
         arrivedTypeProblems(
            COLUMNS,
            read,
            new Map([
               ...exact,
               ["id", "HUGEINT"],
               ["amount", "DECIMAL(38,2)"],
               ["created_at", "HUGEINT"],
            ]),
         ),
      ).toEqual([]);
      const small: SnowflakeReadColumn[] = [
         { name: "n", originType: "NUMBER(9,0)", duckdbType: "BIGINT" },
      ];
      const smallRead = snowflakeExtractRead(SQL, small);
      for (const arrived of ["INTEGER", "BIGINT", "DECIMAL(9,0)"]) {
         expect(
            arrivedTypeProblems(small, smallRead, new Map([["n", arrived]])),
         ).toEqual([]);
      }
   });

   it("refuses fewer digits, another scale, an integer too narrow, a DOUBLE, and a missing column", () => {
      expect(
         arrivedTypeProblems(
            COLUMNS,
            read,
            new Map([...exact, ["id", "BIGINT"], ["amount", "DECIMAL(10,2)"]]),
         ),
      ).toEqual([
         "id (NUMBER(38,0)) arrived through the passthrough as BIGINT, which does not hold every value of it",
         "amount (NUMBER(12,2)) arrived through the passthrough as DECIMAL(10,2), which does not hold every value of it",
      ]);
      for (const arrived of ["DOUBLE", "DECIMAL(12,4)", "UBIGINT"]) {
         expect(
            arrivedTypeProblems(
               COLUMNS,
               read,
               new Map([...exact, ["amount", arrived], ["id", arrived]]),
            ),
         ).toHaveLength(2);
      }
      const missing = new Map(exact);
      missing.delete("name");
      missing.delete("__extract_sub_us_0");
      expect(arrivedTypeProblems(COLUMNS, read, missing)).toEqual([
         "name is not in what the passthrough read",
         "the check of created_at arrived through the passthrough as nothing, not VARCHAR",
      ]);
   });

   it("refuses a timestamp that arrives as a timestamp at any precision, or as an integer too narrow", () => {
      for (const arrived of [
         "TIMESTAMP_NS",
         "TIMESTAMP",
         "TIMESTAMP_MS",
         "TIMESTAMP WITH TIME ZONE",
         "INTEGER",
      ]) {
         expect(
            arrivedTypeProblems(
               COLUMNS,
               read,
               new Map([...exact, ["created_at", arrived]]),
            ),
         ).toEqual([
            `created_at (TIMESTAMP_NTZ(9)) arrived through the passthrough as ${arrived}, not as its microseconds since the epoch in an integer of 18 digits`,
         ]);
      }
   });
});

describe("the read's DuckDB side, in DuckDB", () => {
   let duckdb: DuckDBConnection;
   const read = snowflakeExtractRead(SQL, COLUMNS);

   beforeAll(async () => {
      duckdb = new DuckDBConnection("duckdb", ":memory:");
      // Not UTC: the rebuild must not depend on the session's zone.
      await duckdb.runSQL("SET TimeZone = 'America/Los_Angeles'");
   });
   afterAll(async () => {
      await duckdb.close();
   });

   /** Epoch microseconds of a UTC wall clock, as Snowflake's DATE_PART(EPOCH_MICROSECOND) gives them. */
   const us = (iso: string, micros = 0) =>
      BigInt(Date.parse(`${iso}Z`)) * 1000n + BigInt(micros);

   /** A relation in the passthrough's types, standing in for snowflake_query(…). */
   async function stage(
      ts: bigint,
      subMicro: string | null,
      name = "passthrough",
   ) {
      await duckdb.runSQL(`CREATE OR REPLACE TABLE ${name} AS SELECT
         45300000000002251870000000000::DECIMAL(38,0) AS id,
         12345678.91::DECIMAL(38,2) AS amount,
         'Acme' AS name,
         ${ts}::BIGINT AS created_at,
         ${ts}::BIGINT AS seen_at,
         ${ts}::DECIMAL(18,0) AS paid_at,
         ${subMicro === null ? "NULL::VARCHAR" : `'${subMicro}'`} AS __extract_sub_us_0`);
   }

   async function stored(ts: bigint) {
      await stage(ts, null);
      const rows = await duckdb.runSQL(
         `SELECT id::VARCHAR AS id, amount::VARCHAR AS amount, typeof(id) AS id_type, typeof(amount) AS amount_type, typeof(created_at) AS ntz_type, typeof(seen_at) AS ltz_type, typeof(paid_at) AS tz_type, strftime(created_at, '%Y-%m-%d %H:%M:%S.%f') AS created_at, strftime(seen_at, '%Y-%m-%d %H:%M:%S.%f') AS seen_at, epoch_us(paid_at)::VARCHAR AS paid_us FROM (${read.select("passthrough")})`,
      );
      return rows.rows[0];
   }

   it("stores each value exactly in its described type, whatever the session's zone", async () => {
      expect(await stored(us("2026-01-15T18:00:00.123", 456))).toEqual({
         id: "45300000000002251870000000000",
         amount: "12345678.91",
         id_type: "HUGEINT",
         amount_type: "DECIMAL(12,2)",
         ntz_type: "TIMESTAMP",
         ltz_type: "TIMESTAMP",
         tz_type: "TIMESTAMP WITH TIME ZONE",
         created_at: "2026-01-15 18:00:00.123456",
         seen_at: "2026-01-15 18:00:00.123456",
         paid_us: String(us("2026-01-15T18:00:00.123", 456)),
      });
   });

   it.each([
      ["9999-12-31T23:59:59.999", 999],
      ["1600-03-01T12:00:00.000", 1],
      ["0001-01-01T00:00:00.000", 0],
   ])(
      "stores %s exactly for NTZ, LTZ and TZ, outside the range nanosecond timestamps hold",
      async (iso, micros) => {
         const t = us(iso, micros);
         const row = await stored(t);
         const wall = `${iso.replace("T", " ")}${String(micros).padStart(3, "0")}`;
         expect(row.created_at).toBe(wall);
         expect(row.seen_at).toBe(wall);
         expect(row.paid_us).toBe(String(t));
      },
   );

   it("finds no sub-microsecond digit when the origin reported none", async () => {
      await stage(us("2026-01-15T18:00:00.000"), null);
      const r = await duckdb.runSQL(
         subMicrosecondCheckSql(read, "passthrough")!,
      );
      expect(
         subMicrosecondFindings(read, r.rows[0], { connectionName: "sf" }),
      ).toEqual([]);
   });

   it("fails the build with extract-precision-lost naming the column, a value, and its cast", async () => {
      await stage(
         us("2026-01-15T10:00:00.123"),
         "2026-01-15 10:00:00.123456789",
      );
      const r = await duckdb.runSQL(
         subMicrosecondCheckSql(read, "passthrough")!,
      );
      const findings = subMicrosecondFindings(
         read,
         r.rows[0],
         {
            connectionName: "sf",
            file: "orders.malloy",
            target: { sourceName: "orders", viewName: "recent" },
         },
         [{ ...COLUMNS[3], code: "created_at" }],
      );
      expect(findings).toEqual([
         {
            code: "extract-precision-lost",
            severity: "error",
            location: {
               file: "orders.malloy",
               sourceName: "orders",
               viewName: "recent",
               column: "created_at",
            },
            message:
               "orders -> recent.created_at holds 2026-01-15 10:00:00.123456789 on sf, a TIMESTAMP_NTZ(9) with a digit past the microsecond; the extract stores timestamps to the microsecond",
            why: "an extract must hold every value exactly, and its timestamps hold microseconds",
            fix: [
               {
                  requiresConfirmation: true,
                  note: "truncates to the microsecond at the origin",
                  edits: [
                     {
                        kind: "set_query_column",
                        sourceName: "orders",
                        viewName: "recent",
                        column: "created_at",
                        expression: 'created_at::"TIMESTAMP_NTZ(6)"',
                     },
                  ],
               },
            ],
         },
      ]);
      // A build failure, never a load finding: the origin-state rule does
      // not apply to it.
      expect(ORIGIN_STATE_CODES.has(findings[0].code)).toBe(false);
   });

   it("has no check statement when the read checks nothing", () => {
      expect(
         subMicrosecondCheckSql(snowflakeExtractRead(SQL, []), "passthrough"),
      ).toBeUndefined();
   });
});
