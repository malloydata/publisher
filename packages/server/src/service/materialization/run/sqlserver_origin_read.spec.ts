// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { ExtractDescribedColumn } from "../../extracts/extract_types";
import type { PlannedExtract } from "../domain/extract_generation";
import { sqlserverOriginRead } from "./sqlserver_origin_read";

const planned = {
   queryName: "orders_extract",
   modelPath: "a.malloy",
   line: 3,
   originConnection: "mssql",
   sql: "SELECT 1",
   columns: [
      { name: "id", type: "number" },
      { name: "amount", type: "number" },
      { name: "fee", type: "number" },
      { name: "big", type: "number" },
      { name: "wide", type: "number" },
      { name: "ratio", type: "number" },
      { name: "at", type: "timestamp" },
      { name: "legacy_at", type: "timestamp" },
      { name: "zoned", type: "timestamptz" },
      { name: "day", type: "date" },
      { name: "name", type: "string" },
   ],
} as unknown as PlannedExtract;

const described = (
   [
      ["id", "int"],
      ["amount", "decimal(38,10)"],
      ["fee", "money"],
      ["big", "bigint"],
      ["wide", "decimal(38,0)"],
      ["ratio", "float"],
      ["at", "datetime2(7)"],
      ["legacy_at", "smalldatetime"],
      ["zoned", "datetimeoffset(7)"],
      ["day", "date"],
      ["name", "nvarchar(20)"],
   ] as const
).map(
   ([name, originType]): ExtractDescribedColumn => ({
      name,
      originType,
      strings: [],
   }),
);

describe("sqlserverOriginRead", () => {
   it("renders what the connector would round as exact text, and checks sub-microsecond digits", () => {
      const read = sqlserverOriginRead(planned, described);
      expect(read.wrap(planned.sql)).toBe(
         `SELECT __o."id" AS "id", CONVERT(nvarchar(64), __o."amount") AS "amount", CONVERT(nvarchar(64), __o."fee", 2) AS "fee", CONVERT(nvarchar(64), __o."big") AS "big", CASE WHEN NOT (__o."wide" > 9223372036854775807 OR __o."wide" < -9223372036854775808) THEN CONVERT(nvarchar(64), __o."wide") END AS "wide", __o."ratio" AS "ratio", CONVERT(nvarchar(40), __o."at", 126) AS "at", CONVERT(nvarchar(40), __o."legacy_at", 126) AS "legacy_at", CONVERT(nvarchar(40), __o."zoned", 126) AS "zoned", CONVERT(nchar(10), __o."day", 23) AS "day", __o."name" AS "name", ` +
            `CASE WHEN (__o."wide" > 9223372036854775807 OR __o."wide" < -9223372036854775808) THEN 0 ELSE 1 END AS "__publisher_check_0", ` +
            `CASE WHEN (__o."wide" > 9223372036854775807 OR __o."wide" < -9223372036854775808) THEN CONVERT(nvarchar(64), __o."wide") END AS "__publisher_witness_0", ` +
            `CASE WHEN DATEPART(nanosecond, __o."at") % 1000 <> 0 THEN 0 ELSE 1 END AS "__publisher_check_1", ` +
            `CASE WHEN DATEPART(nanosecond, __o."at") % 1000 <> 0 THEN CONVERT(nvarchar(40), __o."at", 126) END AS "__publisher_witness_1", ` +
            `CASE WHEN DATEPART(nanosecond, __o."zoned") % 1000 <> 0 THEN 0 ELSE 1 END AS "__publisher_check_2", ` +
            `CASE WHEN DATEPART(nanosecond, __o."zoned") % 1000 <> 0 THEN CONVERT(nvarchar(40), __o."zoned", 126) END AS "__publisher_witness_2" FROM (\nSELECT 1\n) AS __o`,
      );
      expect(read.checks).toEqual([
         "__publisher_check_0",
         "__publisher_check_1",
         "__publisher_check_2",
      ]);
      expect(read.witnesses).toEqual({
         __publisher_check_0: "__publisher_witness_0",
         __publisher_check_1: "__publisher_witness_1",
         __publisher_check_2: "__publisher_witness_2",
      });
   });

   it("fails the build on a value the copy cannot hold, naming it", () => {
      const read = sqlserverOriginRead(planned, described);
      expect(
         read.findings({
            __publisher_check_0: 1,
            __publisher_check_1: 1,
            __publisher_check_2: null,
         }),
      ).toEqual([]);
      const findings = read.findings({
         __publisher_check_0: 0,
         __publisher_witness_0: "9223372036854775808",
         __publisher_check_1: 1,
         __publisher_check_2: 0,
         __publisher_witness_2: "2026-01-02T00:00:00.0000001+00:00",
      });
      expect(findings.map((f) => [f.code, f.message, f.why])).toEqual([
         [
            "extract-precision-lost",
            "orders_extract.wide holds 9223372036854775808 on mssql, a decimal(38,0) past the signed 64-bit range; the extract stores it as a BIGINT",
            "an extract must hold every value exactly, and a BIGINT holds the signed 64-bit range",
         ],
         [
            "extract-precision-lost",
            "orders_extract.zoned holds 2026-01-02T00:00:00.0000001+00:00 on mssql, a datetimeoffset(7) with a digit past the microsecond; the extract stores timestamps to the microsecond",
            "an extract must hold every value exactly, and a microsecond timestamp cannot hold a 100-nanosecond digit",
         ],
      ]);
      expect(findings[0]).toMatchObject({
         severity: "error",
         location: { file: "a.malloy", line: 3, queryName: "orders_extract" },
         fix: [],
      });
   });

   it("wraps a delta bounded on the planned SQL, its WITH hoisted", () => {
      const read = sqlserverOriginRead(planned, described);
      const delta =
         'WITH __stage0 AS (SELECT 1 AS "id"),\n__d AS (\nSELECT base."id" AS "id" FROM __stage0 AS base\n)\nSELECT * FROM __d WHERE "id" >= 1';
      expect(read.wrap(delta)).toStartWith(
         'WITH __stage0 AS (SELECT 1 AS "id"),\n__d AS (\nSELECT base."id" AS "id" FROM __stage0 AS base\n),\n__o AS (\nSELECT * FROM __d WHERE "id" >= 1\n)\nSELECT __o."id" AS "id",',
      );
      expect(read.wrap(delta)).toEndWith("FROM __o");
   });
});
