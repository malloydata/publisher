// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { PlannedExtract } from "../materialization/domain/extract_generation";
import { namedValue, trinoOriginRead } from "./trino_origin_read";

const planned = {
   queryName: "orders_extract",
   modelPath: "orders.malloy",
   line: 3,
   originConnection: "tr",
   sql: "SELECT * FROM tpch.tiny.orders",
   columns: [],
} as unknown as PlannedExtract;

const col = (name: string, originType: string) => ({
   name,
   originType,
   strings: [],
});

describe("the Trino staged read", () => {
   it("projects every column by name and type, moving a zoned timestamp to UTC at any depth", () => {
      const read = trinoOriginRead(planned, [
         col("id", "bigint"),
         col("at", "timestamp(3) with time zone"),
         col("ats", "array(timestamp(6) with time zone)"),
         col("r", "row(k varchar, at timestamp(3) with time zone)"),
         col("plain", "row(k varchar)"),
      ]);
      expect(read.checks).toEqual([]);
      expect(read.wrap(planned.sql)).toBe(
         'SELECT __o."id" AS "id", (__o."at" AT TIME ZONE \'UTC\') AS "at", ' +
            'transform(__o."ats", __e0 -> (__e0 AT TIME ZONE \'UTC\')) AS "ats", ' +
            'CAST(CASE WHEN __o."r" IS NULL THEN NULL ELSE CAST(ROW(__o."r"."k", (__o."r"."at" AT TIME ZONE \'UTC\')) AS row("k" varchar, "at" timestamp(3) with time zone)) END AS row("k" varchar, "at" timestamp(3) with time zone)) AS "r", ' +
            'CAST(__o."plain" AS row("k" varchar)) AS "plain" FROM (\nSELECT * FROM tpch.tiny.orders\n) AS __o',
      );
   });

   it("adds a check per column that may hold a digit past the microsecond, and fails on its first value", () => {
      const read = trinoOriginRead(planned, [
         col("ts", "timestamp(9)"),
         col("tz", "timestamp(12) with time zone"),
         col("t", "time(9)"),
         col("ok", "timestamp(6)"),
         col("arr", "array(timestamp(9))"),
      ]);
      expect(read.checks).toEqual([
         "__publisher_sub_us_0",
         "__publisher_sub_us_1",
         "__publisher_sub_us_2",
         "__publisher_sub_us_3",
      ]);
      expect(read.wrap(planned.sql)).toContain(
         'CASE WHEN __o."ts" <> CAST(__o."ts" AS timestamp(6)) THEN CAST(__o."ts" AS varchar) END AS "__publisher_sub_us_0"',
      );
      expect(read.wrap(planned.sql)).toContain(
         'CAST(__o."tz" AS timestamp(6) with time zone)',
      );
      expect(read.wrap(planned.sql)).toContain('CAST(__o."t" AS time(6))');
      expect(read.wrap(planned.sql)).toContain(
         'any_match(__o."arr", __e0 -> __e0 <> CAST(__e0 AS timestamp(6)))',
      );
      expect(read.findings({})).toEqual([]);
      expect(
         read.findings({
            __publisher_sub_us_0: "2020-01-01 00:00:00.123456789",
            __publisher_sub_us_3: "2020-01-01 00:00:00.000000001",
         }),
      ).toEqual([
         {
            code: "extract-precision-lost",
            severity: "error",
            location: {
               file: "orders.malloy",
               line: 3,
               queryName: "orders_extract",
               column: "ts",
            },
            message:
               "orders_extract.ts holds 2020-01-01 00:00:00.123456789 on tr, a timestamp(9) with a digit past the microsecond; the extract stores timestamps to the microsecond",
            why: "an extract must hold every value exactly, and its timestamps hold microseconds",
            fix: [
               {
                  requiresConfirmation: true,
                  note: "rounds to the microsecond at the origin",
                  edits: [
                     {
                        kind: "set_query_column",
                        queryName: "orders_extract",
                        column: "ts",
                        expression: 'ts::"timestamp(6)"',
                     },
                  ],
               },
            ],
         },
         expect.objectContaining({
            location: expect.objectContaining({ column: "arr" }),
            fix: [],
         }),
      ]);
   });

   it("names a check apart from any output column", () => {
      const read = trinoOriginRead(planned, [
         col("__publisher_sub_us_0", "timestamp(9)"),
      ]);
      expect(read.checks).toEqual(["___publisher_sub_us_0"]);
   });

   it("reads the SQL as it is when nothing was described", () => {
      expect(trinoOriginRead(planned).wrap(planned.sql)).toBe(planned.sql);
   });
});

describe("the Trino row stream's values", () => {
   const sig = (
      rawType: string,
      args: { kind: string; value: unknown }[] = [],
   ) => ({
      rawType,
      arguments: args,
   });
   const field = (name: string | undefined, typeSignature: unknown) => ({
      kind: "NAMED_TYPE",
      value: {
         ...(name !== undefined ? { fieldName: { name } } : {}),
         typeSignature,
      },
   });

   it("names a row's fields from its type signature, at any depth, whatever the names hold", () => {
      const item = sig("row", [
         field("a, b", sig("varchar")),
         field("tags", sig("array", [{ kind: "TYPE", value: sig("bigint") }])),
      ]);
      const list = sig("array", [{ kind: "TYPE", value: item }]);
      expect(namedValue([["x", ["9223372036854775807"]], null], list)).toEqual([
         { "a, b": "x", tags: ["9223372036854775807"] },
         null,
      ]);
      expect(namedValue(null, item)).toBeNull();
      expect(namedValue("2026-01-01", sig("date"))).toBe("2026-01-01");
   });

   it("refuses a row field with no name", () => {
      expect(() =>
         namedValue([1], sig("row", [field(undefined, sig("integer"))])),
      ).toThrow("no name");
   });
});
