// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   deltaPredicate,
   finiteMaxSql,
   markCap,
   markRule,
   markSql,
   readMarkRule,
   watermarkLookback,
   watermarkType,
} from "./watermark";
import {
   bytewiseWatermarkSql,
   extractDeltaSql as deltaSql,
   nonFiniteWatermarkSql,
   watermarkLiteralSql as watermarkLiteral,
} from "../run/warehouse_sql";
import { subselectFor } from "../subselect";
import { capabilitiesOf } from "./dialect";

const naiveTimestampExact = (d: string) =>
   capabilitiesOf(d).naiveWatermarkExact;

const look = (type: string, exact: boolean, lookback?: string) =>
   watermarkLookback(type, exact, lookback);

describe("watermark types and lookback", () => {
   it("takes a duration on a temporal watermark", () => {
      expect(look("timestamptz", false, "2d")).toEqual({
         lookback: { seconds: 172800 },
      });
      expect(look("date", false)).toEqual({ lookback: {} });
      expect(look("timestamp", false, "100")).toEqual({ problem: "lookback" });
   });

   it("takes a number in its own units on a numeric watermark", () => {
      expect(look("number", false, "100")).toEqual({
         lookback: { number: "100" },
      });
      expect(look("number", false, "2d")).toEqual({ problem: "lookback" });
   });

   it("takes a string only under compare=exact, and no lookback on it", () => {
      expect(look("string", true)).toEqual({ lookback: {} });
      expect(look("string", false)).toEqual({ problem: "type" });
      expect(look("string", true, "2d")).toEqual({ problem: "lookback" });
      expect(look("boolean", false)).toEqual({ problem: "type" });
   });

   it("reads a naive timestamp exactly on the pinned dialects only", () => {
      for (const d of [
         "postgres",
         "standardsql",
         "snowflake",
         "duckdb",
         "mysql",
      ]) {
         expect(naiveTimestampExact(d)).toBe(true);
      }
      expect(naiveTimestampExact("presto")).toBe(false);
   });
});

describe("the mark and the delta", () => {
   it("subtracts a numeric lookback in the column's units, as text", () => {
      expect(
         markSql(
            finiteMaxSql('"id"', "number"),
            "number",
            { number: "100" },
            "FROM t AT (VERSION => 7)",
         ),
      ).toBe(
         `SELECT (max("id") FILTER (WHERE isfinite("id"::DOUBLE)) - 100)::VARCHAR AS mark FROM t AT (VERSION => 7)`,
      );
      expect(
         markSql("TIMESTAMPTZ '2026-01-02 00:00:00+00'", "timestamptz", {
            seconds: 60,
         }),
      ).toBe(
         `SELECT strftime(timezone('UTC', TIMESTAMPTZ '2026-01-02 00:00:00+00') - INTERVAL (60) SECOND, '%Y-%m-%d %H:%M:%S.%f') AS mark`,
      );
   });

   it("writes a timestamptz bound as a UTC instant in each dialect", () => {
      const t = "2026-01-02 03:04:05.000006";
      expect(watermarkLiteral("timestamptz", t, "postgres")).toBe(
         `TIMESTAMPTZ '${t}+00:00'`,
      );
      expect(watermarkLiteral("timestamptz", t, "snowflake")).toBe(
         `'${t} +00:00'::TIMESTAMP_TZ`,
      );
      expect(() => watermarkLiteral("number", "1; DROP", "postgres")).toThrow();
      expect(watermarkLiteral("string", "a\\'b", "standardsql")).toBe(
         "'a\\\\\\'b'",
      );
   });

   it("reads a BigQuery DATETIME as a naive timestamp, with its own literal", () => {
      expect(watermarkType("sql native", "datetime")).toBe("timestamp");
      expect(watermarkType("sql native", "geography")).toBe("sql native");
      expect(watermarkType("timestamp", undefined)).toBe("timestamp");
      const t = "2026-01-02 03:04:05.000006";
      expect(watermarkLiteral("timestamp", t, "standardsql", "datetime")).toBe(
         `DATETIME '${t}'`,
      );
      // A Malloy timestamp on BigQuery is its TIMESTAMP (Malloy's
      // standardsql dialect maps TIMESTAMP to `timestamp`, DATETIME to `sql
      // native`), a UTC instant, written as one.
      expect(watermarkLiteral("timestamp", t, "standardsql")).toBe(
         `TIMESTAMP '${t}+00'`,
      );
      expect(watermarkLiteral("timestamp", t, "standardsql", "timestamp")).toBe(
         `TIMESTAMP '${t}+00'`,
      );
      expect(() =>
         watermarkLiteral("timestamp", "x'", "standardsql", "datetime"),
      ).toThrow();
   });

   it("writes a number mark exactly in the dialect: a BigQuery NUMERIC past INT64 or a float's precision", () => {
      for (const [text, bigquery] of [
         ["12345678901234567890", "NUMERIC '12345678901234567890'"],
         [
            "12345678901234567.123456789",
            "NUMERIC '12345678901234567.123456789'",
         ],
         ["42", "42"],
         ["1.5", "1.5"],
      ]) {
         expect(watermarkLiteral("number", text, "standardsql")).toBe(bigquery);
         expect(watermarkLiteral("number", text, "postgres")).toBe(text);
      }
   });

   it("keeps every NULL watermark in the delta", () => {
      expect(deltaSql("SELECT 1", '"wm"', { from: "5" })).toBe(
         'SELECT * FROM (\nSELECT 1\n) AS __d WHERE ("wm" IS NULL OR "wm" >= 5)',
      );
      expect(deltaSql("SELECT 1", '"wm"', undefined)).toBe("SELECT 1");
      // A trailing comment or terminator cannot swallow the closing paren.
      expect(deltaSql("SELECT 1 -- note;\n;", '"wm"', { from: "5" })).toBe(
         'SELECT * FROM (\nSELECT 1 -- note\n) AS __d WHERE ("wm" IS NULL OR "wm" >= 5)',
      );
   });

   it("reads the delta through the dialect's subselect: SQL Server's WITH is hoisted, not nested", () => {
      const staged =
         "WITH __stage0 AS (SELECT 1 AS wm)\nSELECT wm FROM __stage0";
      expect(
         deltaSql(staged, '"wm"', { from: "5" }, {}, subselectFor("sqlserver")),
      ).toBe(
         'WITH __stage0 AS (SELECT 1 AS wm),\n__d AS (\nSELECT wm FROM __stage0\n)\nSELECT * FROM __d WHERE ("wm" IS NULL OR "wm" >= 5)',
      );
      expect(
         deltaSql(
            "SELECT 1",
            '"wm"',
            { from: "5" },
            {},
            subselectFor("sqlserver"),
         ),
      ).toBe(
         'SELECT * FROM (\nSELECT 1\n) AS __d WHERE ("wm" IS NULL OR "wm" >= 5)',
      );
      expect(
         deltaSql(staged, '"wm"', { from: "5" }, {}, subselectFor("postgres")),
      ).toBe(
         `SELECT * FROM (\n${staged}\n) AS __d WHERE ("wm" IS NULL OR "wm" >= 5)`,
      );
   });

   it("marks over finite values only, and keeps every non-finite watermark in the delta", () => {
      expect(finiteMaxSql('"ts"', "timestamp")).toBe(
         'max("ts") FILTER (WHERE isfinite("ts"))',
      );
      // Over the values at or below the clock: always one the data holds.
      expect(finiteMaxSql('"ts"', "timestamp", "TIMESTAMP '2026-01-02'")).toBe(
         `max("ts") FILTER (WHERE isfinite("ts") AND "ts" <= TIMESTAMP '2026-01-02')`,
      );
      expect(nonFiniteWatermarkSql("number", '"wm"', "postgres")).toBe(
         `"wm"::text IN ('NaN', 'Infinity', '-Infinity')`,
      );
      expect(nonFiniteWatermarkSql("timestamp", '"ts"', "postgres")).toBe(
         'NOT isfinite("ts")',
      );
      expect(nonFiniteWatermarkSql("number", '"wm"', "duckdb")).toBe(
         'NOT isfinite("wm"::DOUBLE)',
      );
      expect(nonFiniteWatermarkSql("timestamp", "`ts`", "standardsql")).toBe(
         undefined,
      );
      expect(nonFiniteWatermarkSql("number", "`wm`", "databricks")).toBe(
         "(isnan(CAST(`wm` AS DOUBLE)) OR abs(CAST(`wm` AS DOUBLE)) = double('Infinity'))",
      );
      expect(nonFiniteWatermarkSql("date", "`d`", "databricks")).toBe(
         undefined,
      );
      expect(nonFiniteWatermarkSql("string", '"s"', "postgres")).toBe(
         undefined,
      );
      expect(
         deltaPredicate(
            '"wm"',
            { from: "5" },
            { nonFinite: 'NOT isfinite("wm")' },
         ),
      ).toBe('("wm" IS NULL OR NOT isfinite("wm") OR "wm" >= 5)');
   });

   it("compares a string watermark bytewise at the origin", () => {
      expect(bytewiseWatermarkSql('"c"', "postgres")).toBe('"c" COLLATE "C"');
      expect(bytewiseWatermarkSql('"C"', "snowflake")).toBe(`COLLATE("C", '')`);
      expect(bytewiseWatermarkSql("`c`", "standardsql")).toBe(
         "COLLATE(`c`, '')",
      );
      expect(bytewiseWatermarkSql('"c"', "duckdb")).toBe('"c"');
      expect(bytewiseWatermarkSql("`c`", "mysql")).toBeUndefined();
      expect(
         deltaPredicate(
            '"c"',
            { from: "'a'" },
            { compared: '"c" COLLATE "C"' },
         ),
      ).toBe(`("c" IS NULL OR "c" COLLATE "C" >= 'a')`);
   });
});

describe("the rule a mark is recorded under", () => {
   const now = new Date("2026-12-09T12:00:00.000Z");

   it("names the cap markCap applies, for each watermark type", () => {
      expect(markRule("timestamptz")).toBe("zoned_clock");
      expect(markCap("timestamptz", now)).toEqual(now);
      for (const type of ["timestamp", "date"]) {
         expect(markRule(type)).toBe("zoneless_clock_minus_12h");
         expect(markCap(type, now)).toEqual(
            new Date("2026-12-09T00:00:00.000Z"),
         );
      }
      for (const type of ["number", "string"]) {
         expect(markRule(type)).toBe("newest_value");
         expect(markCap(type, now)).toBeUndefined();
      }
   });

   it("reads a stored or echoed rule, and anything else as unknown", () => {
      expect(readMarkRule("zoned_clock")).toBe("zoned_clock");
      expect(readMarkRule("zoneless_clock_minus_12h")).toBe(
         "zoneless_clock_minus_12h",
      );
      expect(readMarkRule("newest_value")).toBe("newest_value");
      expect(readMarkRule(undefined)).toBeUndefined();
      expect(readMarkRule(null)).toBeUndefined();
      expect(readMarkRule("unknown")).toBeUndefined();
      expect(readMarkRule("a_later_rule")).toBeUndefined();
   });
});
