// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { freshnessWindowSeconds } from "./freshness";
import {
   deltaSql,
   markSql,
   watermarkLookback,
   watermarkType,
} from "./extract_watermark";
import { watermarkLiteralSql as watermarkLiteral } from "../run/warehouse_sql";
import { capabilitiesOf } from "./dialect";

const naiveTimestampExact = (d: string) =>
   capabilitiesOf(d).naiveWatermarkExact;

const look = (type: string, exact: boolean, lookback?: string) =>
   watermarkLookback(type, exact, lookback, freshnessWindowSeconds);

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
      for (const d of ["postgres", "standardsql", "snowflake", "duckdb"]) {
         expect(naiveTimestampExact(d)).toBe(true);
      }
      expect(naiveTimestampExact("mysql")).toBe(false);
   });
});

describe("the mark and the delta", () => {
   it("subtracts a numeric lookback in the column's units, as text", () => {
      expect(markSql("t", 7, "id", "number", { number: "100" })).toBe(
         'SELECT (max("id") - 100)::VARCHAR AS mark FROM t AT (VERSION => 7)',
      );
      expect(markSql("t", 7, "ts", "timestamptz", { seconds: 60 })).toContain(
         "INTERVAL (60) SECOND",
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

   it("keeps every NULL watermark in the delta", () => {
      expect(deltaSql("SELECT 1", '"wm"', "5")).toBe(
         'SELECT * FROM (SELECT 1) AS __d WHERE "wm" IS NULL OR "wm" >= 5',
      );
      expect(deltaSql("SELECT 1", '"wm"', undefined)).toBe("SELECT 1");
   });
});
