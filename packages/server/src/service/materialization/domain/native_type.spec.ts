// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { duckdbDecimal, spelledNative } from "./native_type";

describe("spelledNative", () => {
   // Content addresses hash this spelling: a change here rebuilds every
   // stored table, so each output is pinned byte for byte.
   it.each([
      ["numeric(12, 4)", "NUMERIC(12,4)"],
      ["  double   precision ", "DOUBLE PRECISION"],
      ["character varying ( 20 )", "CHARACTER VARYING(20)"],
      ["STRUCT(a INTEGER, b VARCHAR)[]", "STRUCT(A INTEGER,B VARCHAR)[]"],
      ["timestamp\twith\ntime zone", "TIMESTAMP WITH TIME ZONE"],
      ["ARRAY<STRING>", "ARRAY<STRING>"],
      ["", ""],
   ])("spells %j as %j", (type, spelled) => {
      expect(spelledNative(type)).toBe(spelled);
   });
});

describe("duckdbDecimal", () => {
   it("reads DuckDB's own DECIMAL(p,s) spelling only", () => {
      expect(duckdbDecimal("DECIMAL(18,2)")).toEqual({
         precision: 18,
         scale: 2,
      });
      expect(duckdbDecimal("DECIMAL(18, 2)")).toBeUndefined();
      expect(duckdbDecimal("decimal(18,2)")).toBeUndefined();
      expect(duckdbDecimal("DECIMAL(18)")).toBeUndefined();
      expect(duckdbDecimal(undefined)).toBeUndefined();
   });
});
