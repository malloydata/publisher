// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { gateColumnTypeExact } from "./gate_policy";
import { exactNumberType, givensRenderAsDouble } from "./number_given_literal";

describe("a number given the destination would compare as a double", () => {
   it("an integer literal of up to 38 digits is read exactly", () => {
      for (const value of [
         0,
         -7,
         9007199254740992,
         "12345678901234567890123456789012345670",
         "-99999999999999999999999999999999999999",
         12345678901234567890n,
      ]) {
         expect(givensRenderAsDouble({ G: value }), String(value)).toBe(false);
      }
   });

   it("a fraction, an exponent, or more than 38 digits is not", () => {
      for (const value of [
         0.1,
         1e21,
         Number("12345678901234567890123456789012345670"),
         1e-7,
         "7.0",
         "1e2",
         "1.2345678901234568e37",
         "100000000000000000000000000000000000000",
      ]) {
         expect(givensRenderAsDouble({ G: value }), String(value)).toBe(true);
      }
   });

   it("reads a list's members, and ignores what is not a number", () => {
      expect(givensRenderAsDouble({ G: [1, 2, 0.5] })).toBe(true);
      expect(givensRenderAsDouble({ G: [1, 2] })).toBe(false);
      expect(
         givensRenderAsDouble({ S: "east", B: true, D: "2024-01-01", N: null }),
      ).toBe(false);
      expect(givensRenderAsDouble(undefined)).toBe(false);
   });

   it("an exact number type is a decimal or an integer, never a float or a string", () => {
      for (const t of [
         "DECIMAL(38,0)",
         "NUMERIC",
         "BIGINT",
         "INTEGER",
         "SMALLINT",
         "TINYINT",
         "UBIGINT",
         "HUGEINT",
         "STRUCT(a BIGINT)",
      ]) {
         expect(exactNumberType(t), t).toBe(true);
      }
      for (const t of [
         "DOUBLE",
         "FLOAT",
         "REAL",
         "VARCHAR",
         "INTERVAL",
         "DATE",
      ]) {
         expect(exactNumberType(t), t).toBe(false);
      }
   });
});

describe("a stored copy of a fixed-width character column", () => {
   it("is never a gate-exact column, whatever its stored type", () => {
      for (const nativeType of [
         "character(6)",
         "char(6)",
         "bpchar",
         "nchar(4)",
         "CHARACTER(10)",
      ]) {
         expect(
            gateColumnTypeExact("VARCHAR", { dialect: "postgres", nativeType }),
            nativeType,
         ).toBe(false);
      }
   });

   it("a varying one still is", () => {
      for (const nativeType of [
         "character varying(6)",
         "varchar(6)",
         "text",
         "char varying",
         "nvarchar(4)",
      ]) {
         expect(
            gateColumnTypeExact("VARCHAR", { dialect: "postgres", nativeType }),
            nativeType,
         ).toBe(true);
      }
   });
});
