// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   describeKeyType,
   joiningKeySide,
   keyTypeProblem,
   nativeKeyCast,
   recordedKeyType,
} from "./key_type";

describe("keyTypeProblem: whether a key's two sides compare in one type", () => {
   const bigint = { type: "number", numberType: "bigint" };
   it("accepts one Malloy type, number width and native type", () => {
      expect(keyTypeProblem(bigint, { ...bigint })).toBeUndefined();
      expect(
         keyTypeProblem({ type: "date" }, { type: "date" }),
      ).toBeUndefined();
      // A native type is compared only where both sides record one.
      expect(
         keyTypeProblem({ ...bigint, rawType: "BIGINT" }, bigint),
      ).toBeUndefined();
   });
   it("accepts integers of one family, an exact widening", () => {
      const integer = { type: "number", numberType: "integer" };
      expect(keyTypeProblem(bigint, integer)).toBeUndefined();
      expect(keyTypeProblem(integer, bigint)).toBeUndefined();
      expect(
         keyTypeProblem(
            { ...bigint, rawType: "BIGINT" },
            { ...integer, rawType: "SMALLINT" },
         ),
      ).toBeUndefined();
   });
   it("refuses a float, or a decimal by its native type, against an integer", () => {
      expect(
         keyTypeProblem(
            { ...bigint, rawType: "BIGINT" },
            { type: "number", numberType: "bigint", rawType: "DECIMAL(38,0)" },
         ),
      ).toEqual({ problem: "different", proven: true });
      expect(
         keyTypeProblem(
            { type: "number", numberType: "integer", rawType: "NUMERIC(10,0)" },
            { type: "number", numberType: "integer", rawType: "INTEGER" },
         ),
      ).toEqual({ problem: "different", proven: true });
   });
   it("refuses another width, Malloy type or native type, as proven", () => {
      for (const joining of [
         { type: "number", numberType: "float" },
         { type: "string" },
      ]) {
         expect(keyTypeProblem(bigint, joining)).toEqual({
            problem: "different",
            proven: true,
         });
      }
      expect(
         keyTypeProblem(
            { type: "timestamp", rawType: "TIMESTAMP_NTZ" },
            { type: "timestamp", rawType: "TIMESTAMP_TZ" },
         ),
      ).toEqual({ problem: "different", proven: true });
   });
   it("accepts two floats only of one recorded native type", () => {
      const float = { type: "number", numberType: "float" };
      expect(
         keyTypeProblem(
            { ...float, rawType: "FLOAT64" },
            { ...float, rawType: "FLOAT64" },
         ),
      ).toBeUndefined();
      // A DECIMAL(38,0) and a DOUBLE both record `float` on DuckDB.
      for (const [a, b] of [
         [float, float],
         [{ ...float, rawType: "NUMERIC" }, float],
         [
            { ...float, rawType: "NUMERIC" },
            { ...float, rawType: "FLOAT64" },
         ],
      ]) {
         expect(keyTypeProblem(a, b)).toEqual({
            problem: "different",
            proven: false,
         });
      }
   });
   it("refuses a side with no recorded type or width, as unproven", () => {
      expect(keyTypeProblem(bigint, undefined)).toEqual({
         problem: "different",
         proven: false,
      });
      expect(keyTypeProblem(bigint, { type: "number" })).toEqual({
         problem: "different",
         proven: false,
         noWidth: ["joining"],
      });
      expect(keyTypeProblem({ type: "number" }, bigint)).toEqual({
         problem: "different",
         proven: false,
         noWidth: ["joined"],
      });
   });
   it("refuses a joined key outside the scalar key types", () => {
      for (const joined of [
         undefined,
         { type: "sql native", rawType: "UUID" },
         { type: "json" },
         { type: "record" },
      ]) {
         expect(keyTypeProblem(joined, joined)).toEqual({
            problem: "unsupported",
         });
      }
   });
});

describe("joiningKeySide: the type the other side of a key compares in", () => {
   const fields: Record<string, unknown> = {
      k: { name: "k", type: "number", numberType: "float" },
   };
   const fieldOf = (n: string) => fields[n];
   it("reads a plain field's recorded type", () => {
      expect(joiningKeySide({ node: "field", path: ["k"] }, fieldOf)).toEqual({
         label: { field: "k" },
         type: { type: "number", numberType: "float" },
      });
   });
   it("reads a cast to a Malloy type, and nothing for any other expression", () => {
      expect(
         joiningKeySide(
            { node: "cast", dstType: { type: "date" }, e: {} },
            fieldOf,
         ),
      ).toEqual({ label: { cast: "date" }, type: { type: "date" } });
      for (const expr of [
         { node: "cast", dstSQLType: "BIGINT", e: {} },
         { node: "numberLiteral", literal: "1" },
         { node: "function_call", name: "coalesce" },
         { node: "field", path: ["other_join", "k"] },
      ]) {
         expect(joiningKeySide(expr, fieldOf)).toEqual({
            label: { expression: true },
            type: undefined,
         });
      }
   });
});

describe("describeKeyType", () => {
   it("names the type, width and native type a message shows", () => {
      expect(
         describeKeyType(
            recordedKeyType({ type: "number", numberType: "bigint" })!,
         ),
      ).toBe("number, bigint");
      expect(describeKeyType({ type: "number" })).toBe(
         "number, of a width the model does not record",
      );
      expect(describeKeyType({ type: "sql native", rawType: "UUID" })).toBe(
         "sql native, UUID",
      );
   });
});

describe("keyTypeProblem: which side records no number width", () => {
   const number = { type: "number" };
   const bigint = { type: "number", numberType: "bigint" };
   it("names each number side a `::number` cast left without a width", () => {
      expect(keyTypeProblem(number, number)).toEqual({
         problem: "different",
         proven: false,
         noWidth: ["joined", "joining"],
      });
      expect(keyTypeProblem(number, bigint)).toEqual({
         problem: "different",
         proven: false,
         noWidth: ["joined"],
      });
      expect(keyTypeProblem(bigint, number)).toEqual({
         problem: "different",
         proven: false,
         noWidth: ["joining"],
      });
      // An expression whose type is not recorded has no width to name.
      expect(keyTypeProblem(bigint, undefined)).toEqual({
         problem: "different",
         proven: false,
      });
   });
});

describe("nativeKeyCast: the native type a key's cast records a width with", () => {
   it("spells an integer width in the dialect's own type name", () => {
      const bigint = { type: "number", numberType: "bigint" };
      const integer = { type: "number", numberType: "integer" };
      expect(nativeKeyCast(bigint, "standardsql")).toBe("INT64");
      expect(nativeKeyCast(bigint, "postgres")).toBe("bigint");
      expect(nativeKeyCast(bigint, "duckdb")).toBe("BIGINT");
      expect(nativeKeyCast(integer, "postgres")).toBe("integer");
      expect(nativeKeyCast(integer, "duckdb")).toBe("INTEGER");
   });
   it("takes a recorded native type as it is, and a bigint for no width", () => {
      expect(
         nativeKeyCast(
            { type: "number", numberType: "bigint", rawType: "INT64" },
            "standardsql",
         ),
      ).toBe("INT64");
      expect(nativeKeyCast(undefined, "standardsql")).toBe("INT64");
      expect(nativeKeyCast(undefined, "duckdb")).toBe("BIGINT");
   });
   it("names none for a fractional number, whose native type is not recorded", () => {
      expect(
         nativeKeyCast({ type: "number", numberType: "float" }, "duckdb"),
      ).toBeUndefined();
   });
});
