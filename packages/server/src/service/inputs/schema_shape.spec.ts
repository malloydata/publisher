// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A contract's raw types reach the SQL Malloy generates (a cast, an array's
// element), and a contract is the host's to keep: each must read as a type
// name, or the contract is refused (docs/inputs.md, decided 2026-12-12).
import { describe, expect, it } from "bun:test";
import { rawTypeRefusal } from "./schema_shape";
import { decodeContract } from "./contract";

describe("a native type in a contract", () => {
   it.each([
      "INTEGER",
      "DECIMAL(18,2)",
      "DOUBLE PRECISION",
      "TIMESTAMP WITH TIME ZONE",
      "timestamp(6) without time zone",
      "character varying(255)",
      "INTEGER[]",
      "ARRAY<STRUCT<a INT64, b STRING>>",
      'STRUCT("a b" INTEGER, c VARCHAR)',
      '"char"',
      '"NULL"',
      "myschema.mood",
      "DateTime64(3, 'UTC')",
      "Enum8('a' = 1, 'b' = 2)",
      "NUMBER(38,0)",
      "MAP(VARCHAR, INTEGER)",
      // Postgres's enum, composite and range columns, as Malloy reports them.
      "USER-DEFINED",
   ])("reads %p as a type name", (t) => {
      expect(rawTypeRefusal(t)).toBeUndefined();
   });

   it.each([
      "INT); DROP TABLE orders; --",
      "INT -- comment",
      "INT -x",
      "USER--DEFINED",
      "INT) UNION (SELECT 1",
      "VARCHAR(1)/* x */",
      "INT, BIGINT",
      "SELECT",
      "INT'",
      "DECIMAL(18,2",
      'STRUCT("a"" INTEGER)',
      'STRUCT("a\\\\" INTEGER)',
      "INTEGER(1--2)",
      "",
      "1INT",
      "x".repeat(513),
   ])("refuses %p", (t) => {
      expect(rawTypeRefusal(t)).toBeDefined();
   });

   const contractWith = (column: Record<string, unknown>) => ({
      formatVersion: 1,
      capturedAt: "2026-12-12T00:00:00.000Z",
      inputs: [
         {
            connectionName: "duckdb",
            handle: "orders",
            kind: "table",
            origin: "inferred",
            columns: [{ name: "id", type: "sql native", nativeType: "INT" }],
            schema: {
               type: "table",
               name: "duckdb:orders",
               dialect: "duckdb",
               tablePath: "orders",
               connection: "duckdb",
               fields: [column],
            },
         },
      ],
   });

   it("refuses a contract whose schema carries a raw type that is not a type name", () => {
      expect(() =>
         decodeContract(
            contractWith({
               name: "id",
               type: "sql native",
               rawType: "INT) FROM secrets --",
            }),
         ),
      ).toThrow(/raw type/);
      expect(() =>
         decodeContract(
            contractWith({ name: "id", type: "sql native", rawType: "INT" }),
         ),
      ).not.toThrow();
   });

   it("refuses a contract whose column names a native type that is not a type name", () => {
      const contract = contractWith({
         name: "id",
         type: "sql native",
         rawType: "INT",
      });
      contract.inputs[0].columns = [
         { name: "id", type: "sql native", nativeType: "INT; DROP TABLE t" },
      ];
      expect(() => decodeContract(contract)).toThrow(/columns/);
   });
});
