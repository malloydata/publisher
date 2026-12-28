// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { getDialect } from "@malloydata/malloy";
import { expect, it } from "bun:test";
import { checkInferred } from "./binding_check";
import { contractColumnOf } from "./contract";
import { nativeRelation } from "./native_relation";

for (const [dialect, from, to, relation] of [
   ["standardsql", "BIGNUMERIC", "NUMERIC", "narrowed"],
   ["standardsql", "BIGNUMERIC(60, 20)", "NUMERIC", "changed"],
   ["standardsql", "INT64", "NUMERIC", "widened"],
   ["databricks", "DECIMAL(20,0)", "DECIMAL(10,0)", "narrowed"],
   ["databricks", "DECIMAL(10,2)", "DECIMAL(10,0)", "narrowed"],
   ["databricks", "DECIMAL(8,0)", "DECIMAL(10,0)", "widened"],
   ["databricks", "DECIMAL(10,0)", "DECIMAL(20,0)", "widened"],
   ["trino", "decimal(38,2)", "decimal(38,0)", "narrowed"],
   ["trino", "decimal(18,0)", "decimal(38,0)", "widened"],
   ["sqlserver", "decimal(20,0)", "decimal(18,0)", "narrowed"],
   ["sqlserver", "decimal(18,2)", "decimal(18,0)", "narrowed"],
   ["sqlserver", "float", "real", "narrowed"],
   ["sqlserver", "real", "float", "widened"],
   ["duckdb", "DECIMAL(20,4)", "DECIMAL(18,3)", "narrowed"],
   ["duckdb", "DECIMAL(18,3)", "DECIMAL(20,3)", "widened"],
   ["duckdb", "FLOAT", "DOUBLE", "widened"],
   ["mysql", "decimal(10,2)", "decimal(10,0)", "narrowed"],
   ["snowflake", "NUMBER(38,2)", "NUMBER(38,0)", "changed"],
   ["postgres", "numeric(10,2)", "numeric(10,0)", "changed"],
   ["postgres", "numeric(10,2)", "numeric", "widened"],
] as const) {
   it(`says of ${dialect} ${from} -> ${to}: ${relation}`, () => {
      expect(nativeRelation(from, to, dialect)).toBe(relation);
   });
}

type Field = Parameters<typeof contractColumnOf>[0];

for (const [dialect, from, to, code] of [
   ["standardsql", "BIGNUMERIC", "NUMERIC", "narrowed"],
   ["standardsql", "BIGNUMERIC(60, 20)", "NUMERIC", "mismatch"],
   ["standardsql", "INT64", "NUMERIC", "mismatch"],
   ["databricks", "DECIMAL(20,0)", "DECIMAL(10,0)", "narrowed"],
   ["databricks", "DECIMAL(10,2)", "DECIMAL(10,0)", "narrowed"],
   ["databricks", "DECIMAL(8,0)", "DECIMAL(10,0)", "widened"],
   ["trino", "decimal(38,2)", "decimal(38,0)", "narrowed"],
   ["sqlserver", "decimal(20,0)", "decimal(18,0)", "narrowed"],
   ["sqlserver", "decimal(18,2)", "decimal(18,0)", "mismatch"],
   ["sqlserver", "float", "real", "narrowed"],
   ["duckdb", "DECIMAL(20,4)", "DECIMAL(18,3)", "narrowed"],
   ["mysql", "decimal(10,2)", "decimal(10,0)", "mismatch"],
   ["mysql", "bigint", "decimal(10,0)", "mismatch"],
   ["mysql", "decimal(20,0)", "decimal(10,0)", "mismatch"],
   ["snowflake", "NUMBER(38,2)", "NUMBER(38,0)", "mismatch"],
   ["postgres", "numeric(10,2)", "numeric(10,0)", "mismatch"],
] as const) {
   it(`answers ${dialect} ${from} -> ${to} by load-type-field-${code}`, () => {
      const read = (type: string) =>
         ({
            ...getDialect(dialect).sqlTypeToMalloyType(type),
            name: "c",
         }) as Field;
      const found = checkInferred(
         {
            connectionName: "wh",
            handle: "t",
            kind: "table",
            origin: "inferred",
            columns: [contractColumnOf(read(from), from)!],
            schema: { dialect, fields: [read(from)] },
         },
         {
            schema: { dialect, fields: [read(to)] },
            nativeTypes: new Map([["c", to]]),
         },
         ["s"],
         [],
         { publisher: "0.31.0" },
      );
      expect(found.map((f) => [f.code, f.severity])).toEqual([
         [`load-type-field-${code}`, code === "mismatch" ? "error" : "warn"],
      ]);
   });
}
