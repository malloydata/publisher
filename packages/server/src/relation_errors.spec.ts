// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { isDuckDBRelationMissing, isMissingRelation } from "./relation_errors";

describe("isMissingRelation: a stored read's drift trigger and an input re-check's", () => {
   it("recognizes each warehouse's missing table or column, and nothing else", () => {
      for (const message of [
         'relation "public.orders" does not exist',
         'Binder Error: Referenced column "amount" not found',
         "Not found: Table my-proj:sales.orders was not found in location US",
         "Unrecognized name: amount at [1:8]",
         "SQL compilation error: invalid identifier 'AMOUNT'",
         "Catalog Error: Table with name orders does not exist!",
         "Unknown column 'amount' in 'field list'",
         // SQL Server, as sqlserver_describe.spec.ts:155 records it.
         "Invalid object name 'dbo.missing'.",
         "Invalid column name 'amount'.",
         // Databricks: database_swap.spec.ts:374, and its column form.
         "[TABLE_OR_VIEW_NOT_FOUND] The table or view `orders` cannot be found.",
         "[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function parameter with name `amount` cannot be resolved.",
         // Trino.
         "line 1:15: Table 'hive.s.orders' does not exist",
         "line 1:8: Column 'amount' cannot be resolved",
         // BigQuery, as target_container_read.spec.ts:74 records it.
         "Not found: Dataset",
      ]) {
         expect(isMissingRelation(new Error(message))).toBe(true);
      }
      // Postgres's undefined_table and undefined_column, by code.
      for (const code of ["42P01", "42703"]) {
         expect(
            isMissingRelation(Object.assign(new Error("x"), { code })),
         ).toBe(true);
      }
      for (const message of [
         "permission denied for table orders",
         // A query's own mistakes, which the warehouse's binder rejects.
         "Catalog Error: Scalar Function with name nope_fn does not exist!",
         "Binder Error: No function matches the given name and argument types 'abs(STRING_LITERAL, INTEGER_LITERAL)'.",
      ]) {
         expect(isMissingRelation(new Error(message))).toBe(false);
      }
   });
});

describe("isDuckDBRelationMissing: a DuckDB describe's missing relation", () => {
   it("reads DuckDB's missing table, and never a failed extension or a remote file's Not Found", () => {
      expect(
         isDuckDBRelationMissing(
            new Error("Catalog Error: Table with name t does not exist!"),
         ),
      ).toBe(true);
      for (const message of [
         "IO Error: Extension httpfs not found",
         "HTTP Error: HTTP GET error on 'https://x/y.parquet' (HTTP 404 Not Found)",
      ]) {
         expect(isDuckDBRelationMissing(new Error(message))).toBe(false);
      }
   });
});
