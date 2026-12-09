// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The catalog read of a Snowflake table's columns, as a plan reads the
 * tables its stored sources read: the SQL it sends for a model's
 * `connection.table('…')` name, and the rows it matches back.
 */
import { describe, expect, it } from "bun:test";
import { foldedTablePathParts } from "../../quoting";
import { nativeTypeCatalogBatches } from "./warehouse_sql";

const batchOf = (name: string) => {
   const parts = foldedTablePathParts(name, "snowflake")!;
   const [batch] = nativeTypeCatalogBatches([{ key: "k", parts }], "snowflake");
   return batch;
};

describe("a Snowflake table's catalog read", () => {
   it("F-61: reads a DATABASE.SCHEMA.TABLE name in that database's information_schema, by plain equality of its folded parts", () => {
      for (const name of ["GDC.ANALYTICS.ORDERS", "gdc.analytics.orders"]) {
         const { sql } = batchOf(name);
         expect(sql).toContain('FROM "GDC".information_schema.columns');
         // Plain equality, which Snowflake narrows the read on: never
         // lower(), which scans every column of the database.
         expect(sql).toContain(
            "WHERE (table_name = 'ORDERS' AND table_schema = 'ANALYTICS')",
         );
         expect(sql).not.toContain("lower(");
      }
   });

   it("F-61: keeps a quoted part's case, and matches the catalog's rows exactly", () => {
      const batch = batchOf('GDC."Mixed".ORDERS');
      expect(batch.sql).toContain(
         "WHERE (table_name = 'ORDERS' AND table_schema = 'Mixed')",
      );
      const row = (schema: string, table: string) => ({
         TABLE_CATALOG: "GDC",
         TABLE_SCHEMA: schema,
         TABLE_NAME: table,
         COLUMN_NAME: "ID",
         DATA_TYPE: "NUMBER",
         NUMERIC_PRECISION: 38,
         NUMERIC_SCALE: 0,
      });
      const read = batch.columnsOf([
         row("Mixed", "ORDERS"),
         row("MIXED", "ORDERS"),
      ]);
      const columns = read.get("k");
      expect(Array.isArray(columns) && columns.map((c) => c.name)).toEqual([
         "ID",
      ]);
   });
});
