// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * That the warehouse fixture's shape with access filters reads its rows from a table
 * by name, and that on BigQuery the columns its rules compare are then found in the
 * dataset's catalog. No warehouse is asked: the catalog's rows are the spec's own.
 */

import {
   SingleConnectionRuntime,
   type SQLSourceRequest,
   type TableSourceDef,
} from "@malloydata/malloy";
import { afterAll, expect, it } from "bun:test";
import { readRealColumns } from "../../../src/service/connections/real_columns";
import { areReal } from "../../../src/service/materialization/domain/real_tables";
import { accessTermsOf } from "../../../src/service/materialization/reads/access_terms";
import { readPreparedQuery } from "../../../src/service/model/ir/prepared_query";
import { DialectConnection } from "../../../src/test_helpers/dialect_connection";
import { SHAPES, type Shape } from "./conformance/shapes";
import type { Scratch } from "./conformance/warehouse/targets";
import { renderWarehouseFiles } from "./conformance/warehouse/warehouse_shapes";

const FIELDS = [
   { type: "number", numberType: "integer", name: "id" },
   { type: "string", name: "region" },
   { type: "string", name: "status" },
   { type: "number", numberType: "float", name: "amount" },
   { type: "date", name: "order_date" },
] as TableSourceDef["fields"];

class BigQuery extends DialectConnection {
   override async fetchTableSchema(name: string, path: string) {
      return { ...(await super.fetchTableSchema(name, path)), fields: FIELDS };
   }
   override async fetchSelectSchema(ref: SQLSourceRequest) {
      return { ...(await super.fetchSelectSchema(ref)), fields: FIELDS };
   }
}

const connection = new BigQuery("standardsql", process.cwd());
afterAll(() => connection.close());

const scratch = {
   dialect: "bigquery",
   name: (table: string) => `my-proj.scratch.${table}`,
   tablePath: (table: string) => `my-proj.scratch.${table}`,
} as unknown as Scratch;

/** Whether each column that the shape's rule compares is one of a table, and what was asked. */
async function comparesTableColumns(shape: Shape) {
   const files = renderWarehouseFiles(shape, scratch, "c1");
   // The sources of `raw.malloy` that this spec has columns for.
   const orders = /source: orders_raw is [^]*?primary_key: id \}/.exec(
      files["raw.malloy"]!,
   )![0];
   const model = new SingleConnectionRuntime({ connection }).loadModel(
      files["m.malloy"]!.replace('import "raw.malloy"', orders),
   );
   const view = await readPreparedQuery(
      model.loadQuery(
         "run: gated -> { where: region in $REGIONS; group_by: region; aggregate: total }",
      ),
   );
   const terms = accessTermsOf(view, [], (given) => given === "REGIONS");
   if (typeof terms === "string") return { terms, asked: [], real: false };
   const asked: string[] = [];
   const found = await readRealColumns(
      "standardsql",
      terms.map(({ table }) => table),
      async (sql) => {
         asked.push(/FROM (\S+)/.exec(sql)![1]!);
         return ["id", "region", "status"].map((col) => ({
            tab: "orders",
            col,
         }));
      },
   );
   return { terms, asked, real: areReal(terms, () => found, []) };
}

const shape = SHAPES.find(({ name }) => name === "givens and access filters")!;

it("reads the rows by the table's name, whose columns the dataset's catalog lists", async () => {
   expect(await comparesTableColumns(shape)).toEqual({
      terms: [
         {
            connectionName: "wh",
            table: "my-proj.scratch.orders",
            column: "region",
         },
      ],
      asked: ["`my-proj`.`scratch`.INFORMATION_SCHEMA.COLUMNS"],
      real: true,
   });
});

it("compares no column of a table where the rows are read through SQL", async () => {
   const { real } = await comparesTableColumns({ ...shape, rowsInFiles: [] });
   expect(real).toBe(false);
});
