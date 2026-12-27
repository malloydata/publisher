// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   getDialect,
   sqlKey,
   type SQLSourceDef,
   type SQLSourceRequest,
   type TableSourceDef,
} from "@malloydata/malloy";
import recorded from "../service/compile/saves/testdata/addresses_0_30/recorded.json";

const COLUMNS: Record<string, string[][]> = recorded.columns;

/** BigQuery as it was recorded with: no warehouse is asked. */
export class RecordedBigQuery extends DuckDBConnection {
   constructor(folder: string) {
      super("bq", ":memory:", folder);
   }
   get dialectName(): string {
      return "standardsql";
   }
   override async fetchTableSchema(
      name: string,
      tablePath: string,
   ): Promise<TableSourceDef> {
      const columns = COLUMNS[tablePath.replaceAll("`", "")];
      return {
         type: "table",
         name,
         tablePath,
         dialect: "standardsql",
         connection: "bq",
         fields: columns.map(([column, type]) => ({
            ...getDialect("standardsql").sqlTypeToMalloyType(type),
            name: column,
         })) as TableSourceDef["fields"],
      };
   }
   override async fetchSelectSchema(
      ref: SQLSourceRequest,
   ): Promise<SQLSourceDef> {
      return {
         type: "sql_select",
         ...ref,
         dialect: "standardsql",
         name: sqlKey(ref.connection, ref.selectStr),
         fields: [
            { name: "id", type: "number", numberType: "integer" },
            { name: "label", type: "string" },
         ],
      };
   }
   /** The catalog, which lists `recorded.listed` alone. */
   override async runSQL() {
      const rows = recorded.listed.flatMap((table) =>
         COLUMNS[table].map(([column_name, data_type], i) => ({
            table_name: table.split(".")[2],
            column_name,
            data_type,
            ordinal_position: i + 1,
         })),
      );
      return { rows, totalRows: rows.length };
   }
}
