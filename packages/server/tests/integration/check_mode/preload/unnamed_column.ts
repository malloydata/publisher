// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Preloaded into a server: DuckDB describes a `COUNT(*)` that has no `AS` under
 * another name than a model reads it by, as a database does that has no name for one.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";

const connection = DuckDBConnection.prototype as unknown as {
   runRawSQL(
      sql: string,
      ...rest: unknown[]
   ): Promise<{ rows: Record<string, unknown>[]; totalRows: number }>;
};
const { runRawSQL } = connection;
connection.runRawSQL = async function (sql, ...rest) {
   const answer = await runRawSQL.call(this, sql, ...rest);
   // Publisher's describe breaks the line before the text; Malloy's own does not.
   if (!sql.startsWith("DESCRIBE SELECT * FROM (\n")) return answer;
   const rows = answer.rows.map((row) =>
      row.column_name === "count_star()" ? { ...row, column_name: "" } : row,
   );
   return { ...answer, rows };
};
