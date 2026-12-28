// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package data file's columns and row count, for the package listing
 * (rule K-1, docs/materialization-architecture.md, "Policy over data"). The
 * one statement here reads a raw file through DuckDB with no model, so no
 * gate applies to it: `Package.listDatabases` withholds the count whenever
 * any model of the package carries a gate, or cannot say whether it does.
 * Imported only by `package.ts`; `governance/sql_generation_sites.spec.ts`
 * pins both. DuckDB is asked directly: nothing is compiled for a listing.
 */

import type { Connection } from "@malloydata/malloy";
import {
   readTableSchemas,
   type TableSchemaReader,
} from "../inputs/schema_reader";

/**
 * A package data file's facts, for its listing (`Package.getDatabaseInfo`):
 * its columns, as Malloy reads them, and how many rows it holds. `tablePath` is
 * the file's path as a quoted SQL literal. `signal` stops the count (a package
 * load's, cancelled or past its deadline).
 */
export async function rawTableFacts(
   connection: TableSchemaReader & Pick<Connection, "runSQL">,
   tablePath: string,
   signal?: AbortSignal,
): Promise<{
   fields: readonly { name: string; type: string }[];
   rowCount: number;
}> {
   const { schemas, errors } = await readTableSchemas(
      connection,
      { file: tablePath },
      {},
   );
   if (!schemas.file) throw new Error(errors.file);
   const { rows } = await connection.runSQL(
      `SELECT COUNT(*) AS row_count FROM ${tablePath}`,
      signal ? { abortSignal: signal } : {},
   );
   return { fields: schemas.file.fields, rowCount: Number(rows[0].row_count) };
}
