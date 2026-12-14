// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package data file's columns and row count, for the package listing
 * (rule K-1, docs/materialization-architecture.md, "Policy over data"). The
 * one statement here reads a raw file through DuckDB with no model, so no
 * gate applies to it: `Package.listDatabases` withholds the count whenever
 * any model of the package carries a gate, or cannot say whether it does.
 * Imported only by `package.ts`; `governance/sql_generation_sites.spec.ts`
 * pins both, and that this is the only other module that runs a compiled
 * query beside the three SQL modules.
 */

import type { Runtime } from "@malloydata/malloy";

/**
 * A package data file's facts, for its listing (`Package.getDatabaseInfo`):
 * its columns and how many rows it holds. The file is read as a raw DuckDB
 * table, not through any model, so no gate applies (as a raw SQL route's
 * read); the text is built here, so nothing but a count of a raw table runs.
 * `tableString` is the table path, already a quoted Malloy string literal.
 * `signal` stops the count (a package load's, cancelled or past its deadline).
 */
export async function rawTableFacts(
   runtime: Pick<Runtime, "loadModel">,
   tableString: string,
   signal?: AbortSignal,
): Promise<{ fields: readonly unknown[]; rowCount: number }> {
   // malloy-text: a raw table read, with the path as a Malloy string literal
   const model = runtime.loadModel(
      `source: temp is duckdb.table(${tableString})`,
   );
   // MALLOY-GAP: a raw table's columns, read off the compiled model's IR, as
   // the package listing always has; Model exposes no source's fields.
   const modelDef = await model.getModel();
   const fields = (
      modelDef._modelDef.contents["temp"] as { fields: readonly unknown[] }
   ).fields;
   const result = await model
      .loadQuery("run: temp->{aggregate: row_count is count()}")
      .run(signal ? { abortSignal: signal } : {});
   const rowCount = result.data.value[0].row_count?.valueOf() as number;
   return { fields, rowCount };
}
