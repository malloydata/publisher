// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The engine's per-package tables, the delete that clears them, and the
 * catalog's build report. The catalog itself lives in memory: since 0.29.0 no
 * table holds a copy of it (#2850).
 */

import type {
   DuckDBConnection,
   TransactionQueries,
} from "../../storage/duckdb/DuckDBConnection";
import {
   JOIN_WALK_MAX_HOPS,
   JOIN_WALK_MAX_PATHS,
   type CatalogReport,
} from "../model/catalog";

/**
 * Every table the engine writes per package (schema.ts createCatalogTables).
 * A table the engine starts writing is added here, so the delete covers it.
 */
export const ENGINE_TABLES = [
   "doc_parts",
   "node_questions",
   "catalog_embeddings",
   "value_embeddings",
   "dimension_value_reads",
] as const;

/**
 * Remove a deleted package's rows (or, with no `packageName`, a deleted
 * environment's) from every engine table, in one transaction: a failure
 * part-way removes none of them, never the derived rows without the stored
 * values beside them. `dimension_value_reads` and `value_embeddings` hold
 * warehouse values, so a delete must not leave them.
 */
export async function deleteEngineRows(
   db: DuckDBConnection,
   environmentName: string,
   packageName?: string,
): Promise<void> {
   await db.transaction((tx) =>
      deleteEngineRowsIn(tx, environmentName, packageName),
   );
}

/**
 * Tables 0.29.0 stopped writing (#2850). Migration 0035 empties them, but a
 * server rolled back to 0.28.x writes them again, and 0035 does not run a
 * second time, so a delete still clears them while they exist:
 * `dimension_values` holds warehouse values. 0.30.0 drops them, and this.
 */
const RETIRED_ENGINE_TABLES = [
   "catalog_nodes",
   "catalog_edges",
   "dimension_values",
] as const;

/**
 * {@link deleteEngineRows} on a transaction the caller already holds, for a
 * delete that removes more than the engine's rows in one commit. The
 * connection does not nest transactions, so one cannot call the other.
 */
export async function deleteEngineRowsIn(
   tx: Pick<TransactionQueries, "run" | "all">,
   environmentName: string,
   packageName?: string,
): Promise<void> {
   const retired: string[] = [];
   for (const table of RETIRED_ENGINE_TABLES) {
      const found = await tx.all(
         `SELECT 1 FROM information_schema.tables
          WHERE table_schema = current_schema() AND table_name = ?`,
         [table],
      );
      if (found.length > 0) retired.push(table);
   }
   for (const table of [...ENGINE_TABLES, ...retired]) {
      await (packageName === undefined
         ? tx.run(`DELETE FROM ${table} WHERE environment_name = ?`, [
              environmentName,
           ])
         : tx.run(
              `DELETE FROM ${table} WHERE environment_name = ? AND package_name = ?`,
              [environmentName, packageName],
           ));
   }
}

/** The catalog part of the build report, as one log line. */
export function catalogReportLine(report: CatalogReport): string {
   const nodes = Object.entries(report.nodes)
      .map(([k, v]) => `${v} ${k}`)
      .join(", ");
   const edges = Object.entries(report.edges)
      .map(([k, v]) => `${v} ${k}`)
      .join(", ");
   return (
      `${report.sources} sources; nodes: ${nodes}; edges: ${edges}; ` +
      `${report.multiFileNodes} nodes resolve in more than one file; ` +
      `${report.indexedDimensions} #(index) dimensions; ${report.gatedSources} gated sources; ` +
      `${report.unresolvedReferences} field references resolved to no node; ` +
      `${report.joinPaths} join paths, the longest ${report.deepestJoinPath} joins` +
      (report.joinPathsCapped > 0
         ? `; ${report.joinPathsCapped} join paths stopped at the guard (${JOIN_WALK_MAX_HOPS} joins, or ${JOIN_WALK_MAX_PATHS} paths from one source)`
         : "") +
      (report.unservedCopiesAdded > 0 || report.unservedCopiesCapped > 0
         ? `; ${report.unservedCopiesAdded} joined copies of unserved fields added beyond the entity index, ${report.unservedCopiesCapped} left out by the per-field cap, ${report.unservedWalkCapped} join paths stopped at the guard`
         : "")
   );
}
