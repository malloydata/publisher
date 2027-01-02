// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The engine's per-package tables, the delete that clears them, and the
 * catalog's build report. The catalog itself lives in memory: since 0.29.0 no
 * table holds a copy of it (#2850).
 */

import type { TransactionQueries } from "../../storage/duckdb/DuckDBConnection";
import {
   JOIN_WALK_MAX_HOPS,
   JOIN_WALK_MAX_PATHS,
   type CatalogReport,
} from "../model/catalog";

/**
 * Every table of the records' database that holds a package's rows for
 * retrieval, for the delete that clears them. This release writes only the
 * first two (llm_cache.ts); the rest of what a build keeps is in the derived
 * store (storage/derived_store.ts). Migration 0047 emptied the others, and a
 * server rolled back to 0.32.x writes them again, warehouse values among
 * them, so a delete still clears them.
 */
export const ENGINE_TABLES = [
   "doc_parts",
   "node_questions",
   "catalog_embeddings",
   "value_embeddings",
   "dimension_value_reads",
   "source_summaries",
] as const;

/**
 * Remove a deleted package's rows (or, with no `packageName`, a deleted
 * environment's) from every engine table, on a transaction the caller holds:
 * a failure part-way removes none of them.
 */
export async function deleteEngineRowsIn(
   tx: Pick<TransactionQueries, "run">,
   environmentName: string,
   packageName?: string,
): Promise<void> {
   for (const table of ENGINE_TABLES) {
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
