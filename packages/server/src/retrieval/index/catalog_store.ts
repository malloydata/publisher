// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Writes a package's catalog, as a diff, to `catalog_nodes` and `catalog_edges` (see
 * storage/duckdb/schema.ts) and formats its build report. The rows are a copy
 * for an operator to read; nothing at request time reads them back, so a
 * failed write is logged by the caller and never fails a search.
 */

import type {
   DuckDBConnection,
   TransactionQueries,
} from "../../storage/duckdb/DuckDBConnection";
import { type DesiredRow, type RowDiffSpec, writeRowDiff } from "./row_diff";
import {
   JOIN_WALK_MAX_HOPS,
   JOIN_WALK_MAX_PATHS,
   type Catalog,
   type CatalogReport,
} from "../model/catalog";

const NODE_SPEC: RowDiffSpec = {
   table: "catalog_nodes",
   keyColumns: ["node_key"],
   valueColumns: [
      { name: "entity_id" },
      { name: "kind" },
      { name: "source_key" },
      { name: "name" },
      { name: "model_paths" },
      { name: "derived_text" },
   ],
   stampColumns: ["updated_at"],
};

const EDGE_SPEC: RowDiffSpec = {
   table: "catalog_edges",
   keyColumns: ["kind", "from_key", "to_key", "path"],
   valueColumns: [],
};

/**
 * Make the stored catalog of one package equal `catalog`, as a diff: a node
 * or edge that is new is inserted, a node whose columns changed is updated, one
 * that is gone is deleted, and the rest are not written. Both tables change in
 * one transaction, so a failed write leaves the previous catalog.
 */
export async function saveCatalog(
   db: DuckDBConnection,
   environmentName: string,
   packageName: string,
   catalog: Catalog,
   textOf: (nodeKey: string) => string,
): Promise<void> {
   const nodes: DesiredRow[] = [...catalog.nodes.values()].map((n) => {
      const modelPaths = JSON.stringify(n.modelPaths);
      const text = textOf(n.key);
      return {
         key: [n.key],
         compare: [n.id, n.kind, n.sourceKey, n.name, modelPaths, text],
         params: [n.id, n.kind, n.sourceKey, n.name, modelPaths, text],
      };
   });
   const seen = new Set<string>();
   const edges: DesiredRow[] = [];
   for (const e of catalog.edges) {
      const path = (e.path ?? []).join(".");
      const id = [e.kind, e.from, e.to, path].join("\u0000");
      if (seen.has(id)) continue;
      seen.add(id);
      edges.push({
         key: [e.kind, e.from, e.to, path],
         compare: [],
         params: [],
      });
   }
   const now = new Date().toISOString();
   await db.transaction(async (tx) => {
      await writeRowDiff(
         tx,
         { ...NODE_SPEC, stampParams: [now] },
         environmentName,
         packageName,
         nodes,
      );
      await writeRowDiff(tx, EDGE_SPEC, environmentName, packageName, edges);
   });
}

/**
 * Every table the engine writes per package (schema.ts createCatalogTables).
 * Kept beside the writer so a new table is added to the delete with it.
 */
export const ENGINE_TABLES = [
   "catalog_nodes",
   "catalog_edges",
   "doc_parts",
   "node_questions",
   "catalog_embeddings",
   "dimension_values",
   "value_embeddings",
   "dimension_value_reads",
] as const;

/**
 * Remove a deleted package's rows (or, with no `packageName`, a deleted
 * environment's) from every engine table, in one transaction: a failure
 * part-way removes none of them, never the catalog without the stored values
 * beside it. `dimension_values`, `dimension_value_reads` and `value_embeddings`
 * hold warehouse values, so a delete must not leave them.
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
 * {@link deleteEngineRows} on a transaction the caller already holds, for a
 * delete that removes more than the engine's rows in one commit. The
 * connection does not nest transactions, so one cannot call the other.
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
      (report.hiddenSources > 0
         ? `; ${report.hiddenSources} #(agent-hidden) sources left out (reached only through joins)`
         : "") +
      (report.copiesFolded > 0 || report.copiesKeptApart > 0
         ? `; ${report.copiesFolded} inherited copies folded (same rows), ${report.copiesKeptApart} kept on their own source (other rows)`
         : "") +
      (report.joinedCopiesDropped > 0
         ? `; ${report.joinedCopiesDropped} joined copies left out (searched on their own source, reached by route)`
         : "") +
      (report.unservedCopiesAdded > 0 || report.unservedCopiesCapped > 0
         ? `; ${report.unservedCopiesAdded} joined copies of unserved fields added beyond the entity index, ${report.unservedCopiesCapped} left out by the per-field cap, ${report.unservedWalkCapped} join paths stopped at the guard`
         : "")
   );
}
