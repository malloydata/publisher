// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What the describe route (`POST …/connections/{connection}/extractDescribe`)
 * does to a request and its answer on this server, the remote a `publisher`
 * proxy asks:
 *
 * - **A DuckDB-family origin is refused.** DuckDB reads a file at bind to
 *   learn its columns, so a describe can return what a file holds, and the
 *   environment's DuckDB instance keeps the paths its setup reads allowed:
 *   it is locked after its setup, so the route cannot turn that off for one
 *   describe. The route never needs a file, so it describes no DuckDB, DuckLake
 *   or MotherDuck connection ({@link refusedDuckdbOrigin}).
 * - **Only the tables the SQL reads are read in the catalog.** A projection
 *   or an operand the caller names is kept only when the SQL reads its table
 *   ({@link shapesReadBy}).
 * - **A database's error is relayed generically.** An unreachable origin's
 *   message keeps its first line, with every quoted literal and any "Did you
 *   mean" suggestion taken out ({@link relayedForProxy}), so a value the
 *   database folded into its error, or a name it suggests, is not relayed.
 */

import type {
   ExtractColumnRef,
   ExtractDescribeColumn,
} from "../governance/ir/extract_query_shape";
import { duckdbFileReadIn } from "./duckdb_describe";
import type { ExtractDescription } from "./extract_types";

/** Whether `sql` names `tablePath` as a table, as Malloy's SQL writes one. */
export function readsTable(sql: string, tablePath: string): boolean {
   const escaped = tablePath.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
   return new RegExp(`(^|[\\s(,\`"])${escaped}($|[\\s),\`"])`).test(sql);
}

/** `columns` with every table reference the SQL does not read dropped. */
export function shapesReadBy(
   sql: string,
   columns: readonly ExtractDescribeColumn[],
): ExtractDescribeColumn[] {
   const read = (ref: ExtractColumnRef | undefined) =>
      ref !== undefined &&
      ref.kind === "table" &&
      readsTable(sql, ref.tablePath);
   return columns.map((c) => {
      const projection = read(c.projection) ? c.projection : undefined;
      const operand = read(c.aggregate?.operand)
         ? c.aggregate?.operand
         : undefined;
      return {
         name: c.name,
         ...(c.code !== undefined ? { code: c.code } : {}),
         ...(projection ? { projection } : {}),
         ...(c.aggregate
            ? {
                 aggregate: {
                    fn: c.aggregate.fn,
                    ...(operand ? { operand } : {}),
                 },
              }
            : {}),
      };
   });
}

/**
 * Why the route refuses an origin on a DuckDB-family connection, naming the
 * first file its SQL reads when the parse finds one.
 */
export async function refusedDuckdbOrigin(
   connectionName: string,
   sql: string,
): Promise<string> {
   let file: string | undefined;
   try {
      file = await duckdbFileReadIn(sql);
   } catch {
      file = undefined;
   }
   return file !== undefined
      ? `${file} reads a file: an extract's origin is never a file read through a publisher proxy`
      : `'${connectionName}' is a DuckDB connection, which can read files when it describes a query: an extract's origin through a publisher proxy is never a DuckDB, DuckLake or MotherDuck connection`;
}

/** A database's error, as the route relays it: its first line, values and suggestions out. */
export function genericDatabaseMessage(message: string): string {
   const [first] = message.split("\n");
   return first
      .replace(/\s*Did you mean[^]*$/i, "")
      .replace(/'(?:[^']|'')*'/g, "'…'")
      .trim();
}

/** `d` with each unreachable origin's message relayed generically. */
export function relayedForProxy(d: ExtractDescription): ExtractDescription {
   return {
      ...d,
      findings: d.findings.map((f) =>
         f.code === "extract-origin-unreachable"
            ? { ...f, message: genericDatabaseMessage(f.message) }
            : f,
      ),
   };
}
