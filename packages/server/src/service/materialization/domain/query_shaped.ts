// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Whether a compiled source is query-shaped, as Malloy's own persistence
 * reads it (`isPersistableSourceDef`): a query source or a `.sql()` source,
 * whose table is the result of its query or its SQL. Every other source is
 * table-shaped: a table, or one with only refinements over a table.
 *
 * Pure.
 */
export function isQueryShaped(def: { type?: unknown } | undefined): boolean {
   return def?.type === "query_source" || def?.type === "sql_select";
}
