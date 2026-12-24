// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { judgeSQL } from "./single_select";

type Node = Record<string, unknown>;

/**
 * The expressions DuckDB names by their own text when they have no alias.
 * Not a column, a position (`#1`), a subquery or a lambda, and not a member
 * of a record (`STRUCT_EXTRACT`), whose column takes the member's name.
 */
const NAMED_BY_TEXT: ReadonlySet<unknown> = new Set([
   "BETWEEN",
   "CASE",
   "CAST",
   "COMPARISON",
   "CONJUNCTION",
   "CONSTANT",
   "FUNCTION",
   "OPERATOR",
   "WINDOW",
]);

/**
 * For each result column of the SELECT `sql`, in order, whether it is an
 * expression with no alias, which DuckDB names by its own text: a name that
 * changes with DuckDB's version. Undefined when the text alone does not fix
 * the columns: a `*`, `COLUMNS(…)` or `unnest` in the list, a set operation,
 * or SQL that is not one SELECT. By DuckDB's own parse.
 */
export async function unaliasedExpressions(
   sql: string,
): Promise<boolean[] | undefined> {
   const { error, statements } = await judgeSQL(sql);
   if (error || statements?.length !== 1) return undefined;
   const node = (statements[0] as { node?: Node }).node;
   const list = node?.type === "SELECT_NODE" ? node.select_list : undefined;
   if (!Array.isArray(list) || list.some(expands)) return undefined;
   return (list as Node[]).map(
      (e) =>
         e.alias === "" &&
         NAMED_BY_TEXT.has(e.class) &&
         e.type !== "STRUCT_EXTRACT" &&
         e.function_name !== "struct_extract",
   );
}

/** Whether a parsed expression may answer more than one column. */
function expands(node: unknown): boolean {
   if (node === null || typeof node !== "object") return false;
   const { class: kind, function_name: name } = node as Node;
   if (kind === "STAR") return true;
   if (typeof name === "string" && name.toLowerCase() === "unnest") return true;
   return Object.values(node).some(expands);
}
