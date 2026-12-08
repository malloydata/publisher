// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A SQL Server table path's parts, read as Malloy's SQL Server dialect reads
 * a `.table()` path and the connector names the table: a bracketed part
 * (`[my.db]`, `]]` inside it one `]`) and a double-quoted one are single
 * parts, dots and all, so `[my.db].dbo.orders` names three parts, not four.
 */

import { decodeDottedTablePath, SQLServerDialect } from "@malloydata/malloy";

const DIALECT = new SQLServerDialect();

/** The parts of `path`, or undefined when Malloy's SQL Server dialect does not read it. */
export function sqlserverTableParts(path: string): string[] | undefined {
   const validated = DIALECT.sqlValidateTableName(path);
   if (!validated.ok) return undefined;
   const decoded = decodeDottedTablePath(validated.canonical, {
      quoteChar: DIALECT.identifierQuoteChar,
      escapeStyle: DIALECT.identifierEscapeStyle!,
      bareIdentRegex: DIALECT.tablePathBareIdentRegex,
      dialectName: DIALECT.name,
   });
   return decoded.ok ? decoded.segments.map((s) => s.value) : undefined;
}
