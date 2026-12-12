// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The SQL a run executed, read from the run's own result: the query route's
 * `result` is Malloy's result JSON, which carries the SQL it ran as `sql`.
 *
 * Read from the run rather than compiled again, because the run's SQL is the
 * one the database answered: compiled with the run's given values, with the
 * source's `#(access_filter)` applied, and reading whatever table the server
 * chose to answer from. Undefined when the result is unreadable or has no SQL.
 */
export function runSql(result: string | undefined): string | undefined {
   if (!result) return undefined;
   try {
      const sql = (JSON.parse(result) as { sql?: unknown }).sql;
      return typeof sql === "string" && sql.trim() !== ""
         ? sql.trimEnd()
         : undefined;
   } catch {
      return undefined;
   }
}
