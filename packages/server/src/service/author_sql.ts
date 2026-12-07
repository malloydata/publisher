// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The author SQL a compiled model runs on DuckDB-dialect connections, read off
 * its IR: what the load's author SQL check (`authorSqlRefusals` in
 * duckdb_lockdown.ts) judges with DuckDB's parser. Kept apart from that check,
 * which loads DuckDB, so the package-load worker can read it too.
 */

/** A model's author SQL, as plain data that crosses the worker boundary. */
export interface AuthorSql {
   /** Each `.sql()` source's text, once, with what wrote it. */
   checks: [sql: string, what: string][];
   /** Table paths named by `.table()` sources, once each. */
   tablePaths: string[];
   /** Raw SQL expressions, by their fragments and how many arguments each places. */
   expressions: { fragments: string[]; argCount: number }[];
   /** Author SQL by the connection it runs on, for the managed scope. */
   byConnection: {
      connection: string;
      what: string;
      sql: string;
      /** The nearest enclosing definition's place: its file URL and zero-based line. */
      at?: { url: string; line: number };
   }[];
}

/**
 * The author SQL in `modelDef` on the DuckDB dialect: `.sql()` sources,
 * `.table()` paths and raw SQL expressions. A built-in function's own
 * template (its `overload`) is the compiler's SQL and is not read.
 */
export function collectAuthorSql(modelDef: unknown): AuthorSql {
   const checks = new Map<string, string>();
   /** Table paths named by `.table()` sources. */
   const tablePaths = new Set<string>();
   /** Raw SQL expressions, by their fragments and how many arguments each places. */
   const expressions: AuthorSql["expressions"] = [];
   /** Author SQL by the connection it runs on, for the managed scope. */
   const byConnection: AuthorSql["byConnection"] = [];
   const seen = new Set<object>();
   const walk = (
      node: unknown,
      dialect: string | undefined,
      connection: string | undefined,
      depth: number,
      at?: { url: string; line: number },
   ) => {
      if (depth > 400 || node === null || typeof node !== "object") return;
      if (seen.has(node)) return;
      seen.add(node);
      if (Array.isArray(node)) {
         for (const child of node) {
            walk(child, dialect, connection, depth + 1, at);
         }
         return;
      }
      const record = node as Record<string, unknown>;
      const here =
         typeof record.dialect === "string" ? record.dialect : dialect;
      const on =
         typeof record.connection === "string" ? record.connection : connection;
      const location = record.location as
         | { url?: unknown; range?: { start?: { line?: unknown } } }
         | undefined;
      const placed =
         typeof location?.url === "string" &&
         typeof location.range?.start?.line === "number"
            ? { url: location.url, line: location.range.start.line }
            : at;
      if (here === "duckdb") {
         if (
            record.type === "sql_select" &&
            typeof record.selectStr === "string"
         ) {
            checks.set(record.selectStr, `a .sql() source`);
            if (on) {
               byConnection.push({
                  connection: on,
                  what: "A .sql() source",
                  sql: record.selectStr,
                  ...(placed ? { at: placed } : {}),
               });
            }
         }
         if (record.type === "table" && typeof record.tablePath === "string") {
            tablePaths.add(record.tablePath);
            if (on) {
               byConnection.push({
                  connection: on,
                  what: "A .table() source",
                  sql: `SELECT * FROM ${record.tablePath}`,
               });
            }
         }
         if (record.node === "genericSQLExpr" && Array.isArray(record.src)) {
            // Each argument stands as its own column reference, placed where
            // Malloy places it (between, or after, the fragments). The parse
            // must read every one back as a column reference: an argument a
            // fragment leaves inside a string, a dollar quote or a comment
            // fails, since its value could end the statement at run time.
            const args = (record.kids as { args?: unknown[] } | undefined)
               ?.args;
            const fragments = (record.src as unknown[]).map(String);
            expressions.push({
               fragments,
               argCount: Array.isArray(args) ? args.length : 0,
            });
            if (on) {
               byConnection.push({
                  connection: on,
                  what: "A raw SQL expression",
                  sql: `SELECT ${fragments.join(" NULL ")}`,
                  ...(placed ? { at: placed } : {}),
               });
            }
         }
      }
      for (const [key, child] of Object.entries(record)) {
         if (record.node === "function_call" && key === "overload") continue;
         walk(child, here, on, depth + 1, placed);
      }
   };
   walk(modelDef, undefined, undefined, 0);
   return {
      checks: [...checks],
      tablePaths: [...tablePaths],
      expressions,
      byConnection,
   };
}
