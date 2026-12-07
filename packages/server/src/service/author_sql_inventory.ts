// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The author SQL a compiled model holds on DuckDB-dialect sources, read from
 * its IR: what `authorSqlRefusals` (duckdb_lockdown.ts) parses and judges.
 * Reading it walks the whole IR, so the load worker reads it and ships it with
 * the compiled model (`SerializedModel.authorSql`); the main thread only runs
 * the parses. Plain data, so it crosses the worker boundary as it is.
 */
export interface AuthorSqlInventory {
   /** Each `.sql()` source's SELECT text, once, in the order first met. */
   sqlSources: string[];
   /** Each table path a `.table()` source names, once, in the order first met. */
   tablePaths: string[];
   /** Raw SQL expressions, by their fragments and how many arguments each places. */
   expressions: { fragments: string[]; argCount: number }[];
   /** Author SQL by the connection it runs on, for the managed and extract scopes. */
   byConnection: {
      connection: string;
      what: string;
      sql: string;
      /** The nearest enclosing definition's place: its file URL and zero-based line. */
      at?: { url: string; line: number };
   }[];
}

/**
 * The author SQL in `modelDef` on sources of the DuckDB dialect: `.sql()`
 * sources, `.table()` paths, and raw SQL expressions (`sql_number()` and its
 * siblings). A built-in function's own template (its `overload`) is the
 * compiler's SQL and is not read.
 */
export function authorSqlInventory(modelDef: unknown): AuthorSqlInventory {
   const sqlSources = new Set<string>();
   const tablePaths = new Set<string>();
   const expressions: AuthorSqlInventory["expressions"] = [];
   const byConnection: AuthorSqlInventory["byConnection"] = [];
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
            sqlSources.add(record.selectStr);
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
      sqlSources: [...sqlSources],
      tablePaths: [...tablePaths],
      expressions,
      byConnection,
   };
}
