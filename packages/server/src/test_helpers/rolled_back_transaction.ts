// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * For a spec that opens a DuckDB connection of its own and BEGINs on it: run
 * `body` inside a transaction that is always ended before the caller closes
 * the connection. COMMIT when `body` returns and `commit` is set, ROLLBACK
 * otherwise, including when `body` throws. A connection closed with a
 * transaction still open over a Postgres-backed catalog whose session has
 * died aborts the whole test process on DuckDB 1.5.x, so a later spec, not
 * this one, fails (the rule in src/service/duckdb/duckdb_open_transaction.ts).
 *
 * `run` is the connection's statement runner: `(sql) => connection.runSQL(sql)`
 * for a Malloy connection, `(sql) => connection.run(sql)` for a raw
 * `@duckdb/node-api` one.
 */
export async function withRolledBackTransaction<T>(
   run: (sql: string) => Promise<unknown>,
   body: () => Promise<T>,
   options: { commit?: boolean } = {},
): Promise<T> {
   await run("BEGIN TRANSACTION");
   let committed = false;
   try {
      const result = await body();
      if (options.commit) {
         await run("COMMIT");
         committed = true;
      }
      return result;
   } finally {
      // Also after a failed COMMIT. DuckDB clears a transaction before it rolls back, so even a failed ROLLBACK leaves none open.
      if (!committed) await run("ROLLBACK").catch(() => undefined);
   }
}
