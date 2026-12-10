// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type {
   DuckDBConnection,
   TransactionQueries,
} from "../storage/duckdb/DuckDBConnection";

/**
 * Make the `nth` (1-based) write statement through `db` fail, whether it runs
 * as a bare `db.run` or on a `db.transaction`'s `tx`: a stand-in for a crash,
 * a full disk or a constraint error part-way through a multi-statement write.
 * A write is a DELETE, INSERT or UPDATE, or what `writes` matches. Statements that run before it really
 * run, so a spec reads back what a failure left.
 *
 * `statements()` is how many writes were attempted; run once with `nth` beyond
 * the end to learn how many a write issues, then fail each in turn.
 */
export function failNthWrite(
   db: DuckDBConnection,
   nth: number,
   writes: RegExp = /^\s*(DELETE|INSERT|UPDATE)\b/i,
): { statements: () => number; restore: () => void } {
   let seen = 0;
   const guard = (sql: string): void => {
      if (!writes.test(sql)) return;
      seen += 1;
      if (seen === nth) {
         throw new Error(`injected failure at write ${nth}: ${sql.trim()}`);
      }
   };
   const run = db.run.bind(db);
   const transaction = db.transaction.bind(db);
   db.run = (sql: string, params?: unknown[]) => {
      try {
         guard(sql);
      } catch (error) {
         return Promise.reject(error);
      }
      return run(sql, params);
   };
   db.transaction = <T>(fn: (tx: TransactionQueries) => Promise<T>) =>
      transaction((tx) =>
         fn({
            ...tx,
            run: async (sql: string, params?: unknown[]) => {
               guard(sql);
               return tx.run(sql, params);
            },
         }),
      );
   return {
      statements: () => seen,
      restore: () => {
         db.run = run;
         db.transaction = transaction;
      },
   };
}
