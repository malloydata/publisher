// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Reads Publisher runs for itself (catalog metadata, settings, a probe's
 * rows), taken whole or refused.
 *
 * A Malloy connection's `runSQL` with no `rowLimit` returns at most the
 * driver's default: 10 rows on DuckDB (so DuckLake and MotherDuck) and
 * BigQuery. A read past that came back cut short, without error, and a
 * decision made on it saw only its first rows. Every such read passes a
 * limit, and the ESLint rule in packages/server/eslint.config.mjs refuses a
 * `runSQL` whose rows are used without one.
 */

/** The most rows an internal read takes unless its caller names another. */
export const INTERNAL_READ_ROW_LIMIT = 100_000;

/** An internal read that returned more rows than its limit: never read in part. */
export class InternalReadTooLargeError extends Error {
   constructor(maxRows: number) {
      super(
         `An internal read returned more than ${maxRows} rows, more than Publisher reads at once; it was refused rather than read in part`,
      );
      this.name = "InternalReadTooLargeError";
   }
}

/** A driver's `runSQL` options, its `rowLimit` set. */
type RunOptions = { rowLimit: number } & Record<string, unknown>;

/** The most rows to take, and any other driver option (`abortSignal`, `queryMetadata`). */
type BoundedOptions = { maxRows?: number } & Record<string, unknown>;

/** The rows of a `runSQL` result: drivers return `{rows}` or a bare array. */
export function rowsOf(result: unknown): Record<string, unknown>[] {
   if (Array.isArray(result)) return result as Record<string, unknown>[];
   const rows = (result as { rows?: unknown } | null | undefined)?.rows;
   return Array.isArray(rows) ? (rows as Record<string, unknown>[]) : [];
}

/**
 * Run `sql` on `connection` and return its whole result, or throw
 * {@link InternalReadTooLargeError} when it has more than `maxRows` rows.
 * Asks the driver for one row past the limit, so a result that fills it
 * is told from one that overflows it. Trino's driver applies a limit by
 * wrapping the statement in `SELECT * FROM (…) LIMIT n`, so on Trino pass
 * only a SELECT.
 */
export async function runSQLBounded<R>(
   connection: {
      runSQL(sql: string, options: RunOptions): Promise<R>;
   },
   sql: string,
   { maxRows = INTERNAL_READ_ROW_LIMIT, ...options }: BoundedOptions = {},
): Promise<R> {
   const result = await connection.runSQL(sql, {
      ...options,
      rowLimit: maxRows + 1,
   });
   if (rowsOf(result).length > maxRows) {
      throw new InternalReadTooLargeError(maxRows);
   }
   return result;
}

/** {@link runSQLBounded}'s rows. */
export async function boundedRows(
   connection: {
      runSQL(sql: string, options: RunOptions): Promise<unknown>;
   },
   sql: string,
   options?: BoundedOptions,
): Promise<Record<string, unknown>[]> {
   return rowsOf(await runSQLBounded(connection, sql, options));
}
