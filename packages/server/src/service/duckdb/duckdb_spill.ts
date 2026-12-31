// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which of DuckDB's read-only crypto refusals are a spill it could not write.
 *
 * DuckDB gives the same words for every encrypted write it cannot make without
 * httpfs: a spill to an encrypted temp file, an encrypted database attached, an
 * encrypted parquet file written (isDuckDBReadOnlyCryptoRefusal). So the error
 * is marked here, where the connection is known. Malloy encrypts temp files
 * only under a restricted policy, which allows no `setupSQL`, and a Malloy
 * query runs no `ATTACH` or `COPY`. On a connection that encrypts its temp
 * files, then, the refusal can only be a spill; on any other it is an
 * encrypted write, a configuration fault no retry fixes.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { causeChain, isDuckDBReadOnlyCryptoRefusal } from "../../driver_errors";

const spillRefusals = new WeakSet<Error>();

/** Whether `err`, or an error in its cause chain, is a spill DuckDB could not write. */
export function isDuckDBSpillRefusal(err: unknown): boolean {
   return [...causeChain(err)].some((e) => spillRefusals.has(e));
}

/** For a spec standing in for a connection: marks `err` as one. */
export function markDuckDBSpillRefusal(err: Error): void {
   spillRefusals.add(err);
}

interface Internals {
   normalized?: { tempFileEncryption?: unknown };
   runDuckDBQuery(sql: string): Promise<unknown>;
   runSQLStream(sql: string, options?: unknown): AsyncIterable<unknown>;
}

function mark(connection: Internals, err: unknown): void {
   if (
      connection.normalized?.tempFileEncryption === true &&
      err instanceof Error &&
      isDuckDBReadOnlyCryptoRefusal(err.message)
   ) {
      spillRefusals.add(err);
   }
}

let installed = false;

/**
 * Wraps the two ways a statement reaches DuckDB, `runDuckDBQuery` and
 * `runSQLStream`. Installed after every other patch (connection.ts), so it
 * sees the error the caller gets: the statement gate re-implements the stream
 * rather than calling the one before it.
 */
export function installDuckDBSpillMarking(): void {
   if (installed) return;
   installed = true;
   const proto = DuckDBConnection.prototype as unknown as Internals;
   const runDuckDBQuery = proto.runDuckDBQuery;
   const runSQLStream = proto.runSQLStream;
   proto.runDuckDBQuery = async function (
      this: Internals,
      sql: string,
   ): Promise<unknown> {
      try {
         return await runDuckDBQuery.call(this, sql);
      } catch (err) {
         mark(this, err);
         throw err;
      }
   };
   proto.runSQLStream = async function* (
      this: Internals,
      sql: string,
      options?: unknown,
   ): AsyncIterable<unknown> {
      try {
         yield* runSQLStream.call(this, sql, options);
      } catch (err) {
         mark(this, err);
         throw err;
      }
   };
}
