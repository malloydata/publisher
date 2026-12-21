// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The rule: ROLLBACK before close. On DuckDB 1.5.x, destroying or closing a
 * connection while an explicit transaction is open on a Postgres-backed
 * catalog (a `postgres` ATTACH, or a DuckLake whose catalog is in Postgres)
 * whose session the server has since terminated aborts the whole process:
 * the implicit rollback in `ClientContext::Destroy` throws out of a
 * destructor and reaches `std::terminate`. An explicit ROLLBACK (or COMMIT)
 * on the same dead session only raises a catchable error, and DuckDB clears
 * the transaction before it rolls back, so an explicit ROLLBACK first leaves
 * nothing for the close to roll back. Every connection Publisher closes with
 * a transaction possibly open therefore rolls back first (the build session's
 * `inTransaction` and `rollbackBeforeDisconnect`, the setupSQL check below,
 * and `withRolledBackTransaction` in specs), and long-lived attaches are
 * READ_ONLY autocommit. See https://github.com/duckdb/duckdb-postgres/issues/684
 * and https://github.com/duckdb/duckdb/issues/26132; fixed only in DuckDB 2.0,
 * which Publisher reaches when `@malloydata/db-duckdb` moves to it.
 */

import { errorCodeOf } from "../../error_code";
import { ConnectionError } from "../../errors";
import { logger } from "../../logger";

/** Asks whether a transaction is open: a BEGIN inside one fails, and with none open the pair leaves none. */
export const TRANSACTION_PROBE = "BEGIN; ROLLBACK";

/** DuckDB's answer to a BEGIN while a transaction is already open. */
const ALREADY_IN_TRANSACTION =
   /cannot start a transaction within a transaction/i;

/**
 * Refuse a connection whose `setupSQL` left a transaction open: the
 * connection would hold it for its whole life, and its close would abort
 * the process if a Postgres-backed catalog's session died meanwhile. Rolls
 * the transaction back before refusing, so the refused connection closes
 * cleanly. A probe failure of any other kind is rethrown as it is.
 */
export async function refuseSetupLeftTransactionOpen(
   connectionName: string,
   run: (sql: string) => Promise<unknown>,
): Promise<void> {
   try {
      await run(TRANSACTION_PROBE);
   } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      if (!ALREADY_IN_TRANSACTION.test(message)) throw error;
      await run("ROLLBACK").catch((rollbackError: unknown) => {
         // The refusal below still stands; a failed ROLLBACK leaves no transaction open.
         logger.warn(
            "Could not roll back the transaction a setupSQL left open",
            {
               connectionName,
               code: errorCodeOf(rollbackError),
            },
         );
      });
      throw new ConnectionError(
         `The setupSQL of DuckDB connection "${connectionName}" leaves a transaction open. End every transaction it begins with COMMIT or ROLLBACK.`,
         { callerSafe: true },
      );
   }
}

/** DuckDB's answer to a ROLLBACK with no transaction open. */
const NO_TRANSACTION = /no transaction is active/i;

/**
 * Best-effort ROLLBACK after a connection's setup failed: a setupSQL that
 * failed after its own BEGIN leaves that transaction open, aborted, on a
 * connection that is then closed. Never throws; logs only the error code.
 */
export async function rollBackFailedSetup(
   connectionName: string,
   run: (sql: string) => Promise<unknown>,
): Promise<void> {
   try {
      await run("ROLLBACK");
   } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      if (NO_TRANSACTION.test(message)) return;
      logger.warn(
         "Could not roll back after a DuckDB connection's setup failed",
         {
            connectionName,
            code: errorCodeOf(error),
         },
      );
   }
}
