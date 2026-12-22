// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Gives an empty DuckLake table the statistics row its catalog lacks.
 *
 * DuckLake writes a table's row in `ducklake_table_stats` with the first rows
 * committed to it, so a table that never held one has none. DuckLake 1.0 on
 * DuckDB 1.5 does not cache that absence: planning a query reads the statistics
 * from the catalog again for every use of the table. DuckLake for DuckDB 2.0
 * caches it, and this module can go when Publisher moves there.
 *
 * {@link leaveTableStats} inserts one all-NULL row and deletes it in one
 * transaction, so no reader sees the row. It works only for a row DuckLake
 * holds inlined: deleting every row of an uncommitted data file drops the file
 * and its statistics with it. All NULL, because DuckLake answers `min` and
 * `max` from these statistics, and a value would stay in them after the delete.
 *
 * It never fails the write it follows: a table left without the row is only slower.
 */

import type { DuckDBConnection } from "@malloydata/db-duckdb";
import { errorCodeOf } from "../../error_code";
import { logger } from "../../logger";
import { quoteIdentifier } from "../core/quoting";
import { runInternalSQL } from "../duckdb/duckdb_lockdown";
import { escapeSQL, runSQLRows } from "../duckdb/duckdb_session_setup";
import {
   inTransaction,
   type IsolatedSessionConnection,
} from "../materialization";
import { STORAGE_DIALECT } from "../materialization/domain/dialect";
import { commitMessageSql } from "../materialization/domain/duckdb_sql";

const q = (name: string) => quoteIdentifier(name, STORAGE_DIALECT);

interface EmptyTable {
   destinationName: string;
   schemaName: string;
   tableName: string;
   /** The snapshot's author. */
   author: string;
   /** Throws when the caller's exclusion on the table is gone; called right before the commit. */
   assertLockHeld: () => Promise<void>;
}

/** Whether the catalog, its metadata tables at `meta`, holds the statistics row of the live table; a read that fails throws. */
async function hasTableStats(
   session: DuckDBConnection,
   table: EmptyTable,
   meta: string,
): Promise<boolean> {
   const [row] = runSQLRows(
      await runInternalSQL(
         session,
         `SELECT count(*) AS n FROM ${meta}.ducklake_table_stats x ` +
            `JOIN ${meta}.ducklake_table t ON t.table_id = x.table_id ` +
            `JOIN ${meta}.ducklake_schema s ON s.schema_id = t.schema_id ` +
            `WHERE lower(s.schema_name) = lower('${escapeSQL(table.schemaName)}') AND lower(t.table_name) = lower('${escapeSQL(table.tableName)}') ` +
            "AND s.end_snapshot IS NULL AND t.end_snapshot IS NULL",
      ),
   );
   return Number(row?.n ?? 0) > 0;
}

/**
 * Sets the inlining limit this session's attach uses, and leaves the catalog's
 * recorded one as it was: DuckLake applies `set_option` to the attach at once
 * and does not take it back on a rollback. A recorded 0 overrides
 * `ducklake_default_data_inlining_row_limit`, and a committed change would make
 * two concurrent loads conflict on the catalog's one options row.
 */
async function setSessionInliningLimit(
   session: DuckDBConnection,
   destinationName: string,
   limit: number,
): Promise<void> {
   await session.runSQL("BEGIN TRANSACTION");
   try {
      await session.runSQL(
         `CALL ${q(destinationName)}.set_option('data_inlining_row_limit', ${limit})`,
      );
   } finally {
      await session.runSQL("ROLLBACK");
   }
}

/**
 * Leaves the statistics row of a table that holds no row, in a snapshot of its
 * own. The caller has just committed the table's write, holds its lock, and
 * knows it is empty; `unlessPresentIn`, the quoted name of the catalog's
 * metadata tables, first looks there for the row, for a table that may already
 * have it.
 *
 * Not for a table with a NOT NULL column (the row cannot be all NULL), nor one
 * DuckLake does not inline (a VARIANT or GEOMETRY column): both stay as they are.
 */
export async function leaveTableStats(
   session: IsolatedSessionConnection,
   table: EmptyTable,
   unlessPresentIn?: string,
): Promise<void> {
   const { destinationName, schemaName, tableName } = table;
   const target = [destinationName, schemaName, tableName].map(q).join(".");
   try {
      if (
         unlessPresentIn &&
         (await hasTableStats(session, table, unlessPresentIn))
      ) {
         return;
      }
      const columns = runSQLRows(
         await runInternalSQL(session, `DESCRIBE ${target}`),
      );
      if (columns.some((c) => c.null === "NO")) return;
      const [recorded] = runSQLRows(
         await runInternalSQL(
            session,
            `SELECT value FROM ducklake_options('${escapeSQL(destinationName)}') WHERE option_name = 'data_inlining_row_limit' AND scope = 'GLOBAL'`,
         ),
      );
      // A catalog that records a limit above zero inlines the row as it is.
      const raise = !(Number(recorded?.value ?? 0) > 0);
      if (raise) await setSessionInliningLimit(session, destinationName, 1);
      try {
         await inTransaction(
            session,
            target,
            async () => {
               await session.runSQL(
                  `INSERT INTO ${target} VALUES (${columns.map(() => "NULL").join(", ")})`,
               );
               await session.runSQL(`DELETE FROM ${target}`);
               await session.runSQL(
                  commitMessageSql(
                     destinationName,
                     table.author,
                     `statistics ${schemaName}.${tableName}`,
                  ),
               );
               await table.assertLockHeld();
            },
            "Failed to roll back an empty table's statistics",
         );
      } finally {
         if (raise) await setSessionInliningLimit(session, destinationName, 0);
      }
   } catch (error) {
      logger.warn(
         "Could not leave an empty table's statistics in its DuckLake catalog; queries that read it plan more slowly",
         { schema: schemaName, table: tableName, code: errorCodeOf(error) },
      );
   }
}
