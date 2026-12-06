// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract's table after its build, for the build event
 * (`materialization.build.finished`'s `storedTable`): how many live Parquet
 * files it is, and their bytes. A query's `storageRead` counts the files it
 * read; these say how many there were to read.
 *
 * Read from the DuckLake catalog alone (`ducklake_list_files`), on a session
 * the build already holds with the destination attached: one catalog query,
 * no read of a file. `bytes` counts data and delete files, as the table stats
 * route does (ducklake_table_stats.ts), so the two agree on one table.
 * Inlined rows have no file and count in neither.
 */

import { escapeSQL } from "../../duckdb_session_setup";
import { logger } from "../../../logger";
import { errorCodeOf } from "../../../error_code";
import type { StoredTableFacts } from "./run_telemetry";

export type { StoredTableFacts };

function rowsOf(result: unknown): Record<string, unknown>[] {
   const rows = (result as { rows?: unknown } | null)?.rows;
   return Array.isArray(rows) ? (rows as Record<string, unknown>[]) : [];
}

function numberOf(value: unknown): number {
   const n = typeof value === "bigint" ? Number(value) : Number(value);
   return Number.isFinite(n) ? n : 0;
}

/**
 * The facts of `schema.table` in the destination attached as
 * `destinationName` on `session`. Undefined, logged, when they cannot be
 * read: a build event without them, never a failed build.
 */
export async function readStoredTableFactsOn(
   session: { runSQL(sql: string): Promise<unknown> },
   destinationName: string,
   schema: string,
   table: string,
): Promise<StoredTableFacts | undefined> {
   const files =
      `ducklake_list_files('${escapeSQL(destinationName)}', '${escapeSQL(table)}', ` +
      `schema => '${escapeSQL(schema)}')`;
   try {
      // Sizes only: the listing's other columns carry encryption keys.
      const [listed] = rowsOf(
         await session.runSQL(
            "SELECT count(*) AS files, " +
               "coalesce(sum(data_file_size_bytes), 0) + coalesce(sum(delete_file_size_bytes), 0) AS bytes " +
               `FROM ${files}`,
         ),
      );
      return { files: numberOf(listed?.files), bytes: numberOf(listed?.bytes) };
   } catch (error) {
      logger.warn(
         "Could not read an extract table's files after its build; its build event carries no storedTable",
         { destinationName, code: errorCodeOf(error) },
      );
      return undefined;
   }
}
