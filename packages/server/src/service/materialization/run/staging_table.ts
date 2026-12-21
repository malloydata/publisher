// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A build's staging table, written by its CTAS and dropped after it failed:
 * shared by the full build (database_build_strategy.ts) and a gated delta's
 * staged rows (incremental_delta_strategy.ts).
 */

import type { Connection as MalloyConnection } from "@malloydata/malloy";
import { logger } from "../../../logger";
import { errorCodeOf } from "../../../error_code";
import { TablePath } from "../../core/quoting";
import { withCancelSignal } from "../../sessions/scope";
import {
   castToDeclaredTypes,
   isExactIntegerOverflow,
   wideIntegerColumns,
} from "../stored_column_types";
import { isDuckLakeTable } from "./database_column_read";
import { NATIVE_SCHEMA_ROW_LIMIT } from "./database_native_types";
import type { DatabaseBuildRequest } from "./tier";

/**
 * Write `selectSQL`'s rows to the staging table, under `signal`. Into a
 * DuckLake catalog, each column the SELECT computes as a 128-bit integer
 * (DuckDB's sum of BIGINTs) is stored as DECIMAL(38,0), as an extract build
 * stores it: DuckLake would write the 128-bit type to Parquet as a DOUBLE,
 * losing every digit past 2^53. A value past 38 digits fails that cast, and
 * the CTAS runs again uncast. `suffix` follows the CTAS (a dialect's stamp).
 */
export async function createStagingTable({
   connection,
   runOptions,
   signal,
   stagingTableName,
   quotedStaging,
   selectSQL,
   suffix = "",
}: {
   connection: DatabaseBuildRequest["connection"];
   runOptions: DatabaseBuildRequest["runOptions"];
   signal: AbortSignal | undefined;
   stagingTableName: string;
   quotedStaging: string;
   selectSQL: string;
   suffix?: string;
}): Promise<Awaited<ReturnType<MalloyConnection["runSQL"]>>> {
   const ctas = (sql: string) =>
      withCancelSignal(signal, () =>
         connection.runSQL(
            `CREATE TABLE ${quotedStaging} AS (${sql})${suffix}`,
            signal ? { ...runOptions, abortSignal: signal } : runOptions,
         ),
      );
   const exactIntegers = await ducklakeExactIntegers(
      connection,
      runOptions,
      selectSQL,
      stagingTableName,
   );
   if (exactIntegers.length === 0) return ctas(selectSQL);
   try {
      return await ctas(castToDeclaredTypes(selectSQL, [], { exactIntegers }));
   } catch (err) {
      if (!isExactIntegerOverflow(err) || signal?.aborted) throw err;
      logger.warn(
         "A computed 128-bit integer has more digits than DECIMAL(38,0) keeps; the table is built with the types the build computed",
         { stagingTableName, code: errorCodeOf(err) },
      );
      await connection.runSQL(
         `DROP TABLE IF EXISTS ${quotedStaging}`,
         runOptions,
      );
      return ctas(selectSQL);
   }
}

/**
 * The columns of a DuckDB SELECT into a DuckLake catalog that it computes as
 * a 128-bit integer ({@link wideIntegerColumns}); none for any other target.
 * Read by describing the SELECT, which prepares it and runs nothing. A
 * describe that fails casts nothing: the CTAS reports the error.
 */
async function ducklakeExactIntegers(
   connection: DatabaseBuildRequest["connection"],
   runOptions: DatabaseBuildRequest["runOptions"],
   selectSQL: string,
   stagingTableName: string,
): Promise<string[]> {
   // Only DuckDB's dialect names an attached catalog, so any other target
   // answers false here without a read.
   if (!(await isDuckLakeTable(connection, stagingTableName))) return [];
   try {
      // One row per column: bounded as a schema read is, never the
      // driver's default of 10 rows.
      const described = await connection.runSQL(`DESCRIBE (${selectSQL})`, {
         ...runOptions,
         rowLimit: NATIVE_SCHEMA_ROW_LIMIT,
      });
      return wideIntegerColumns(
         (described.rows as Record<string, unknown>[]).map((r) => ({
            name: String(r.column_name ?? ""),
            type: String(r.column_type ?? ""),
         })),
      );
   } catch (err) {
      logger.warn(
         "Could not describe a DuckLake build's computed columns; storing its integers as computed",
         { stagingTableName, code: errorCodeOf(err) },
      );
      return [];
   }
}

/**
 * Drop the staging table of a build that failed. Never throws: the build's own
 * failure is what the caller reports, so a failed drop is only logged, as the
 * table it leaves behind in the warehouse.
 */
export async function dropStagingAfterFailure({
   connection,
   runOptions,
   dialect,
   stagingTableName,
   connectionName,
}: {
   connection: Pick<MalloyConnection, "runSQL">;
   runOptions: DatabaseBuildRequest["runOptions"];
   dialect: string;
   stagingTableName: string;
   connectionName: string;
}): Promise<void> {
   try {
      await connection.runSQL(
         `DROP TABLE IF EXISTS ${TablePath.renderManifest(stagingTableName, dialect)}`,
         runOptions,
      );
   } catch (cleanupErr) {
      logger.error(
         "Failed to clean up staging table after a failed build; physical leak",
         {
            stagingTableName,
            connectionName,
            cleanupCode: errorCodeOf(cleanupErr),
         },
      );
   }
}
