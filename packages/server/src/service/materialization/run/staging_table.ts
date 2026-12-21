// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A build's staging table, dropped after it failed: shared by the full
 * build's CTAS (database_build_strategy.ts) and a gated delta's staged rows
 * (incremental_delta_strategy.ts).
 */

import type { Connection as MalloyConnection } from "@malloydata/malloy";
import { logger } from "../../../logger";
import { errorCodeOf } from "../../../error_code";
import { TablePath } from "../../core/quoting";
import type { DatabaseBuildRequest } from "./tier";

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
