// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stand-in BigQuery client's dry runs, for a spec whose connection is not
 * a real BigQuery: what an author-SQL source's string fields are judged by
 * at bind and build (`serve/collation/bigquery.ts`, `resultCollations`).
 */

import { DRY_RUN_CANARY_SQL } from "../service/materialization/serve/collation/bigquery";
import recordedDryRuns from "./bigquery_dry_run_fixtures.json";

/** A table a dry run lists as referenced. */
export interface StandInTable {
   project: string;
   dataset: string;
   table: string;
}

/**
 * `createQueryJob` for a stand-in client: the connection canary answered as
 * its recorded dry run, and any other dry run as a `SELECT` that references
 * `tables`, each column it selects (`… AS \`name\``) a STRING under no
 * collation. A query that is not a dry run throws.
 */
export function bigqueryDryRunStandIn(
   tables: readonly StandInTable[],
): (options: {
   query: string;
   dryRun?: boolean;
}) => Promise<[{ metadata: unknown }]> {
   return async (options) => {
      if (options.dryRun !== true) throw new Error("not a dry run");
      if (options.query === DRY_RUN_CANARY_SQL) {
         return [{ metadata: recordedDryRuns.jobs.canary.metadata }];
      }
      const names = [
         ...new Set(
            [...options.query.matchAll(/\bas\s+`([^`]+)`/gi)].map((m) => m[1]),
         ),
      ];
      return [
         {
            metadata: {
               statistics: {
                  query: {
                     statementType: "SELECT",
                     referencedTables: tables.map((t) => ({
                        projectId: t.project,
                        datasetId: t.dataset,
                        tableId: t.table,
                     })),
                     schema: {
                        fields: names.map((name) => ({
                           name,
                           type: "STRING",
                           mode: "NULLABLE",
                        })),
                     },
                  },
               },
            },
         },
      ];
   };
}
