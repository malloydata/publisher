// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A simulated BigQuery build's string collations, read from a dry run of
 * its build SQL (`dryRunCollations`): a real BigQuery connection whose
 * client answers recorded dry runs (`test_helpers/bigquery_dry_run_fixtures.json`)
 * and whose catalog reads are stubbed. A column reads as a build's contract
 * records it, and one the dry run leaves unproved is absent (unknown), never
 * binary.
 */

import { BigQueryConnection } from "@malloydata/db-bigquery";
import type { Connection } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import recordedDryRuns from "../../test_helpers/bigquery_dry_run_fixtures.json";
import { recordConnectionType } from "../connection_type";
import { PUBLISHER } from "../dialects/publisher";
import { DRY_RUN_CANARY_SQL } from "./serve/collation/bigquery";
import { dryRunCollations } from "./simulated_build";

type Job = { metadata: unknown };
const JOBS = recordedDryRuns.jobs as unknown as Record<string, Job>;

/**
 * A BigQuery connection whose dry runs answer `job` (the canary, its
 * recorded one) or throw `failure`, and whose catalog lists
 * `bigquery-public-data.samples.shakespeare` as a base table, holding
 * `collated` columns.
 */
function connectionAnswering(args: {
   job?: Job;
   failure?: Error;
   collated?: Record<string, string>;
}): { connection: Connection; dryRuns: string[] } {
   const connection = new BigQueryConnection({
      name: "bq",
      projectId: "proj",
      billingProjectId: "proj",
      location: "US",
   });
   const dryRuns: string[] = [];
   const stub = connection as unknown as Record<string, unknown>;
   stub.bigQuery = {
      createQueryJob: async (options: { query: string; dryRun?: boolean }) => {
         if (options.dryRun !== true) throw new Error("not a dry run");
         if (options.query === DRY_RUN_CANARY_SQL) {
            return [{ metadata: JOBS.canary.metadata }];
         }
         dryRuns.push(options.query);
         if (args.failure) throw args.failure;
         return [{ metadata: args.job?.metadata }];
      },
   };
   stub.runSQL = async (sql: string) => {
      if (
         !sql.includes("`bigquery-public-data`.`samples`.INFORMATION_SCHEMA")
      ) {
         throw new Error(`unexpected SQL: ${sql}`);
      }
      const rows = [
         {
            table_name: "shakespeare",
            table_type: "BASE TABLE",
            path: "",
            collation_name: "",
         },
         ...Object.entries(args.collated ?? {}).map(([path, c]) => ({
            table_name: "shakespeare",
            table_type: "",
            path,
            collation_name: c,
         })),
      ];
      return { rows, totalRows: rows.length };
   };
   return { connection: connection as unknown as Connection, dryRuns };
}

/** The recorded dry run of `COLLATE(word, 'und:ci')` beside plain `corpus`. */
const COLLATE_PROBE = JOBS.collateProbe;
const COLUMNS = ["probe_value_0", "probe_value_1"];

describe("a simulated BigQuery build's collations, from a dry run", () => {
   it("names a plain column binary and a collated one as the result schema names it", async () => {
      const { connection, dryRuns } = connectionAnswering({
         job: COLLATE_PROBE,
      });
      const read = await dryRunCollations(connection, "SELECT …", COLUMNS);
      expect([...read]).toEqual([
         ["probe_value_0", "bigquery:und:ci"],
         ["probe_value_1", "binary"],
      ]);
      expect(dryRuns).toEqual(["SELECT …"]);
   });

   it("leaves a column with no collation unproved when a table it reads holds a collated column", async () => {
      const { connection } = connectionAnswering({
         job: COLLATE_PROBE,
         collated: { word: "und:ci" },
      });
      const read = await dryRunCollations(connection, "SELECT …", COLUMNS);
      // The collated column still reads its collation; the plain one is
      // absent, which the caller judges unknown.
      expect([...read]).toEqual([["probe_value_0", "bigquery:und:ci"]]);
   });

   it("leaves a column the result schema does not name unproved", async () => {
      const { connection } = connectionAnswering({ job: COLLATE_PROBE });
      const read = await dryRunCollations(connection, "SELECT …", [
         "probe_value_1",
         "not_in_schema",
      ]);
      expect([...read]).toEqual([["probe_value_1", "binary"]]);
   });

   it("throws when the dry run fails, so the caller reads again", async () => {
      const { connection } = connectionAnswering({
         failure: new Error("Exceeded rate limits"),
      });
      await expect(
         dryRunCollations(connection, "SELECT …", COLUMNS),
      ).rejects.toThrow("the build SQL's dry run failed");
   });

   it("proves nothing through a publisher proxy, which runs no dry run here", async () => {
      const { connection, dryRuns } = connectionAnswering({
         job: COLLATE_PROBE,
      });
      recordConnectionType(connection, PUBLISHER.type, {
         config: { type: PUBLISHER.type },
      });
      const read = await dryRunCollations(connection, "SELECT …", COLUMNS);
      expect(read.size).toBe(0);
      expect(dryRuns).toEqual([]);
   });
});
