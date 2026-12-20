// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A simulated BigQuery build's string collations, read from a dry run of
 * its build SQL (`dryRunCollations`): a real BigQuery connection whose
 * client answers recorded dry runs (`test_helpers/bigquery_dry_run_fixtures.json`)
 * and whose catalog and dataset reads are stubbed. A column reads as a
 * build's contract records it, and one the dry run leaves unproved is absent
 * (unknown), never binary.
 */

import { BigQueryConnection } from "@malloydata/db-bigquery";
import type { Connection } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import recordedDryRuns from "../../test_helpers/bigquery_dry_run_fixtures.json";
import { recordConnectionType } from "../connections/connection_type";
import { PUBLISHER } from "../connections/types/publisher";
import { DRY_RUN_CANARY_SQL } from "./serve/collation/bigquery";
import {
   dryRunCollations,
   SimulationCache,
   simulateTable,
} from "./simulated_build";
import { ReadBudget } from "./simulation_facts";

type Job = { metadata: unknown };
const JOBS = recordedDryRuns.jobs as unknown as Record<string, Job>;

/**
 * A BigQuery connection whose dry runs answer `job` (the canary, its
 * recorded one) or throw `failure`; whose catalog lists
 * `bigquery-public-data.samples.shakespeare` as a base table, holding
 * `collated` columns, or fails when `catalogFails`; and whose datasets set
 * `defaultCollation`, or fail to read when `datasetFails`. Records each SQL
 * dry-run, catalog read and dataset read.
 */
function connectionAnswering(args: {
   job?: Job;
   failure?: Error;
   collated?: Record<string, string>;
   catalogFails?: true;
   defaultCollation?: string;
   datasetFails?: true;
}): {
   connection: Connection;
   dryRuns: string[];
   canaries: number[];
   catalogReads: string[];
   datasetReads: string[];
} {
   const connection = new BigQueryConnection({
      name: "bq",
      projectId: "proj",
      billingProjectId: "proj",
      location: "US",
   });
   const dryRuns: string[] = [];
   const canaries: number[] = [];
   const catalogReads: string[] = [];
   const datasetReads: string[] = [];
   const stub = connection as unknown as Record<string, unknown>;
   stub.bigQuery = {
      dataset: (id: string) => ({
         getMetadata: async () => {
            datasetReads.push(id);
            if (args.datasetFails) throw new Error("Exceeded rate limits");
            return [
               args.defaultCollation
                  ? { defaultCollation: args.defaultCollation }
                  : {},
            ];
         },
      }),
      createQueryJob: async (options: { query: string; dryRun?: boolean }) => {
         if (options.dryRun !== true) throw new Error("not a dry run");
         if (options.query === DRY_RUN_CANARY_SQL) {
            canaries.push(1);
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
      catalogReads.push(sql);
      if (args.catalogFails) throw new Error("Exceeded rate limits");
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
   return {
      connection: connection as unknown as Connection,
      dryRuns,
      canaries,
      catalogReads,
      datasetReads,
   };
}

/** The recorded dry run of `COLLATE(word, 'und:ci')` beside plain `corpus`. */
const COLLATE_PROBE = JOBS.collateProbe;
const COLLATE_PROBE_SQL = (COLLATE_PROBE as unknown as { sql: string }).sql;
const COLUMNS = ["probe_value_0", "probe_value_1"];

/** `dryRunCollations` of `columns` of one SQL, built into `ds.t`, in `reads`. */
const read = (
   connection: Connection,
   columns: readonly string[] = COLUMNS,
   reads: Map<string, Promise<unknown>> = new Map(),
   sql = "SELECT …",
) => dryRunCollations({ connection, sql, columns, tableName: "ds.t", reads });

describe("a simulated BigQuery build's collations, from a dry run", () => {
   it("names a plain column binary and a collated one as the result schema names it", async () => {
      const { connection, dryRuns } = connectionAnswering({
         job: COLLATE_PROBE,
      });
      const got = await read(connection);
      expect([...got]).toEqual([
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
      const got = await read(connection);
      // The collated column still reads its collation; the plain one is
      // absent, which the caller judges unknown.
      expect([...got]).toEqual([["probe_value_0", "bigquery:und:ci"]]);
   });

   it("leaves a column the result schema does not name unproved", async () => {
      const { connection } = connectionAnswering({ job: COLLATE_PROBE });
      const got = await read(connection, ["probe_value_1", "not_in_schema"]);
      expect([...got]).toEqual([["probe_value_1", "binary"]]);
   });

   it("throws when the dry run fails, so the caller reads again", async () => {
      const { connection } = connectionAnswering({
         failure: new Error("Exceeded rate limits"),
      });
      await expect(read(connection)).rejects.toThrow(
         "the build SQL's dry run failed",
      );
   });

   it("throws when a dataset the build SQL reads cannot be read, so the caller reads again", async () => {
      const { connection } = connectionAnswering({
         job: COLLATE_PROBE,
         catalogFails: true,
      });
      await expect(read(connection)).rejects.toThrow(
         "a dataset the build SQL reads could not be read",
      );
   });

   it("leaves a plain column unproved when the destination dataset sets a default collation", async () => {
      const { connection, datasetReads } = connectionAnswering({
         job: COLLATE_PROBE,
         defaultCollation: "und:ci",
      });
      // A build's CREATE TABLE gives the plain column the dataset's default;
      // the explicitly collated one keeps its own.
      expect([...(await read(connection))]).toEqual([
         ["probe_value_0", "bigquery:und:ci"],
      ]);
      expect(datasetReads).toEqual(["ds"]);
   });

   it("throws when the destination dataset cannot be read", async () => {
      const { connection } = connectionAnswering({
         job: COLLATE_PROBE,
         datasetFails: true,
      });
      await expect(read(connection)).rejects.toThrow("Exceeded rate limits");
   });

   it("reads the canary, each catalog and the destination once per run, across its tables", async () => {
      const { connection, dryRuns, canaries, catalogReads, datasetReads } =
         connectionAnswering({ job: COLLATE_PROBE });
      const reads = new Map<string, Promise<unknown>>();
      await read(connection, COLUMNS, reads, "SELECT 1");
      await read(connection, COLUMNS, reads, "SELECT 2");
      expect(dryRuns).toEqual(["SELECT 1", "SELECT 2"]);
      expect(canaries).toHaveLength(1);
      expect(catalogReads).toHaveLength(1);
      expect(datasetReads).toEqual(["ds"]);
   });

   it("proves nothing through a publisher proxy, which runs no dry run here", async () => {
      const { connection, dryRuns } = connectionAnswering({
         job: COLLATE_PROBE,
      });
      recordConnectionType(connection, PUBLISHER.type, {
         config: { type: PUBLISHER.type },
      });
      const got = await read(connection);
      expect(got.size).toBe(0);
      expect(dryRuns).toEqual([]);
   });
});

describe("a simulated BigQuery table's strings, through simulateTable", () => {
   /** One table simulated over `connection`, whose build SQL is the probe's. */
   async function simulated(connection: Connection) {
      const stub = connection as unknown as Record<string, unknown>;
      stub.fetchSchemaForSQLStruct = async () => ({
         structDef: {
            fields: COLUMNS.map((name) => ({ name, type: "string" })),
         },
      });
      const notes: unknown[] = [];
      const table = await simulateTable(
         {
            address: "addr",
            sourceID: "s@m",
            source: {
               name: "s",
               connectionName: "bq",
               dialect: { name: "standardsql" },
            } as never,
            physicalTableName: "ds.s_table",
            materializedTableId: "mt",
         },
         {
            runPlan: {
               connections: new Map([["bq", connection]]),
               tables: {},
            } as never,
            sql: COLLATE_PROBE_SQL,
            readSQL: COLLATE_PROBE_SQL,
            builtAt: "2026-12-07T00:00:00.000Z",
            cache: new SimulationCache(),
            origin: undefined,
            packagePath: "/pkg",
            note: (n) => notes.push(n),
            budget: new ReadBudget(10_000, 5_000),
            bigqueryReads: new Map(),
         },
      );
      return { table, notes };
   }

   it("stores each string under the collation the dry run names, and states it", async () => {
      const { connection } = connectionAnswering({ job: COLLATE_PROBE });
      const { table } = await simulated(connection);
      expect([...table.collations.byColumn]).toEqual([
         ["probe_value_0", "bigquery:und:ci"],
         ["probe_value_1", "binary"],
      ]);
      expect(table.contract.columns.map((c) => [c.name, c.collation])).toEqual([
         ["probe_value_0", "bigquery:und:ci"],
         ["probe_value_1", "binary"],
      ]);
      expect(table.facts.filter((f) => f.fact === "collation")).toEqual([
         {
            fact: "collation",
            value: "bigquery:und:ci: probe_value_0; binary: probe_value_1",
            basis: "exact",
            method: "build_sql",
         },
      ]);
   });

   it("predicts a plain string unknown, never binary, when the destination dataset sets a default collation", async () => {
      const { connection } = connectionAnswering({
         job: COLLATE_PROBE,
         defaultCollation: "und:ci",
      });
      const { table } = await simulated(connection);
      expect(table.collations.byColumn.get("probe_value_0")).toBe(
         "bigquery:und:ci",
      );
      expect(table.collations.byColumn.get("probe_value_1")).toBe(
         "predicted:unknown",
      );
   });
});
