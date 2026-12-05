// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A BigQuery database table's collation, judged by the lookup over what a
 * bind recorded of the catalog: a BigQuery connection compiled for real,
 * whose schema reads and SQL are stubbed (no warehouse). A column with a
 * collation (`und:ci`, written on the column, or resolved into it from a
 * table's or a dataset's default) is kept only when the table's build
 * recorded the same collation. Untested against a real BigQuery.
 */

import { BigQueryConnection } from "@malloydata/db-bigquery";
import { type Connection, SingleConnectionRuntime } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import { DRY_RUN_CANARY_SQL } from "./bigquery";
import type { GateReads } from "../../reads/gate_reads_types";
import { lookupStoredRefusal } from "../admission_lookup";
import { makeSnapshot } from "../../domain/binding";
import { parseContract } from "../../domain/column_contract";
import {
   readStringCapabilities,
   recordStringCapabilities,
} from "../source_capability";
import recordedDryRuns from "../../../../test_helpers/bigquery_dry_run_fixtures.json";

/** A dry-run job the stub's client answers with: its metadata, or its error. */
type DryRunJob =
   | { metadata: unknown }
   | {
        error: {
           code: number;
           message: string;
           errors?: { reason?: string }[];
        };
     };

/** The recorded dry runs (`test_helpers/bigquery_dry_run_fixtures.json`). */
const DRY_RUNS = recordedDryRuns.jobs as unknown as Record<
   string,
   DryRunJob & { sql: string }
>;

/** What the stub's catalog answers. */
interface Catalog {
   location?: string;
   /**
    * The location `datasets.list` names for every dataset of a project, or
    * "none" when it lists no dataset; absent, the client cannot be reached.
    */
   listed?: string;
   /**
    * Each project's datasets that hold a collated column, or a failure:
    * `fail`, refused for want of a permission (a 403 whose reason is
    * `accessDenied`, as BigQuery answers a dataset-scoped account);
    * `fail_bare`, an "Access Denied" naming no reason; `rate_limited`, a 403
    * whose reason is `rateLimitExceeded`; `not_found`, a 404, as BigQuery
    * answers a project that does not exist.
    */
   projects?: Record<
      string,
      string[] | "fail" | "fail_bare" | "rate_limited" | "not_found"
   >;
   /**
    * The dry-run job the client answers each SQL with (a recorded job's
    * metadata, or its error); absent, the client runs no dry run.
    */
   dryRun?: (sql: string) => DryRunJob | undefined;
   /** The connection's setup SQL. */
   setupSQL?: string;
   /** Tables (`dataset.table`) a project-wide read does not see. */
   unseen?: string[];
   /** Tables (`dataset.table`) a dataset's own read does not see. */
   unseenInDataset?: string[];
   /** Each table's type, by `dataset.table`; absent, a base table. */
   types?: Record<string, string>;
   /** Each dataset's collated columns, by table, then path; or a failure. */
   datasets?: Record<string, Record<string, Record<string, string>> | "fail">;
   /** Every table's schema; absent, `(id, region)`. */
   fields?: { name: string; type: string }[];
   /** An `.sql()` source's schema by its SQL, where it is not {@link fields}. */
   selectFields?: (selectStr: string) => unknown[] | undefined;
   /** The connection's digest cannot be read (`getDigest` throws). */
   noDigest?: true;
   /** The connection canary's dry run; absent, the recorded one. */
   canary?: DryRunJob;
}

/** Every table the model names, by project, then dataset. */
const TABLES: Record<string, Record<string, string[]>> = {
   proj: {
      ds: ["plain_t", "ci_t", "copy_t"],
      ds2: ["other_t"],
      ecomm_e2e: ["users"],
   },
   "other-project": { ds: ["t"] },
   "bigquery-public-data": { samples: ["shakespeare"] },
};

/**
 * A BigQuery connection (project `proj`) whose table schemas are
 * `(id, region)`, and whose `INFORMATION_SCHEMA` reads answer `catalog`,
 * recording each SQL it was sent and each region read.
 */
function stubBigQuery(catalog: Catalog): {
   connection: Connection;
   sent: string[];
   regions: string[];
   dryRuns: string[];
} {
   const connection = new BigQueryConnection({
      name: "bq",
      projectId: "proj",
      billingProjectId: "proj",
      ...(catalog.location ? { location: catalog.location } : {}),
      ...(catalog.setupSQL ? { setupSQL: catalog.setupSQL } : {}),
   });
   const sent: string[] = [];
   const regions: string[] = [];
   const dryRuns: string[] = [];
   const stub = connection as unknown as Record<string, unknown>;
   if (catalog.noDigest) {
      stub.getDigest = () => {
         throw new Error("no digest");
      };
   }
   stub.bigQuery = {
      ...(catalog.dryRun
         ? {
              createQueryJob: async (options: {
                 query: string;
                 dryRun?: boolean;
              }) => {
                 if (options.dryRun !== true) throw new Error("not a dry run");
                 dryRuns.push(options.query);
                 const job =
                    options.query === DRY_RUN_CANARY_SQL
                       ? (catalog.canary ?? DRY_RUNS.canary)
                       : catalog.dryRun?.(options.query);
                 if (job === undefined) throw new Error("no recorded job");
                 if ("error" in job) {
                    throw Object.assign(new Error(job.error.message), {
                       code: job.error.code,
                       errors: job.error.errors,
                    });
                 }
                 return [{ metadata: job.metadata }];
              },
           }
         : {}),
      getDatasets: async () => {
         if (catalog.listed === undefined) throw new Error("no credentials");
         return [
            catalog.listed === "none"
               ? []
               : [{ metadata: { location: catalog.listed } }],
         ];
      },
   };
   const fields = catalog.fields ?? [
      { name: "id", type: "number" },
      { name: "region", type: "string" },
   ];
   stub.fetchTableSchema = async (tableName: string, tablePath: string) => ({
      type: "table",
      name: tableName,
      tablePath,
      connection: "bq",
      dialect: "standardsql",
      fields,
   });
   stub.fetchSelectSchema = async (sqlRef: { selectStr: string }) => ({
      type: "sql_select",
      name: "s",
      selectStr: sqlRef.selectStr,
      connection: "bq",
      dialect: "standardsql",
      fields: catalog.selectFields?.(sqlRef.selectStr) ?? fields,
   });
   const typeOf = (key: string) => catalog.types?.[key] ?? "BASE TABLE";
   const answer = async (
      sql: string,
   ): Promise<{ rows: Record<string, unknown>[] }> => {
      sent.push(sql);
      const region =
         /FROM `([^`]+)`\.`region-([^`]+)`\.INFORMATION_SCHEMA/.exec(sql);
      if (region) {
         regions.push(region[2]);
         const project = region[1];
         const collated = catalog.projects?.[project] ?? [];
         if (collated === "fail") {
            throw Object.assign(new Error("Access Denied"), {
               code: 403,
               errors: [{ reason: "accessDenied" }],
            });
         }
         if (collated === "fail_bare") throw new Error("Access Denied");
         if (collated === "not_found") {
            throw Object.assign(new Error(`Not found: Project ${project}`), {
               code: 404,
               errors: [{ reason: "notFound" }],
            });
         }
         if (collated === "rate_limited") {
            throw Object.assign(new Error("Exceeded rate limits"), {
               code: 403,
               errors: [{ reason: "rateLimitExceeded" }],
            });
         }
         if (sql.includes(".TABLES")) {
            const wanted = [...sql.matchAll(/'([^']+)'/g)].map((m) => m[1]);
            const held = Object.entries(TABLES[project] ?? {}).flatMap(
               ([d, ts]) => ts.map((t) => `${d}.${t}`),
            );
            return {
               rows: wanted
                  .filter((w) => held.includes(w))
                  .filter((w) => !(catalog.unseen ?? []).includes(w))
                  .map((w) => {
                     const [d, t] = w.split(".");
                     return {
                        table_schema: d,
                        table_name: t,
                        table_type: typeOf(w),
                     };
                  }),
            };
         }
         return {
            rows: collated.map((d) => ({ table_schema: d })),
         };
      }
      const dataset = /FROM `([^`]+)`(?:\.`([^`]+)`)?\.INFORMATION_SCHEMA/.exec(
         sql,
      );
      if (!dataset) throw new Error(`unexpected SQL: ${sql}`);
      const name = dataset[2] ? `${dataset[1]}.${dataset[2]}` : dataset[1];
      const cols = catalog.datasets?.[name] ?? {};
      if (cols === "fail") throw new Error("Access Denied");
      const project = dataset[2] ? dataset[1] : "proj";
      const datasetName = dataset[2] ?? dataset[1];
      const names = (TABLES[project]?.[datasetName] ?? []).filter(
         (t) =>
            !(catalog.unseenInDataset ?? []).includes(`${datasetName}.${t}`),
      );
      return {
         rows: names.flatMap((table) => [
            {
               table_name: table,
               table_type: typeOf(`${datasetName}.${table}`),
               path: "",
               collation_name: "",
            },
            ...Object.entries(cols[table] ?? {}).map(([path, c]) => ({
               table_name: table,
               table_type: "",
               path,
               collation_name: c,
            })),
         ]),
      };
   };
   // One whole page: every row the read holds, as many as `totalRows` says.
   stub.runSQL = async (sql: string) => {
      const { rows } = await answer(sql);
      return { rows, totalRows: rows.length };
   };
   return {
      connection: connection as unknown as Connection,
      sent,
      regions,
      dryRuns,
   };
}

const MODEL = `##! experimental { sql_functions }
source: plain is bq.table('proj.ds.plain_t')
source: ci is bq.table('proj.ds.ci_t')
source: other is bq.table('ds2.other_t')
source: joined is bq.table('proj.ds.plain_t') extend {
  join_one: o is bq.table('ds2.other_t') on o.id = id
}
source: authored is bq.sql("SELECT 1 AS id, 'a' AS region FROM proj.ds.plain_t")
source: elsewhere is bq.sql("SELECT id, region FROM \`other-project.ds.t\`")
source: wild is bq.table('x.proj.ds.plain_t')
source: plain_sql is plain extend {
  dimension: r is sql_string("UPPER(\${region})")
}
`;

/** `ci_t` in `proj.ds` holds an und:ci column. */
const CI_DS = { ci_t: { region: "und:ci" } };

/** Reads that compare a string, as a gate's or a query's filter's would. */
const STRING_READS: GateReads = {
   names: new Set(["region"]),
   columns: [["region"]],
   unresolved: false,
   scoped: true,
   gated: false,
   equalityOnly: false,
   entryPaths: [["region"]],
   entryPathsComplete: true,
   comparesNoString: false,
};

/**
 * A BigQuery database table's stored side, looked up: the source's side from
 * what a bind recorded of the catalog, the table's from the collation its
 * build recorded in its contract. The lookup twin of the probe path's five
 * cases, with the same outcomes: a table is kept only when every collated
 * column it records is the one its source compares under, and declined
 * for any other collation, on either side.
 */
describe("a BigQuery database table, looked up", () => {
   const stored = async (
      catalog: Catalog,
      query: string,
      collation: string | null,
   ) => {
      const { connection } = stubBigQuery(catalog);
      const runtime = new SingleConnectionRuntime({ connection });
      const materializer = runtime.loadModel(MODEL);
      recordStringCapabilities(
         runtime,
         await readStringCapabilities({
            modelDef: (await materializer.getModel())._modelDef,
            load: (q) => materializer.loadQuery(q),
            connection: async () => connection,
         }),
      );
      const contract = parseContract({
         v: 1,
         dialect: "standardsql",
         columns: [
            { name: "id", nativeType: "INT64", collation: null },
            { name: "region", nativeType: "STRING", collation },
         ],
      })!;
      return lookupStoredRefusal({
         tables: [
            {
               tier: "database",
               tablePath: "proj.ds.copy_t",
               virtualHandle: "h",
            },
         ],
         authorRunnable: materializer.loadQuery(query),
         reads: STRING_READS,
         bind: makeSnapshot(
            [],
            {},
            undefined,
            undefined,
            new Map([["h", contract]]),
         ),
      });
   };
   const UNMATCHED =
      "a stored table compares strings under a unknown collation (a BigQuery table unmatched)";

   it("is kept when neither it nor its source holds a collated string", async () => {
      expect(
         await stored(
            { location: "US" },
            "run: plain -> { group_by: region }",
            null,
         ),
      ).toBeUndefined();
   });

   it("answers live when its source lost the collation its copy kept", async () => {
      expect(
         await stored(
            {
               location: "US",
               projects: { proj: ["ds"] },
               datasets: { "proj.ds": { copy_t: { region: "und:ci" } } },
            },
            "run: plain -> { group_by: region }",
            "bigquery:und:ci",
         ),
      ).toBe(UNMATCHED);
   });

   it("answers live when its source's column is collated and its own is not", async () => {
      expect(
         await stored(
            {
               location: "US",
               projects: { proj: ["ds"] },
               datasets: { "proj.ds": CI_DS },
            },
            "run: ci -> { group_by: region }",
            null,
         ),
      ).toBe(UNMATCHED);
   });

   it("is kept when its column recorded the source's collation", async () => {
      expect(
         await stored(
            {
               location: "US",
               projects: { proj: ["ds"] },
               datasets: {
                  "proj.ds": { ...CI_DS, copy_t: { region: "und:ci" } },
               },
            },
            "run: ci -> { group_by: region }",
            "bigquery:und:ci",
         ),
      ).toBeUndefined();
   });

   it("is kept, at a string grain, when its contract recorded bigquery:NULL (0.18.0 to 0.18.2) for an uncollated column", async () => {
      // BigQuery's catalog reports an uncollated column's collation_name as
      // the string 'NULL', which those builds recorded as a collation.
      expect(
         await stored(
            { location: "US" },
            "run: plain -> { group_by: region }",
            "bigquery:NULL",
         ),
      ).toBeUndefined();
   });

   it("answers live when its column recorded another collation", async () => {
      expect(
         await stored(
            {
               location: "US",
               projects: { proj: ["ds"] },
               datasets: {
                  "proj.ds": { ...CI_DS, copy_t: { region: "und:cs" } },
               },
            },
            "run: ci -> { group_by: region }",
            "bigquery:und:cs",
         ),
      ).toBe(UNMATCHED);
   });
});
