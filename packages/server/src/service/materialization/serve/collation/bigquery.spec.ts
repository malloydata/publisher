// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A BigQuery database table's collation, judged by the lookup
 * (`lookupStoredRefusal`) over what a bind recorded of the catalog
 * (`source_capability.ts`, which `recordStringCapabilitiesAtLoad` runs for
 * every loaded model): a BigQuery connection compiled for real, whose schema
 * reads and SQL are stubbed (no warehouse). A column with a collation
 * (`und:ci`, written on the column, or resolved into it from a table's or a
 * dataset's default) compares case-insensitively live, and a table built in
 * BigQuery keeps it; a table is kept only when its build recorded, column by
 * column, the collation its source compares under.
 *
 * The source's side is read as the bind reads it. The project is read first,
 * in the connection's location: one with no collated column answers for
 * every table in it. Only a dataset it lists is read table by table. When the
 * project read is refused (a dataset-scoped account) and the model's tables
 * are all known (`.table()` sources) in a few datasets, each dataset's own
 * catalog is read instead, as a dataset's READER may; a view is proved
 * project-wide only. Author SQL (an `.sql()` source, a raw SQL expression) is
 * judged field by field from a dry run. A COLLATE in the query's SQL, a
 * failed or denied read, and anything the bind did not prove answer live.
 * Untested against a real BigQuery.
 */

import { ModelFacts } from "../../../model/version_facts";
import { BigQueryConnection } from "@malloydata/db-bigquery";
import {
   type Connection,
   type QueryMaterializer,
   SingleConnectionRuntime,
} from "@malloydata/malloy";
import { beforeAll, describe, expect, it } from "bun:test";
import { DRY_RUN_CANARY_SQL } from "./bigquery";
import type { GateReads } from "../../reads/gate_reads_types";
import { resultReadsOfQuery } from "../../reads/result_reads";
import { lookupStoredRefusal } from "../admission_lookup";
import { makeSnapshot } from "../../domain/binding";
import {
   type ColumnContract,
   parseContract,
} from "../../domain/column_contract";
import { admissionCallerDetail } from "../read_admission";
import {
   fieldKey,
   keepingLastRead,
   readStringCapabilities,
   recordStringCapabilities,
   type StringCapabilities,
} from "../source_capability";
import type { DryRunFallbackTold } from "../source_capability";
import recordedDryRuns from "../../../../test_helpers/bigquery_dry_run_fixtures.json";
import { dryRunCollations } from "../../simulated_build";
import {
   predictedCollations,
   predictStoredColumns,
   simulatedContract,
} from "../../simulated_columns";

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
   /** Every dataset's default collation, as its metadata names it; absent, none. */
   defaultCollation?: string;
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
      dataset: () => ({
         getMetadata: async () => [
            {
               ...(catalog.location ? { location: catalog.location } : {}),
               ...(catalog.defaultCollation
                  ? { defaultCollation: catalog.defaultCollation }
                  : {}),
            },
         ],
      }),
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

/** Why a stored table answers live, as the lookup tells it. */
const LIVE = (why: string) =>
   `a stored table compares strings under a unknown collation (${why})`;

/** A source's `region` collated where its byte-wise copy is not. */
const REGION_COLLATED = LIVE(
   "`region` collated at its source, not so in the table",
);

/** The refusal of an `.sql()` source's `region` no dry run judged. */
const UNREAD_REGION = LIVE("`region` compares under a unknown collation");

/** Why a view is not proved, as the lookup tells it. */
const VIEW_UNPROVED =
   "a view in a project that holds a collated column, or was not read";

/** The refusal of a `COLLATE` in the query's SQL. */
const QUERY_COLLATE = LIVE("a COLLATE in the query's SQL");

/** A table built in BigQuery over a source, storing every string byte-wise. */
const bytewise = (...strings: string[]): ColumnContract =>
   parseContract({
      v: 1,
      dialect: "standardsql",
      columns: [
         { name: "id", nativeType: "INT64", collation: null },
         ...strings.map((name) => ({
            name,
            nativeType: "STRING",
            collation: null,
         })),
      ],
   })!;

/** The one database table each answer here reads, at address `h`. */
const COPY = [
   {
      tier: "database" as const,
      tablePath: "proj.ds.copy_t",
      virtualHandle: "h",
   },
];

/** A bind holding `contract` for the copy at `h`. */
const boundCopy = (contract: ColumnContract) =>
   makeSnapshot([], {}, undefined, new Map([["h", contract]]));

function runnable(connection: Connection, query: string): QueryMaterializer {
   return new SingleConnectionRuntime({ connection })
      .loadModel(MODEL)
      .loadQuery(query);
}

/**
 * The stored side's refusal of a byte-wise copy of the query's source, over
 * what a bind recorded of `catalog`: undefined exactly when the source
 * compares its strings byte for byte.
 */
async function refusal(
   catalog: Catalog,
   query: string,
   reads: GateReads | undefined = STRING_READS,
   /** The bind's dataset bound; 0 reads every table project-wide first. */
   datasetReadLimit?: number,
): Promise<{ why: string | undefined; sent: string[]; regions: string[] }> {
   const { connection, sent, regions } = stubBigQuery(catalog);
   const runtime = new SingleConnectionRuntime({ connection });
   const materializer = runtime.loadModel(MODEL);
   const kept = new ModelFacts();
   recordStringCapabilities(
      kept,
      await readStringCapabilities({
         modelDef: (await materializer.getModel())._modelDef,
         load: (q) => materializer.loadQuery(q),
         connection: async () => connection,
         ...(datasetReadLimit !== undefined ? { datasetReadLimit } : {}),
      }),
   );
   const why = await lookupStoredRefusal({
      tables: COPY,
      authorRunnable: materializer.loadQuery(query),
      kept,
      reads,
      bind: boundCopy(bytewise("region")),
   });
   return { why, sent, regions };
}

describe("a BigQuery source's string comparison, with a location", () => {
   it("is binary when the project holds no collated column and the read sees the table, reading no dataset's own catalog", async () => {
      const { why, sent } = await refusal(
         { location: "US" },
         "run: plain -> { group_by: region; order_by: region }",
      );
      expect(why).toBeUndefined();
      expect(sent.join("\n")).toContain(
         "`proj`.`region-us`.INFORMATION_SCHEMA.TABLES",
      );
      expect(sent.join("\n")).toContain(
         "`proj`.`region-us`.INFORMATION_SCHEMA.COLUMN_FIELD_PATHS",
      );
      // Nothing is collated, so no dataset is read for a collation table by table:
      // only for what is a stored column.
      const others = sent.filter((sql) => !sql.includes("is_generated"));
      expect(others.join("\n")).not.toContain("`ds`.INFORMATION_SCHEMA");
   });

   it("never proves an .sql() source project-wide: with no dry run it answers live, whatever its project holds", async () => {
      const { why, sent } = await refusal(
         { location: "US" },
         "run: authored -> { group_by: region }",
      );
      expect(why).toBe(UNREAD_REGION);
      // No project its text names is read for it.
      expect(sent.join("\n")).not.toContain("`other-project`");
   });

   it("reads a collated dataset table by table: a collated table live, another served", async () => {
      const catalog: Catalog = {
         location: "US",
         projects: { proj: ["ds"] },
         datasets: { "proj.ds": CI_DS },
      };
      const ci = await refusal(
         catalog,
         "run: ci -> { group_by: region; order_by: region }",
      );
      expect(ci.why).toBe(REGION_COLLATED);
      expect(
         ci.sent.some((q) =>
            q.includes("`proj`.`ds`.INFORMATION_SCHEMA.TABLES"),
         ),
      ).toBe(true);
      const plain = await refusal(
         catalog,
         "run: plain -> { group_by: region; order_by: region }",
      );
      expect(plain.why).toBeUndefined();
   });

   it("does not read a dataset the project does not list", async () => {
      const { why } = await refusal(
         {
            location: "US",
            projects: { proj: ["ds2"] },
            datasets: { "proj.ds": CI_DS },
         },
         "run: ci -> { group_by: region }",
      );
      expect(why).toBeUndefined();
   });

   it("serves a .table() source when the project read is refused, from its dataset's own read", async () => {
      const { why } = await refusal(
         { location: "US", projects: { proj: "fail" } },
         "run: plain -> { group_by: region }",
      );
      expect(why).toBeUndefined();
   });

   it("past the dataset bound, answers live when the project read is refused", async () => {
      const { why } = await refusal(
         { location: "US", projects: { proj: "fail" } },
         "run: plain -> { group_by: region }",
         STRING_READS,
         0,
      );
      expect(why).toBe(LIVE("the table types unread"));
   });

   it("answers live when a collated dataset's read fails", async () => {
      const { why } = await refusal(
         {
            location: "US",
            projects: { proj: ["ds"] },
            datasets: { "proj.ds": "fail" },
         },
         "run: plain -> { group_by: region }",
      );
      expect(why).toBe(
         LIVE("a table in a collated dataset its read does not list"),
      );
   });

   it("answers live when the query's SQL names a COLLATE", async () => {
      // The text check, as on DuckDB: any COLLATE in the query's own SQL,
      // here only a literal's, over a project that holds no collated column.
      const { why } = await refusal(
         { location: "US" },
         "run: plain -> { where: region = 'a COLLATE b'; group_by: region }",
      );
      expect(why).toBe(QUERY_COLLATE);
   });
});

describe("a BigQuery source's coverage, by table", () => {
   it("answers live when the project read is refused and the dataset's own read does not see the table", async () => {
      const { why } = await refusal(
         {
            location: "US",
            projects: { proj: "fail" },
            unseenInDataset: ["ds.plain_t"],
         },
         "run: plain -> { group_by: region }",
      );
      expect(why).toBe(LIVE("a table its dataset's read does not list"));
   });

   it("answers live when the project-wide read does not see the table", async () => {
      const { why } = await refusal(
         { location: "US", unseen: ["ds.plain_t"] },
         "run: plain -> { group_by: region }",
      );
      expect(why).toBe(LIVE("a table the project read does not list"));
   });

   it("answers live when a collated dataset's read does not see the table", async () => {
      // A hidden collated table beside visible ones: its dataset is listed
      // as collated, but the table itself must be seen.
      const { why } = await refusal(
         {
            location: "US",
            projects: { proj: ["ds"] },
            datasets: { "proj.ds": CI_DS },
            unseenInDataset: ["ds.ci_t"],
         },
         "run: ci -> { group_by: region }",
      );
      expect(why).toBe(
         LIVE("a table in a collated dataset its read does not list"),
      );
   });

   it("answers live after a 403 for a rate limit or a quota, which a dataset-scoped account's reads do not stand in for", async () => {
      const { why } = await refusal(
         { location: "US", projects: { proj: "rate_limited" } },
         "run: plain -> { group_by: region }",
      );
      expect(why).toBe(LIVE("the table types unread"));
   });

   it("reads each dataset after an Access Denied that names no reason, and serves what it proves", async () => {
      const { why, sent } = await refusal(
         { location: "US", projects: { proj: "fail_bare" } },
         "run: plain -> { group_by: region }",
      );
      expect(why).toBeUndefined();
      expect(sent.join("\n")).toContain("`proj`.`ds`.INFORMATION_SCHEMA");
      // A collated column its dataset's read finds still answers live.
      expect(
         (
            await refusal(
               {
                  location: "US",
                  projects: { proj: "fail_bare" },
                  datasets: { "proj.ds": CI_DS },
               },
               "run: ci -> { group_by: region }",
            )
         ).why,
      ).toBe(REGION_COLLATED);
   });

   it("serves a view only when its project holds no collated column", async () => {
      const view = { "ds.plain_t": "VIEW" };
      const clean = await refusal(
         { location: "US", types: view },
         "run: plain -> { group_by: region }",
      );
      expect(clean.why).toBeUndefined();
      // A collated column anywhere in the project: the view's columns are
      // not documented to carry what it reads, so it answers live.
      const dirty = await refusal(
         { location: "US", types: view, projects: { proj: ["ds2"] } },
         "run: plain -> { group_by: region }",
      );
      expect(dirty.why).toBe(LIVE(VIEW_UNPROVED));
   });
});

describe("a BigQuery source's string comparison, with no location set", () => {
   it("reads each region datasets.list names, a .table() source served", async () => {
      const { why, regions } = await refusal(
         { listed: "EU" },
         "run: plain -> { group_by: region }",
      );
      expect(why).toBeUndefined();
      expect(regions).toContain("eu");
   });

   it("answers a collated table live when a derived region lists its dataset", async () => {
      const { why } = await refusal(
         {
            listed: "EU",
            projects: { proj: ["ds"] },
            datasets: { "proj.ds": CI_DS },
         },
         "run: ci -> { group_by: region }",
      );
      expect(why).toBe(REGION_COLLATED);
   });
});

describe("a BigQuery source's string comparison, with no location and no client", () => {
   it("reads each dataset a .table() source reads", async () => {
      const catalog: Catalog = { datasets: { "proj.ds": CI_DS } };
      const plain = await refusal(
         catalog,
         "run: plain -> { group_by: region }",
      );
      expect(plain.why).toBeUndefined();
      expect(plain.sent[0]).toContain("`proj`.`ds`.INFORMATION_SCHEMA");
      const ci = await refusal(catalog, "run: ci -> { group_by: region }");
      expect(ci.why).toBe(REGION_COLLATED);
   });

   it("answers live when a joined table in another dataset holds one", async () => {
      const { why } = await refusal(
         { datasets: { ds2: { other_t: { region: "und:ci" } } } },
         "run: joined -> { group_by: o.region }",
      );
      expect(why).toBe(REGION_COLLATED);
   });

   it("answers a view live: no project to read", async () => {
      const { why } = await refusal(
         { types: { "ds.plain_t": "VIEW" } },
         "run: plain -> { group_by: region }",
      );
      expect(why).toBe(
         LIVE("a table in a collated dataset its read does not list"),
      );
   });

   it("answers an .sql() source or a raw SQL expression live: no dry run judges it", async () => {
      expect(
         (await refusal({}, "run: authored -> { group_by: region }")).why,
      ).toBe(UNREAD_REGION);
      expect(
         (
            await refusal({}, "run: plain_sql -> { group_by: r }", {
               ...STRING_READS,
               names: new Set(["r"]),
               columns: [["r"]],
               entryPaths: [["r"]],
            })
         ).why,
      ).toBe(LIVE("`r` compares under a unknown collation"));
   });
});

describe("a BigQuery result's re-grouping and ordering", () => {
   it("is judged by the same lookup, as the result rule reads it", async () => {
      // A rollup answering a coarser group_by, or the served copy ordering a
      // string, re-groups and orders the copy's bytes: the result rule asks
      // the source-side probe, which runs only for a dialect whose
      // collation is read.
      const { connection } = stubBigQuery({
         location: "US",
         projects: { proj: ["ds"] },
         datasets: { "proj.ds": CI_DS },
      });
      const q = "run: ci -> { group_by: region; order_by: region }";
      const reads = await resultReadsOfQuery(
         runnable(connection, q),
         new Set(),
         { fromStage: 0 },
      );
      expect(reads?.stringCollation).toBe("dataset");
      expect(reads?.grouped.comparesNoString).toBe(false);
      expect(
         (
            await refusal(
               {
                  location: "US",
                  projects: { proj: ["ds"] },
                  datasets: { "proj.ds": CI_DS },
               },
               q,
               reads?.grouped,
            )
         ).why,
      ).toBe(REGION_COLLATED);
   });
});

/**
 * A BigQuery database table's stored side, looked up: the source's side from
 * what a bind recorded of the catalog, the table's from the collation its
 * build recorded in its contract. The lookup twin of the probe path's five
 * cases, with the same outcomes: a table is kept only when every collated
 * column it records is the one its source compares under, and declined
 * for any other collation, on either side.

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
      const kept = new ModelFacts();
      recordStringCapabilities(
         kept,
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
         kept,
         reads: STRING_READS,
         bind: makeSnapshot([], {}, undefined, new Map([["h", contract]])),
      });
   };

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
      ).toBe(LIVE("`region` collated in the table, not so at its source"));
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
      ).toBe(REGION_COLLATED);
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
      ).toBe(REGION_COLLATED);
   });
});

/**
 * BigQuery author SQL (an `.sql()` source), judged column by column from a
 * dry run at bind (each string field of the source, from its probe), and a
 * byte-wise copy of it kept only when every string path the query compares
 * is byte-wise there. A column compares byte for byte only when the connection's canary passed, the dry run's result schema
 * names no collation for it, and every table the dry run references holds
 * no collated column in its own dataset's catalog; any gap leaves it
 * unknown. The recorded jobs (`test_helpers/bigquery_dry_run_fixtures.json`)
 * are real dry runs of the very SQL Publisher sends for these models (the
 * stub answers a probe only when its SQL is a recorded job's, character for
 * character), over `bigquery-public-data.samples.shakespeare`. A collated
 * base-table column cannot be made without creating a table, so that case
 * marks a recorded job's column `und:ci`, as a live dry run of one did on
 * 2026-11-30 (a throwaway table, since deleted).
 */
describe("BigQuery author SQL, judged column by column from a dry run", () => {
   const SHAKESPEARE = [
      { name: "word", type: "string" },
      { name: "word_count", type: "number" },
      { name: "corpus", type: "string" },
      { name: "corpus_date", type: "number" },
   ];
   const STRINGS = (...names: string[]) =>
      names.map((name) => ({ name, type: "string" }));
   /**
    * The customer's shape: a UNION of `%{}` embeds over uncollated tables,
    * one of a source whose filter holds a dotted literal; and the other
    * shapes the cases need.
    */
   const SQL_MODEL = `##! experimental { sql_functions }
source: s1 is bq.table('bigquery-public-data.samples.shakespeare')
source: s2 is bq.table('bigquery-public-data.samples.shakespeare') extend {
  where: corpus != 'privaterelay.appleid.com'
}
source: words is bq.sql("""
  SELECT word, corpus FROM (%{ s1 -> { select: * } })
  UNION ALL SELECT word, corpus FROM (%{ s2 -> { select: * } })
""")
source: ci_words is bq.sql("""SELECT COLLATE(word, 'und:ci') AS word, corpus FROM \`bigquery-public-data.samples.shakespeare\`""")
source: rec_words is bq.sql("""SELECT STRUCT(COLLATE(word, 'und:ci') AS s, corpus AS p) AS rec, corpus FROM \`bigquery-public-data.samples.shakespeare\`""")
source: authorized is bq.sql("""SELECT a.symbol, s.word FROM \`bigquery-public-data.crypto_ethereum.amended_tokens\` a CROSS JOIN \`bigquery-public-data.samples.shakespeare\` s""")
`;
   /** Each `.sql()` source's schema, as Malloy's connection would read it. */
   const selectFields = (sql: string): unknown[] | undefined =>
      sql.includes("STRUCT(")
         ? [
              {
                 name: "rec",
                 type: "record",
                 join: "one",
                 dialect: "standardsql",
                 fields: STRINGS("s", "p"),
              },
              ...STRINGS("corpus"),
           ]
         : sql.includes("amended_tokens")
           ? STRINGS("symbol", "word")
           : STRINGS("word", "corpus");

   /** The recorded job whose SQL is exactly `sql`, if there is one. */
   const recordedFor = (sql: string): DryRunJob | undefined =>
      Object.values(DRY_RUNS).find((j) => j.sql === sql);
   /** `job` answering every SQL `recordedFor` would answer with `instead`. */
   const answeringAs =
      (instead: string, job: DryRunJob) =>
      (sql: string): DryRunJob | undefined =>
         recordedFor(sql) === DRY_RUNS[instead] ? job : recordedFor(sql);

   /** `job` (a recorded one), its result column `column` under `collation`. */
   const collating = (job: DryRunJob, column: string, collation: string) => {
      const copy = structuredClone(job) as {
         metadata: {
            statistics: { query: { schema: { fields: { name: string }[] } } };
         };
      };
      for (const f of copy.metadata.statistics.query.schema.fields) {
         if (f.name === column) Object.assign(f, { collation });
      }
      return copy as DryRunJob;
   };

   /** `job` (a recorded one), its result column `column` named `name`. */
   const renaming = (job: DryRunJob, column: string, name: string) => {
      const copy = structuredClone(job) as {
         metadata: {
            statistics: { query: { schema: { fields: { name: string }[] } } };
         };
      };
      for (const f of copy.metadata.statistics.query.schema.fields) {
         if (f.name === column) f.name = name;
      }
      return copy as DryRunJob;
   };

   /** The public table's dataset, holding `collated` (by table, then path). */
   const publicSamples = (
      collated: Record<string, Record<string, string>> | "fail" = {},
   ): Catalog["datasets"] => ({ "bigquery-public-data.samples": collated });

   const base = (over: Partial<Catalog> = {}): Catalog => ({
      location: "US",
      fields: SHAKESPEARE,
      selectFields,
      dryRun: recordedFor,
      datasets: publicSamples(),
      ...over,
   });

   /** Reads that compare one string path, as a filter or a group_by would. */
   const readsOf = (...path: string[]): GateReads => ({
      ...STRING_READS,
      names: new Set([path[path.length - 1]]),
      columns: [[path[path.length - 1]]],
      entryPaths: [path],
   });

   /** A byte-wise copy of any source here, at `h`. */
   const SQL_COPY = bytewise("word", "corpus", "symbol", "rec");

   /**
    * The stored side's refusal of a byte-wise copy of the query's source:
    * undefined exactly when every string path the query compares is
    * recorded byte-wise at its source, and no persisted source a run may
    * read from a bound table stores one otherwise.
    */
   async function judge(
      catalog: Catalog,
      query: string,
      reads: GateReads,
      /**
       * The bind the query is pinned to, made over this model's sourceIDs;
       * it holds the copy's contract at `h` too.
       */
      bind?: (sourceID: (name: string) => string) => object,
      model = SQL_MODEL,
   ) {
      const { connection, sent, dryRuns } = stubBigQuery(catalog);
      const runtime = new SingleConnectionRuntime({ connection });
      const materializer = runtime.loadModel(model);
      const modelDef = (await materializer.getModel())._modelDef;
      const fellBack: DryRunFallbackTold[] = [];
      const kept = new ModelFacts();
      recordStringCapabilities(
         kept,
         await readStringCapabilities({
            modelDef,
            load: (q) => materializer.loadQuery(q),
            connection: async () => connection,
            onDryRunFallback: (f) => fellBack.push(f),
         }),
      );
      const contents = modelDef.contents as Record<
         string,
         { sourceID?: string }
      >;
      const why = await lookupStoredRefusal({
         tables: COPY,
         authorRunnable: materializer.loadQuery(query),
         kept,
         reads,
         bind: bind
            ? bind((name) => contents[name].sourceID!)
            : boundCopy(SQL_COPY),
      });
      return { why, sent, dryRuns, fellBack };
   }

   const GROUP_WORD = "run: words -> { group_by: word }";

   it("serves the customer's shape: a UNION of %{} embeds over uncollated tables, its string group-bys and filters", async () => {
      for (const [query, path] of [
         [GROUP_WORD, ["word"]],
         [
            "run: words -> { where: corpus = 'hamlet'; group_by: word }",
            ["corpus"],
         ],
      ] as const) {
         const { why, dryRuns, sent } = await judge(
            base(),
            query,
            readsOf(...path),
         );
         expect(why).toBeUndefined();
         // The canary, then the probe, character for character the recorded one.
         expect(dryRuns[0]).toBe(DRY_RUN_CANARY_SQL);
         expect(dryRuns).toContain(DRY_RUNS.customerProbe.sql);
         // The referenced table's own dataset is read; no project its text
         // names is read region-wide for it.
         expect(sent.join("\n")).toContain(
            "`bigquery-public-data`.`samples`.INFORMATION_SCHEMA",
         );
         expect(sent.join("\n")).not.toContain("`privaterelay`");
      }
      // A copy that stores a string under a collation is not byte-wise.
      expect(
         (
            await judge(base(), GROUP_WORD, readsOf("word"), () =>
               boundCopy(
                  parseContract({
                     v: 1,
                     dialect: "standardsql",
                     columns: [
                        {
                           name: "word",
                           nativeType: "STRING",
                           collation: "bigquery:und:ci",
                        },
                     ],
                  })!,
               ),
            )
         ).why,
      ).toBe(LIVE("`word` stored under bigquery:und:ci"));
   });

   it("refuses a column a collated table holds (collation_mismatch), and leaves its uncollated sibling unread", async () => {
      const catalog = base({
         dryRun: answeringAs(
            "customerProbe",
            collating(DRY_RUNS.customerProbe, "probe_value_0", "und:ci"),
         ),
         datasets: publicSamples({ shakespeare: { word: "und:ci" } }),
      });
      const word = await judge(catalog, GROUP_WORD, readsOf("word"));
      expect(word.why).toBe(LIVE("`word` compares under a unknown collation"));
      const corpus = await judge(
         catalog,
         "run: words -> { group_by: corpus }",
         readsOf("corpus"),
      );
      expect(corpus.why).toBe(
         LIVE("`corpus` compares under a unknown collation"),
      );
      expect(corpus.fellBack).toContainEqual({
         connectionName: "bq",
         sourceName: "words",
         reason: "referenced_table_collated",
      });
   });

   it("judges a struct by member path: its collated member refused, its sibling served (recorded)", async () => {
      const s = await judge(
         base(),
         "run: rec_words -> { group_by: rec.s }",
         readsOf("rec", "s"),
      );
      expect(s.why).toBe(LIVE("`rec.s` compares under a unknown collation"));
      expect(s.dryRuns).toContain(DRY_RUNS.structProbe.sql);
      for (const path of [["rec", "p"], ["corpus"]]) {
         const served = await judge(
            base(),
            `run: rec_words -> { group_by: ${path.join(".")} }`,
            readsOf(...path),
         );
         expect(served.why).toBeUndefined();
      }
   });

   it("reads a COLLATE in the source's SQL from the dry run, not as a blanket refusal (recorded)", async () => {
      const word = await judge(
         base(),
         "run: ci_words -> { group_by: word }",
         readsOf("word"),
      );
      expect(word.why).toBe(LIVE("`word` compares under a unknown collation"));
      const corpus = await judge(
         base(),
         "run: ci_words -> { group_by: corpus }",
         readsOf("corpus"),
      );
      expect(corpus.why).toBeUndefined();
   });

   it("refuses a COLLATE in the caller's own query (caller_collate)", async () => {
      for (const query of [
         `run: words extend { dimension: w is sql_string("COLLATE(\${word}, 'und:ci')") } -> { group_by: w }`,
         "run: words -> { where: word = 'a COLLATE b'; group_by: word }",
      ]) {
         const { why } = await judge(base(), query, readsOf("word"));
         expect(why).toBe(LIVE("a COLLATE in the query's own SQL"));
      }
   });

   /** A dry run that cannot judge every column: each left unknown. */
   const GAPS: {
      name: string;
      catalog: Partial<Catalog>;
      reason: DryRunFallbackTold["reason"];
   }[] = [
      {
         name: "50 or more referenced tables (BigQuery's list may be incomplete)",
         catalog: {
            dryRun: answeringAs("customerProbe", DRY_RUNS.fiftyOneTables),
         },
         reason: "too_many_tables",
      },
      {
         name: "a referenced routine (its body may read a table not listed)",
         catalog: { dryRun: answeringAs("customerProbe", DRY_RUNS.routine) },
         reason: "routines",
      },
      {
         name: "a dry run that fails",
         catalog: { dryRun: answeringAs("customerProbe", DRY_RUNS.notFound) },
         reason: "dry_run_failed",
      },
      {
         name: "a script, with no referenced tables",
         catalog: { dryRun: answeringAs("customerProbe", DRY_RUNS.script) },
         reason: "not_select",
      },
      {
         name: "no query statistics",
         catalog: {
            dryRun: answeringAs("customerProbe", {
               metadata: { status: { state: "DONE" } },
            }),
         },
         reason: "no_statistics",
      },
      {
         name: "a column the result schema does not list",
         catalog: {
            dryRun: answeringAs(
               "customerProbe",
               renaming(DRY_RUNS.customerProbe, "probe_value_0", "other"),
            ),
         },
         reason: "column_missing",
      },
      {
         name: "setup SQL on the connection (no dry run is sent)",
         catalog: { setupSQL: "SET @@query_label = 'a:b'" },
         reason: "setup_sql",
      },
      {
         name: "a referenced table whose dataset cannot be read",
         catalog: { datasets: publicSamples("fail") },
         reason: "referenced_table_unread",
      },
      {
         name: "a failing canary (a collated literal reported under none)",
         catalog: {
            canary: answeringAs("canary", {
               metadata: {
                  statistics: {
                     query: {
                        statementType: "SELECT",
                        schema: {
                           fields: [
                              { name: "c", type: "STRING" },
                              { name: "b", type: "STRING" },
                           ],
                        },
                     },
                  },
               },
            })(DRY_RUNS.canary.sql),
         },
         reason: "canary_failed",
      },
   ];
   for (const g of GAPS) {
      it(`answers live after ${g.name}, and says why`, async () => {
         const catalog = base(g.catalog);
         const { why, fellBack, dryRuns } = await judge(
            catalog,
            GROUP_WORD,
            readsOf("word"),
         );
         expect(why).toBe(LIVE("`word` compares under a unknown collation"));
         expect(fellBack.filter((t) => t.sourceName === "words")).toEqual([
            { connectionName: "bq", sourceName: "words", reason: g.reason },
         ]);
         if (g.catalog.setupSQL) expect(dryRuns).toEqual([]);
      });
   }

   describe("a later read of the same model (keepingLastRead)", () => {
      /** What reading this model's capabilities over `catalog` records. */
      const readOver = async (catalog: Catalog) => {
         const { connection } = stubBigQuery(catalog);
         const materializer = new SingleConnectionRuntime({
            connection,
         }).loadModel(SQL_MODEL);
         const modelDef = (await materializer.getModel())._modelDef;
         return readStringCapabilities({
            modelDef,
            load: (q) => materializer.loadQuery(q),
            connection: async () => connection,
         });
      };
      const wordsField = (caps: StringCapabilities, name: string) =>
         caps.sources.get("words")?.fields.get(fieldKey([name]));

      it("never restores a field a read that succeeded judged (a referenced table collated since)", async () => {
         const last = await readOver(base());
         expect(wordsField(last, "word")?.collation).toBe("binary");
         const next = await readOver(
            base({
               dryRun: answeringAs(
                  "customerProbe",
                  collating(DRY_RUNS.customerProbe, "probe_value_0", "und:ci"),
               ),
               datasets: publicSamples({ shakespeare: { word: "und:ci" } }),
            }),
         );
         expect(next.sources.get("words")?.gap).toBe(
            "referenced_table_collated",
         );
         const kept = keepingLastRead(last, next);
         expect(wordsField(kept, "word")?.collation).not.toBe("binary");
         expect(wordsField(kept, "corpus")).toBeUndefined();
      });

      it("keeps what the last read found when the dry run itself fails", async () => {
         const last = await readOver(base());
         const next = await readOver(
            base({
               dryRun: answeringAs("customerProbe", DRY_RUNS.notFound),
            }),
         );
         expect(wordsField(next, "corpus")).toEqual({
            collation: "unknown",
            unread: true,
         });
         const kept = keepingLastRead(last, next);
         expect(wordsField(kept, "word")).toEqual(wordsField(last, "word"));
         expect(wordsField(kept, "corpus")).toEqual(wordsField(last, "corpus"));
      });
   });

   it("dry-runs at most 8 sources at once, and tells each source past the bound why", async () => {
      let inFlight = 0;
      let most = 0;
      const sources = Array.from(
         { length: 105 },
         (_, i) =>
            `source: s${i} is bq.sql("SELECT region FROM \`bigquery-public-data.samples.t${i}\`")`,
      );
      const { connection } = stubBigQuery({ location: "US" });
      (
         connection as unknown as { bigQuery: Record<string, unknown> }
      ).bigQuery.createQueryJob = async (o: { query: string }) => {
         if (o.query === DRY_RUN_CANARY_SQL) return [DRY_RUNS.canary];
         inFlight += 1;
         most = Math.max(most, inFlight);
         await new Promise((r) => setTimeout(r, 1));
         inFlight -= 1;
         return [DRY_RUNS.twoProjects];
      };
      const materializer = new SingleConnectionRuntime({
         connection,
      }).loadModel(sources.join("\n"));
      const fellBack: DryRunFallbackTold[] = [];
      await readStringCapabilities({
         modelDef: (await materializer.getModel())._modelDef,
         load: (q) => materializer.loadQuery(q),
         connection: async () => connection,
         onDryRunFallback: (f) => fellBack.push(f),
      });
      expect(most).toBeGreaterThan(1);
      expect(most).toBeLessThanOrEqual(8);
      expect(fellBack.filter((f) => f.reason === "past_limit")).toHaveLength(5);
   });

   /**
    * An authorized view, whose base tables the caller cannot read: the
    * recorded dry run of its probe lists neither the view nor its base
    * project, only the other table the SQL reads. The list is then partial
    * while it looks whole; what protects the answer is the result schema,
    * which carries the view's own column collations.
    */
   it("protects an authorized view by its result schema, not by the partial list (recorded)", async () => {
      const unlisted = await judge(
         base({
            // Never read: the dry run does not list it.
            datasets: {
               ...publicSamples(),
               "bigquery-public-data.crypto_ethereum": "fail",
            },
         }),
         "run: authorized -> { group_by: symbol }",
         readsOf("symbol"),
      );
      expect(unlisted.why).toBeUndefined();
      expect(unlisted.dryRuns).toContain(DRY_RUNS.authorizedProbe.sql);
      expect(unlisted.sent.join("\n")).not.toContain("crypto_ethereum`");
      const guarded = await judge(
         base({
            dryRun: answeringAs(
               "authorizedProbe",
               collating(DRY_RUNS.authorizedProbe, "probe_value_0", "und:ci"),
            ),
         }),
         "run: authorized -> { group_by: symbol }",
         readsOf("symbol"),
      );
      expect(guarded.why).toBe(
         LIVE("`symbol` compares under a unknown collation"),
      );
   });

   /**
    * The probe compiles with no build manifest, so a persisted `%{}`
    * upstream is judged by its inline SQL; live reads it from its bound
    * database table. That table's own contract decides instead.
    */
   /**
    * A dry run of a probe this file recorded no job for: a `SELECT` over the
    * public table, each column it selects a STRING under no collation (as
    * the recorded probes of the same shapes are).
    */
   const standIn = (sql: string): DryRunJob => ({
      metadata: {
         statistics: {
            query: {
               statementType: "SELECT",
               referencedTables: [
                  {
                     projectId: "bigquery-public-data",
                     datasetId: "samples",
                     tableId: "shakespeare",
                  },
               ],
               schema: {
                  fields: [
                     ...new Set(
                        [...sql.matchAll(/\bas\s+`([^`]+)`/gi)].map(
                           (m) => m[1],
                        ),
                     ),
                  ].map((name) => ({ name, type: "STRING" })),
               },
            },
         },
      },
   });
   const withStandIn = (over: Partial<Catalog> = {}) =>
      base({ dryRun: (sql) => recordedFor(sql) ?? standIn(sql), ...over });

   /**
    * A run that reads bound database tables (the served copy's) substitutes
    * a bound table for any struct marked persistent whose relation has the
    * table's build ID (Malloy's `persistedTableFor`, over the package-wide
    * manifest filed under its compiler keys): wherever the struct is reached,
    * whether or not it keeps a `sourceID`, and whichever source in whichever
    * file the table was built for. Each such struct's build ID is computed
    * as Malloy computes it, and every table filed under it is judged by its
    * contract. The build ID is the true one, from `runtime.getBuildTargets`.
    */
   describe("a persisted source the query reaches, bound at the database tier", () => {
      const PERSISTED = `##! experimental { persistence sql_functions }
#@ persist
source: s1p is bq.sql("""SELECT word, corpus FROM \`bigquery-public-data.samples.shakespeare\`""")
source: s1px is s1p extend { dimension: w2 is word }
source: emb is bq.sql("""SELECT word, corpus FROM (%{ s1p -> { select: * } })""")
source: jp is bq.sql("""SELECT word, corpus FROM \`bigquery-public-data.samples.shakespeare\`""") extend {
  join_one: up is s1p extend { dimension: w3 is word } on word = up.word
}
source: jw2 is bq.sql("""SELECT word, corpus FROM \`bigquery-public-data.samples.shakespeare\`""") extend {
  join_one: j is jp on word = j.word
}
`;
      /** s1p's build ID, as the runtime computes it for its table. */
      let S1P = "";
      beforeAll(async () => {
         const { connection } = stubBigQuery(withStandIn());
         const runtime = new SingleConnectionRuntime({ connection });
         const model = await runtime.loadModel(PERSISTED).getModel();
         const targets = await runtime.getBuildTargets(model);
         S1P = targets.connections
            .flatMap((c) => c.targets)
            .find((t) => t.sources.some((src) => src.name === "s1p"))!
            .buildId as string;
         expect(S1P).toMatch(/^[0-9a-f]+$/);
      });

      /** A contract over `word`, `none` for none recorded. */
      const contractOf = (collation: string | null | "none") =>
         collation === "none"
            ? undefined
            : parseContract({
                 v: 1,
                 dialect: "standardsql",
                 columns: [{ name: "word", nativeType: "STRING", collation }],
              })!;
      /**
       * Database tables bound in plan order, each at its own address filed
       * under `key` (S1P, or another build ID), holding `collation`.
       */
      const tables =
         (
            ...bound: {
               address: string;
               collation: string | null | "none";
               key?: string;
               sourceIDs?: (id: (name: string) => string) => string[];
            }[]
         ) =>
         (id: (name: string) => string) =>
            makeSnapshot(
               bound.map(
                  (t) =>
                     ({
                        kind: "materialized",
                        tier: "database",
                        sourceName: t.address,
                        sourceIDs: t.sourceIDs?.(id) ?? [
                           `${t.address}@other.malloy`,
                        ],
                        virtualHandle: t.address,
                        tablePath: `proj.ds.${t.address}_t`,
                     }) as never,
               ),
               Object.fromEntries(
                  bound.map((t) => [
                     t.address,
                     { tableName: `proj.ds.${t.address}_t` },
                  ]),
               ) as never,
               Object.fromEntries(bound.map((t) => [t.address, t.key ?? S1P])),
               new Map([
                  ["h", SQL_COPY],
                  ...bound.flatMap((t) => {
                     const c = contractOf(t.collation);
                     return c ? [[t.address, c] as const] : [];
                  }),
               ]),
            );
      /** s1p's own table, under `names`' sourceIDs, holding `collation`. */
      const bound = (
         collation: string | null | "none",
         names: string[] = ["s1p"],
      ) =>
         tables({
            address: "up",
            collation,
            sourceIDs: (id) => names.map(id),
         });
      const COLLATED = LIVE(
         "a persisted source a run may read from its bound table, stored under a collation",
      );
      const NO_CONTRACT = LIVE(
         "a persisted source a run may read from its bound table, with no contract recorded",
      );
      const CASES: [string, string, string[], string[]?][] = [
         // The reviewer's repros: an extended join, an inline extend.
         [
            "a join of an extended persisted source",
            "run: jp -> { group_by: up.word }",
            ["up", "word"],
         ],
         [
            "an inline extend of the persisted source",
            "run: s1p extend { dimension: w4 is word } -> { group_by: word }",
            ["word"],
         ],
         // A named extend, with and without an alias binding.
         ["a named extend", "run: s1px -> { group_by: word }", ["word"]],
         [
            "a named extend, bound as an alias too",
            "run: s1px -> { group_by: word }",
            ["word"],
            ["s1p", "s1px"],
         ],
         ["a %{} embed", "run: emb -> { group_by: word }", ["word"]],
         ["a join of a join", "run: jw2 -> { group_by: word }", ["word"]],
      ];
      for (const [name, query, path, names] of CASES) {
         it(`judges ${name} by its bound table's contract`, async () => {
            const at = (collation: string | null | "none") =>
               judge(
                  withStandIn(),
                  query,
                  readsOf(...path),
                  bound(collation, names),
                  PERSISTED,
               );
            expect((await at(null)).why).toBeUndefined();
            expect((await at("bigquery:und:ci")).why).toBe(COLLATED);
            expect((await at("none")).why).toBe(NO_CONTRACT);
         });
      }

      const JOIN = "run: jp -> { group_by: up.word }";
      const JOIN_READS = readsOf("up", "word");
      const at = (
         snapshot: ReturnType<typeof tables>,
         catalog = withStandIn(),
      ) => judge(catalog, JOIN, JOIN_READS, snapshot, PERSISTED);

      /**
       * The reviewer's repro: an unimported file's source with the same SQL
       * (`#(materialize name="q_t") source: q is bq.sql(...)`) shares s1p's
       * build ID at another address, first in plan order: its table is
       * what a run substitutes, whatever this model's sources are bound to.
       */
      it("judges a table another file's source shares the build ID of, s1p unbound or bound binary", async () => {
         const q = { address: "q", collation: "bigquery:und:ci" } as const;
         expect((await at(tables(q))).why).toBe(COLLATED);
         expect(
            (
               await at(
                  tables(q, {
                     address: "up",
                     collation: null,
                     sourceIDs: (id) => [id("s1p")],
                  }),
               )
            ).why,
         ).toBe(COLLATED);
         // Every table filed under the key, not the first: plan order
         // cannot flip the verdict.
         expect(
            (
               await at(
                  tables(
                     {
                        address: "up",
                        collation: null,
                        sourceIDs: (id) => [id("s1p")],
                     },
                     q,
                  ),
               )
            ).why,
         ).toBe(COLLATED);
      });

      it("serves when every table filed under the build ID is byte-wise, and ignores a table under another", async () => {
         expect(
            (
               await at(
                  tables(
                     { address: "q", collation: null },
                     {
                        address: "up",
                        collation: null,
                        sourceIDs: (id) => [id("s1p")],
                     },
                  ),
               )
            ).why,
         ).toBeUndefined();
         expect(
            (
               await at(
                  tables({
                     address: "other",
                     collation: "bigquery:und:ci",
                     key: "0".repeat(32),
                  }),
               )
            ).why,
         ).toBeUndefined();
      });

      it("serves a caller's where: of 200 or-terms: an expression's depth is not a struct's", async () => {
         const terms = Array.from(
            { length: 200 },
            (_, i) => `up.word = 'w${i}'`,
         ).join(" or ");
         const { why } = await judge(
            withStandIn(),
            `run: jp -> { where: ${terms}; group_by: up.word }`,
            JOIN_READS,
            tables({
               address: "up",
               collation: null,
               sourceIDs: (id) => [id("s1p")],
            }),
            PERSISTED,
         );
         expect(why).toBeUndefined();
      });

      it("refuses a persisted struct whose build ID cannot be computed, while a database table is bound", async () => {
         expect(
            (
               await at(
                  tables({ address: "up", collation: null }),
                  withStandIn({ noDigest: true }),
               )
            ).why,
         ).toBe(
            LIVE(
               "a persisted source whose build ID cannot be computed, while a database table is bound",
            ),
         );
         // With no database table bound, nothing can be substituted.
         expect(
            (
               await at(
                  () => boundCopy(SQL_COPY),
                  withStandIn({ noDigest: true }),
               )
            ).why,
         ).toBeUndefined();
      });
   });

   it("settles a wildcard or an external referenced table, which no catalog read can prove", async () => {
      const wildcard = structuredClone(DRY_RUNS.customerProbe) as {
         metadata: {
            statistics: { query: { referencedTables: unknown[] } };
         };
      };
      wildcard.metadata.statistics.query.referencedTables = [
         {
            projectId: "bigquery-public-data",
            datasetId: "noaa_gsod",
            tableId: "gsod193*",
         },
      ];
      for (const catalog of [
         base({
            dryRun: answeringAs("customerProbe", wildcard as DryRunJob),
         }),
         base({ types: { "samples.shakespeare": "EXTERNAL" } }),
      ]) {
         const { why, fellBack } = await judge(
            catalog,
            GROUP_WORD,
            readsOf("word"),
         );
         expect(why).toBe(LIVE("`word` compares under a unknown collation"));
         expect(fellBack.filter((f) => f.sourceName === "words")).toEqual([
            {
               connectionName: "bq",
               sourceName: "words",
               reason: "referenced_table_unsupported",
            },
         ]);
      }
   });

   /**
    * The lookup's refusal is internal: it may name a field path (a private
    * one too), and goes to the logs. What the caller is told is fixed text
    * by reason ({@link admissionCallerDetail}): the stored side answers text
    * alone, with no comparison, so no field, table, dataset, project or
    * connection reaches the caller, whichever gap refused.
    */
   it("names no field the caller cannot see, nor any table, dataset, project or connection", async () => {
      const SCOPED = `${SQL_MODEL}
source: scoped is words extend {
  private dimension: secret is corpus
  where: secret != 'x'
}
`;
      const collatedTable = base({
         dryRun: answeringAs(
            "customerProbe",
            collating(DRY_RUNS.customerProbe, "probe_value_0", "und:ci"),
         ),
         datasets: publicSamples({ shakespeare: { word: "und:ci" } }),
      });
      const cases: [Catalog, string, GateReads, string?][] = [
         // `secret` is private, so its probe does not compile: unread.
         [
            withStandIn(),
            "run: scoped -> { group_by: word }",
            readsOf("secret"),
            SCOPED,
         ],
         [collatedTable, GROUP_WORD, readsOf("word")],
         [
            collatedTable,
            "run: words -> { group_by: corpus }",
            readsOf("corpus"),
         ],
         [base(), "run: rec_words -> { group_by: rec.s }", readsOf("rec", "s")],
         [base(), "run: ci_words -> { group_by: word }", readsOf("word")],
         [
            base(),
            "run: words -> { where: word = 'a COLLATE b'; group_by: word }",
            readsOf("word"),
         ],
         [
            base({ datasets: publicSamples("fail") }),
            GROUP_WORD,
            readsOf("word"),
         ],
         [
            base({ setupSQL: "SET @@query_label = 'proj:bq'" }),
            GROUP_WORD,
            readsOf("word"),
         ],
      ];
      const NAMES =
         /secret|bigquery-public-data|samples|shakespeare|crypto_ethereum|amended_tokens|\bbq\b|\bproj\b|INFORMATION_SCHEMA|und:ci|`/;
      let seen = 0;
      for (const [catalog, query, reads, model] of cases) {
         const { why } = await judge(catalog, query, reads, undefined, model);
         // Refused, as text alone: no structured comparison to name a field.
         expect(typeof why).toBe("string");
         for (const reason of [
            "row_scope_comparison",
            "query_filter_comparison",
            "result_order_comparison",
         ] as const) {
            expect(admissionCallerDetail(reason, undefined)).not.toMatch(NAMES);
            seen++;
         }
      }
      expect(seen).toBe(cases.length * 3);
   });

   it("keeps a database table over author SQL path by path: byte-wise fields and a byte-wise copy", async () => {
      const stored = async (
         catalog: Catalog,
         query: string,
         path: string[],
         collation: string | null,
      ) => {
         const { connection } = stubBigQuery(catalog);
         const runtime = new SingleConnectionRuntime({ connection });
         const materializer = runtime.loadModel(SQL_MODEL);
         const kept = new ModelFacts();
         recordStringCapabilities(
            kept,
            await readStringCapabilities({
               modelDef: (await materializer.getModel())._modelDef,
               load: (q) => materializer.loadQuery(q),
               connection: async () => connection,
            }),
         );
         return lookupStoredRefusal({
            tables: [
               {
                  tier: "database",
                  tablePath: "proj.ds.copy_t",
                  virtualHandle: "h",
               },
            ],
            authorRunnable: materializer.loadQuery(query),
            kept,
            reads: readsOf(...path),
            bind: makeSnapshot(
               [],
               {},
               undefined,
               new Map([
                  [
                     "h",
                     parseContract({
                        v: 1,
                        dialect: "standardsql",
                        columns: [
                           { name: "word", nativeType: "STRING", collation },
                           {
                              name: "corpus",
                              nativeType: "STRING",
                              collation: null,
                           },
                        ],
                     })!,
                  ],
               ]),
            ),
         });
      };
      expect(await stored(base(), GROUP_WORD, ["word"], null)).toBeUndefined();
      // A copy that stores a collated column is not judged byte-wise.
      expect(
         await stored(base(), GROUP_WORD, ["word"], "bigquery:und:ci"),
      ).toBeDefined();
      // A field the dry run names a collation for.
      expect(
         await stored(
            base(),
            "run: ci_words -> { group_by: word }",
            ["word"],
            null,
         ),
      ).toBeDefined();
      expect(
         await stored(
            base(),
            "run: ci_words -> { group_by: corpus }",
            ["corpus"],
            null,
         ),
      ).toBeUndefined();
   });

   describe("a simulated copy, its strings' collations predicted from a dry run of its build SQL", () => {
      const columns = predictStoredColumns({
         dialect: "standardsql",
         fields: SHAKESPEARE,
         declared: new Map(SHAKESPEARE.map((f) => [f.name, f.type])),
      });
      const copy =
         (collations: Parameters<typeof predictedCollations>[0]) => () =>
            boundCopy(
               simulatedContract({
                  sourceDialect: "standardsql",
                  columns,
                  collations: predictedCollations(collations),
                  producer: "spec",
               }),
            );
      const query = "run: s1 -> { where: corpus = 'hamlet'; group_by: word }";
      const read = (defaultCollation?: string) =>
         dryRunCollations({
            connection: stubBigQuery({
               ...base(),
               ...(defaultCollation ? { defaultCollation } : {}),
            }).connection,
            sql: DRY_RUNS.customerBuild.sql,
            columns: ["corpus", "word"],
            tableName: "ds.s1_copy",
            reads: new Map(),
         });

      it("serves a string filter when the dry run reads each string binary", async () => {
         const recorded = await read();
         expect([...recorded]).toEqual([
            ["corpus", "binary"],
            ["word", "binary"],
         ]);
         const served = await judge(
            base(),
            query,
            readsOf("corpus"),
            copy({ columns, recorded }),
         );
         expect(served.why).toBeUndefined();
      });

      it("answers live when the copy stores a string under the collation the dry run names", async () => {
         // The collation comes only from `recorded`: a column with no
         // prediction would be stored under none, which compares as binary
         // and serves.
         const stored = await judge(
            base(),
            query,
            readsOf("corpus"),
            copy({
               columns,
               recorded: new Map([
                  ["corpus", "bigquery:und:ci"],
                  ["word", "binary"],
               ]),
            }),
         );
         expect(stored.why).toBe(
            LIVE("`corpus` collated in the table, not so at its source"),
         );
      });

      it("predicts nothing binary when the destination dataset sets a default collation, which a build's strings would take", async () => {
         const recorded = await read("und:ci");
         expect(recorded.size).toBe(0);
         const unread = await judge(
            base(),
            query,
            readsOf("corpus"),
            copy({
               columns,
               recorded,
               live: new Map([
                  ["word", "unknown"],
                  ["corpus", "unknown"],
               ]),
            }),
         );
         expect(unread.why).toBe(LIVE("`word` stored under predicted:unknown"));
      });
   });
});
