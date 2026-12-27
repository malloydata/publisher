// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A database `#(materialize)` table on BigQuery holding a list column (`v`,
 * `ARRAY<STRING>`) and a record column (`r`, a STRUCT of two timestamps).
 * BigQuery stores both natively, so the served copy declares them and a query
 * reading either is answered from the table. That
 * holds for a table built while its build's capture left nests out (its
 * entry's schema lacks them): the bind spells them from the warehouse types
 * the build captured (`ARRAY<STRING>` as `VARCHAR[]`). A DuckDB table's
 * LIST and STRUCT, which share the path, serve the same way.
 *
 * A list the table holds in a type no stored column spells (a nest stored as
 * JSON) is still left out, so only a query reading it answers live, and the
 * reason names the type the table holds it as, never that the table lacks it.
 *
 * BigQuery is a stand-in: its schema reads come from a fixture and its SQL
 * returns no rows, since what is checked is the served copy and the SQL it
 * writes, not the warehouse.
 */

import { contractFor } from "../../src/test_helpers/contract_fixture";
import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { BigQueryConnection } from "@malloydata/db-bigquery";
import { bigqueryDryRunStandIn } from "../../src/test_helpers/bigquery_dry_run_stand_in";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import type { Connection } from "@malloydata/malloy";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import { packageFromFolder } from "../../src/test_helpers/package_from_folder";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import { bindTables, heldModel } from "../../src/test_helpers/spec_environment";

const TABLE = "t_table";

const RECORD = "STRUCT<first_trip TIMESTAMP, last_trip TIMESTAMP>";

/**
 * BigQuery with fixture schemas: `k` STRING, `v` a repeated STRING and `r` a
 * record of two timestamps for any SQL, and `stored` as the stored table's
 * columns in its catalog. Its schema read is private, so it is replaced on
 * the instance.
 */
function standInBigQuery(
   stored: readonly { name: string; type: string }[],
): Connection {
   const connection = new BigQueryConnection({
      name: "bq",
      projectId: "stand-in",
   } as never);
   Object.assign((connection as unknown as { bigQuery: object }).bigQuery, {
      getDatasets: async () => [[{ metadata: { location: "US" } }]],
      dataset: () => ({ getMetadata: async () => [{}] }),
      // The source's SQL reads the stored table's dataset neighbour, which
      // its own dataset's catalog lists as an uncollated base table.
      createQueryJob: bigqueryDryRunStandIn([
         { project: "stand-in", dataset: "scratch", table: TABLE },
      ]),
   });
   Object.assign(connection, {
      getSQLBlockSchema: async () => ({
         fields: [
            { name: "k", type: "STRING", mode: "NULLABLE" },
            { name: "v", type: "STRING", mode: "REPEATED" },
            {
               name: "r",
               type: "RECORD",
               mode: "NULLABLE",
               fields: [
                  { name: "first_trip", type: "TIMESTAMP", mode: "NULLABLE" },
                  { name: "last_trip", type: "TIMESTAMP", mode: "NULLABLE" },
               ],
            },
         ],
      }),
      runSQL: async (sql: string) =>
         sql.startsWith("SELECT table_name, column_name, collation_name FROM")
            ? {
                 rows: stored.map((c) => ({
                    table_name: TABLE,
                    column_name: c.name,
                    collation_name: null,
                 })),
                 totalRows: stored.length,
              }
            : /INFORMATION_SCHEMA\.TABLES\b/.test(sql)
              ? {
                   rows: [
                      {
                         table_schema: "scratch",
                         table_name: TABLE,
                         table_type: "BASE TABLE",
                      },
                   ],
                   totalRows: 1,
                }
              : sql.includes("INFORMATION_SCHEMA.COLUMNS") &&
                  !sql.includes("collation_name")
                ? {
                     // One row per top-level column, as COLUMNS reads (its
                     // COLUMN_FIELD_PATHS would list each leaf).
                     rows: stored.map((c) => ({
                        table_name: TABLE,
                        column_name: c.name,
                        data_type: c.type,
                     })),
                     totalRows: stored.length,
                  }
                : { rows: [], totalRows: 0 },
   });
   return connection;
}

const MODEL = `##! experimental { persistence }

#(materialize) name="scratch.t"
source: t is bq.sql("SELECT k, v, r FROM src") -> {
  select: k, v, r
}
`;

/** The same source on DuckDB, whose table holds a LIST and a STRUCT. */
const DUCKDB_SELECT =
   "SELECT 'a' AS k, ['x', 'y'] AS v, {'first_trip': TIMESTAMP '2026-01-01', 'last_trip': TIMESTAMP '2026-01-02'} AS r";

// Named in a schema the package's DuckDB sandbox holds at load, which
// refuses one whose container it does not (container_not_found); the bind
// reads the table its manifest entry names.
const DUCKDB_MODEL = `##! experimental { persistence }

#(materialize) name="main.t"
source: t is duckdb.sql("${DUCKDB_SELECT}") -> {
  select: k, v, r
}
`;

let work: string | undefined;
let restore: (() => void) | undefined;
afterEach(() => {
   restore?.();
   if (work) fs.rmSync(work, { recursive: true, force: true });
   work = undefined;
});

/**
 * Load the package, bind its one table as a build recorded it (`schema`,
 * the capture, absent for a table built before captures; `stored`, the
 * warehouse types), and run `query`.
 */
async function bindAndRun(args: {
   /** The model, when not the default for its connection. */
   model?: string;
   /** Absent on DuckDB, whose table is created and described. */
   stored?: { name: string; type: string }[];
   schema?: { name: string; type: string }[];
   query: string;
   duckdb?: true;
}) {
   restore = installSettings({ env: {} }).restore;
   work = fs.mkdtempSync(path.join(os.tmpdir(), "database-bq-nested-"));
   const dir = path.join(work, "pkg");
   writePackageFiles(
      dir,
      { "m.malloy": args.model ?? (args.duckdb ? DUCKDB_MODEL : MODEL) },
      { manifest: { name: "pkg", description: "fixture" } },
   );
   const connections = new Map<string, Connection>([
      ["bq", standInBigQuery(args.stored ?? [])],
      ["duckdb", new DuckDBConnection("duckdb", ":memory:")],
   ]);
   const pkg = await packageFromFolder({
      environmentName: "env",
      packageName: "pkg",
      packagePath: dir,
      connections,
   });
   const [source] = Object.values(pkg.getBuildPlan()?.sources ?? {});
   expect(source?.name).toBe("t");
   let stored = args.stored ?? [];
   if (args.duckdb) {
      const duckdb = await pkg.getMalloyConnection("duckdb");
      await duckdb.runSQL("CREATE SCHEMA IF NOT EXISTS scratch");
      await duckdb.runSQL(
         `CREATE OR REPLACE TABLE scratch.${TABLE} AS ${DUCKDB_SELECT}`,
      );
      stored = (
         (await duckdb.runSQL(`DESCRIBE scratch.${TABLE}`)).rows as {
            column_name: string;
            column_type: string;
         }[]
      ).map((r) => ({ name: r.column_name, type: r.column_type }));
   }
   await bindTables(pkg, {
      [source.sourceEntityId]: {
         tableName: `scratch.${TABLE}`,
         connectionName: source.connectionName,
         freshnessWindowSeconds: 86400,
         freshnessFallback: "live",
         dataAsOf: new Date().toISOString(),
         ...(args.schema ? { schema: args.schema } : {}),
         nativeSchema: stored,
         contract: contractFor(stored),
      },
   } as never);
   const model = await heldModel(pkg, "m.malloy");
   await model?.prepareServedCopy();
   const result = await model!.runQuery(
      unrecordedAudit(),
      { query: args.query },
      QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
   );
   return {
      problems: model?.servedCopyProblems() ?? [],
      servedBy: result.path?.servedBy,
      considered: (result.path?.considered ?? []) as {
         reason?: string;
         detail?: string;
      }[],
      sql: String((result.result as unknown as { sql?: string }).sql ?? ""),
   };
}

const NATIVE = [
   { name: "k", type: "STRING" },
   { name: "v", type: "ARRAY<STRING>" },
   { name: "r", type: RECORD },
];

describe("a BigQuery database table holding a list and a record column", () => {
   for (const [label, schema] of [
      [
         "as its build captured them",
         [
            { name: "k", type: "VARCHAR" },
            { name: "v", type: "VARCHAR[]" },
            {
               name: "r",
               type: 'STRUCT("first_trip" TIMESTAMP, "last_trip" TIMESTAMP)',
            },
         ],
      ],
      // A build whose capture left nests out: the warehouse types name them.
      ["captured without them", [{ name: "k", type: "VARCHAR" }]],
      ["with no capture", undefined],
   ] as const) {
      it.each([
         "run: t -> { select: k, v }",
         "run: t -> { select: k, first_trip is r.first_trip }",
         "run: t -> { group_by: v.each; aggregate: c is count() }",
      ])(
         `serves a query reading them from the table, ${label}: %s`,
         async (query) => {
            const { problems, servedBy, considered, sql } = await bindAndRun({
               stored: NATIVE,
               ...(schema ? { schema: schema.map((c) => ({ ...c })) } : {}),
               query,
            });
            expect(problems).toEqual([]);
            expect(considered.map((c) => c.reason)).not.toContain(
               "MISSING_FIELD",
            );
            expect(servedBy?.kind).not.toBe("live");
            expect(sql).toContain(TABLE);
         },
      );
   }

   it.each([
      "run: t -> { select: k, v }",
      "run: t -> { select: k, first_trip is r.first_trip }",
   ])(
      "serves the same columns from a DuckDB table's LIST and STRUCT: %s",
      async (query) => {
         const { problems, servedBy, considered, sql } = await bindAndRun({
            duckdb: true,
            query,
         });
         expect(problems).toEqual([]);
         expect(considered.map((c) => c.reason)).not.toContain("MISSING_FIELD");
         expect(servedBy?.kind).not.toBe("live");
         expect(sql).toContain(TABLE);
      },
   );

   for (const [spelling, model] of [
      ["#(materialize)", MODEL],
      [
         "#(materialize)",
         MODEL.replace(
            '#(materialize) name="scratch.t"',
            '#(materialize) name="scratch.t"',
         ),
      ],
   ] as const)
      it(`answers a list held as JSON live, naming the type the table holds (${spelling})`, async () => {
         const { servedBy, considered, sql } = await bindAndRun({
            model,
            stored: [NATIVE[0], { name: "v", type: "JSON" }, NATIVE[2]],
            schema: [{ name: "k", type: "VARCHAR" }],
            query: "run: t -> { select: k, v }",
         });
         expect(servedBy?.kind).toBe("live");
         expect(sql).not.toContain(TABLE);
         const declined = considered.find((c) => c.reason === "MISSING_FIELD");
         expect(declined?.detail).toContain(
            "column `v` (declared `string[]`, stored as JSON) has no declaration that reads it back as live answers it",
         );
         expect(declined?.detail).not.toContain("is not in the stored table");
      });
});
