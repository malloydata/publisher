// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The BigQuery describe's string verdicts where the dry run cannot prove a
 * string byte-wise, on a stand-in connection: a plain projection read from
 * its table's schema (D15), anything else unknown with the reason, and a
 * dry run that fails or carries no schema as an unreachable origin. The
 * real dry runs are `describe_extract_bigquery.spec.ts`.
 */

import type { Connection } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import recordedDryRuns from "../../test_helpers/bigquery_dry_run_fixtures.json";
import { DRY_RUN_CANARY_SQL } from "../materialization";
import { describeExtractColumns } from "./describe_extract";

interface StandIn {
   /** The result schema's fields for the query. */
   fields: unknown[];
   /** The tables the dry run lists. */
   referenced?: { table: string; type: string; collated?: boolean }[];
   /** Each table `tables.get` answers, by name. */
   tables?: Record<string, unknown>;
   canary?: boolean;
   fail?: boolean;
   /** The statement type the dry run reports (a script, say). */
   statementType?: string;
   /** The query's dry run never answers. */
   hang?: boolean;
   /** `tables.get` never answers. */
   hangTableGet?: boolean;
}

function standIn(s: StandIn): Connection {
   return {
      name: "bq",
      dialectName: "standardsql",
      projectId: "p",
      async dryRunSQLQuery(sql: string) {
         if (sql === DRY_RUN_CANARY_SQL) {
            if (s.canary === false) throw new Error("no");
            return { metadata: recordedDryRuns.jobs.canary.metadata };
         }
         if (s.fail) throw new Error("Access Denied: Table p:d.t");
         if (s.hang) await new Promise(() => undefined);
         return {
            metadata: {
               statistics: {
                  query: {
                     statementType: s.statementType ?? "SELECT",
                     referencedTables: (s.referenced ?? []).map((t) => ({
                        projectId: "p",
                        datasetId: "d",
                        tableId: t.table,
                     })),
                     schema: { fields: s.fields },
                  },
               },
            },
         };
      },
      bigQuery: {
         dataset: () => ({
            table: (name: string) => ({
               async getMetadata() {
                  if (s.hangTableGet) await new Promise(() => undefined);
                  const listed = s.referenced?.find((t) => t.table === name);
                  const own = s.tables?.[name];
                  if (own) return [own];
                  if (!listed) throw new Error("Not found");
                  return [
                     {
                        type: listed.type,
                        schema: {
                           fields: [
                              {
                                 name: "x",
                                 type: "STRING",
                                 ...(listed.collated
                                    ? { collation: "und:ci" }
                                    : {}),
                              },
                           ],
                        },
                     },
                  ];
               },
            }),
         }),
      },
   } as unknown as Connection;
}

const STRING = { name: "s", type: "STRING", mode: "NULLABLE" };

async function kindOf(s: StandIn, projection = false) {
   const d = await describeExtractColumns(
      standIn(s),
      {
         sql: "SELECT s FROM d.t",
         columns: [
            projection
               ? {
                    name: "s",
                    projection: {
                       kind: "table",
                       tablePath: "p.d.t",
                       column: "s",
                    },
                 }
               : { name: "s" },
         ],
      },
      { target: { queryName: "q" } },
   );
   return { comparison: d.columns[0]?.strings[0]?.comparison, d };
}

describe("describeExtractColumns on a BigQuery stand-in", () => {
   it("maps DATETIME to TIMESTAMP, and gives a STRUCT with an unmapped member a fix", async () => {
      const d = await describeExtractColumns(
         standIn({
            fields: [
               { name: "dt", type: "DATETIME", mode: "NULLABLE" },
               {
                  name: "st",
                  type: "RECORD",
                  mode: "NULLABLE",
                  fields: [
                     { name: "bn", type: "BIGNUMERIC" },
                     { name: "n", type: "INTEGER" },
                  ],
               },
            ],
            referenced: [{ table: "t", type: "TABLE" }],
         }),
         { sql: "SELECT dt, st FROM d.t", columns: [] },
         { target: { queryName: "q" } },
      );
      expect(
         d.columns.map((c) => [c.name, c.originType, c.duckdbType]),
      ).toEqual([
         ["dt", "DATETIME", "TIMESTAMP"],
         ["st", "STRUCT<bn BIGNUMERIC, n INT64>", undefined],
      ]);
      expect(d.findings).toEqual([
         expect.objectContaining({
            code: "extract-type-unmapped",
            location: { queryName: "q", column: "st.bn" },
            fix: [
               {
                  requiresConfirmation: true,
                  note: expect.stringContaining(
                     "adds the member as its own column, st_bn; it does not remove st, which still refuses the extract until it is taken out of the query",
                  ),
                  edits: [
                     {
                        kind: "set_query_column",
                        queryName: "q",
                        column: "st_bn",
                        expression: 'st.bn::"NUMERIC"',
                     },
                  ],
               },
            ],
         }),
      ]);
   });

   it("takes the collation the result schema names, even when the dry run lists no table it reads", async () => {
      // An authorized view's tables are left out of the list; the result
      // schema still carries the collation (serve/collation/bigquery.ts).
      const { comparison } = await kindOf({
         fields: [{ ...STRING, collation: "und:ci" }],
         referenced: [],
      });
      expect(comparison).toEqual({
         kind: "equality",
         reason: "compares under the collation und:ci",
      });
   });

   it("gives up on a dry run or a tables.get that never answers, as an unreachable origin", async () => {
      for (const s of [
         { fields: [STRING], hang: true },
         {
            fields: [STRING],
            referenced: [{ table: "t", type: "TABLE" }],
            hangTableGet: true,
         },
      ]) {
         const started = Date.now();
         const d = await describeExtractColumns(
            standIn(s),
            { sql: "SELECT s FROM d.t", columns: [] },
            { target: { queryName: "q" }, timeoutMs: 300 },
         );
         expect(Date.now() - started).toBeLessThan(5_000);
         expect(d.findings).toEqual([
            expect.objectContaining({
               code: "extract-origin-unreachable",
               message: expect.stringMatching(/timeout|timed out/i),
            }),
         ]);
      }
   });

   it("proves a string byte-wise when every listed table is a base table holding no collation", async () => {
      const { comparison } = await kindOf({
         fields: [STRING],
         referenced: [{ table: "t", type: "TABLE" }],
      });
      expect(comparison).toEqual({ kind: "bytewise" });
   });

   it("leaves a string unknown, saying why, when a listed table holds a collation or is not a base table", async () => {
      expect(
         (
            await kindOf({
               fields: [STRING],
               referenced: [{ table: "t", type: "TABLE", collated: true }],
            })
         ).comparison,
      ).toEqual({
         kind: "unknown",
         reason: "a table the query reads holds a collated column",
      });
      expect(
         (
            await kindOf({
               fields: [STRING],
               referenced: [{ table: "t", type: "EXTERNAL" }],
            })
         ).comparison,
      ).toEqual({
         kind: "unknown",
         reason:
            "a table the query reads is not a base table (a view, an external table)",
      });
      expect(
         (await kindOf({ fields: [STRING], canary: false })).comparison,
      ).toEqual({
         kind: "unknown",
         reason:
            "this connection's dry runs are not proved to report collation",
      });
   });

   it("reads a plain projection's collation from its own table when the dry run proves nothing", async () => {
      const t = (collation?: string) => ({
         t: {
            type: "TABLE",
            schema: {
               fields: [
                  {
                     name: "s",
                     type: "STRING",
                     ...(collation ? { collation } : {}),
                  },
                  { name: "other", type: "STRING", collation: "und:ci" },
               ],
            },
         },
      });
      const clean = await kindOf(
         {
            fields: [STRING],
            referenced: [{ table: "t", type: "TABLE", collated: true }],
            tables: t(),
         },
         true,
      );
      expect(clean.comparison).toEqual({ kind: "bytewise" });
      const collated = await kindOf(
         {
            fields: [STRING],
            referenced: [{ table: "t", type: "TABLE", collated: true }],
            tables: t("und:ci"),
         },
         true,
      );
      expect(collated.comparison).toEqual({
         kind: "equality",
         reason: "compares under the collation und:ci",
      });
   });

   it("never reads a projection's table the dry run does not list", async () => {
      let read = false;
      const connection = standIn({
         fields: [STRING],
         referenced: [{ table: "t", type: "TABLE", collated: true }],
      });
      const bq = (connection as unknown as { bigQuery: { dataset: unknown } })
         .bigQuery;
      bq.dataset = () => ({
         table: (name: string) => ({
            async getMetadata() {
               if (name === "secret") read = true;
               throw new Error("Not found");
            },
         }),
      });
      const d = await describeExtractColumns(
         connection,
         {
            sql: "SELECT s FROM d.t",
            columns: [
               {
                  name: "s",
                  projection: {
                     kind: "table",
                     tablePath: "p.d.secret",
                     column: "s",
                  },
               },
            ],
         },
         { target: { queryName: "q" } },
      );
      expect(read).toBe(false);
      expect(d.columns[0].strings[0].comparison.kind).toBe("unknown");
   });

   it("matches a two-part projection path only in the connection's own project", async () => {
      for (const [projectId, expected] of [
         ["p", true],
         ["other", false],
         ["{{projectId}}", false],
      ] as const) {
         let read = false;
         const connection = standIn({
            fields: [STRING],
            // No canary: the listed tables are not read for the gap, only the projection.
            canary: false,
            referenced: [{ table: "t", type: "TABLE", collated: true }],
         });
         const c = connection as unknown as {
            projectId: string;
            bigQuery: { dataset: unknown };
         };
         c.projectId = projectId;
         c.bigQuery.dataset = () => ({
            table: () => ({
               async getMetadata() {
                  read = true;
                  throw new Error("Not found");
               },
            }),
         });
         await describeExtractColumns(
            connection,
            {
               sql: "SELECT s FROM d.t",
               columns: [
                  {
                     name: "s",
                     projection: {
                        kind: "table",
                        tablePath: "d.t",
                        column: "s",
                     },
                  },
               ],
            },
            { target: { queryName: "q" } },
         );
         expect(read, projectId).toBe(expected);
      }
   });

   it("refuses SQL the dry run reads as anything but one SELECT", async () => {
      for (const statementType of ["SCRIPT", "DELETE", "CREATE_TABLE"]) {
         const { d } = await kindOf({ fields: [STRING], statementType });
         expect(d.columns).toEqual([]);
         expect(d.findings).toEqual([
            expect.objectContaining({
               code: "extract-origin-unreachable",
               message: expect.stringContaining("is not one SELECT"),
            }),
         ]);
      }
   });

   it("reports a dry run that fails as an unreachable origin", async () => {
      const { d } = await kindOf({ fields: [STRING], fail: true });
      expect(d.columns).toEqual([]);
      expect(d.findings).toEqual([
         expect.objectContaining({
            code: "extract-origin-unreachable",
            message: "bq could not describe q: Access Denied: Table p:d.t",
         }),
      ]);
   });

   it("refuses a dialect with no describe", async () => {
      const d = await describeExtractColumns(
         { name: "pr", dialectName: "presto" } as unknown as Connection,
         { sql: "SELECT 1", columns: [] },
         { target: { queryName: "q" } },
      );
      expect(d.findings.map((f) => f.code)).toEqual([
         "extract-origin-unsupported",
      ]);
   });
});
