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
         return {
            metadata: {
               statistics: {
                  query: {
                     statementType: "SELECT",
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
      { query: "q" },
   );
   return { comparison: d.columns[0]?.strings[0]?.comparison, d };
}

describe("describeExtractColumns on a BigQuery stand-in", () => {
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
         { name: "duck", dialectName: "duckdb" } as unknown as Connection,
         { sql: "SELECT 1", columns: [] },
         { query: "q" },
      );
      expect(d.findings.map((f) => f.code)).toEqual([
         "extract-origin-unsupported",
      ]);
   });
});
