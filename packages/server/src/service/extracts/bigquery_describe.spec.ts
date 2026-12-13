// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The BigQuery describe's conformance table on a stand-in connection: its
 * types, its string verdicts where the dry run cannot prove a string
 * byte-wise (a plain projection read from its table's schema, D15; anything
 * else unknown with the reason), and a dry run that fails, hangs or carries
 * no schema as an unreachable origin. The real dry runs are
 * `describe_extract_bigquery.spec.ts`.
 */

import type { Connection } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import recordedDryRuns from "../../test_helpers/bigquery_dry_run_fixtures.json";
import { DRY_RUN_CANARY_SQL } from "../materialization";
import {
   bytewise,
   collationTable,
   describeSessionConformance,
   equality,
   type FakeOrigin,
   typeTable,
   unknown,
} from "../../test_helpers/conformance/dialect_describe";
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

/** The stand-in as a fake origin; a dry run sends nothing worth recording. */
const origin = (s: StandIn): FakeOrigin => ({
   connection: standIn(s),
   sent: () => [],
});

/** A result-schema field: its BigQuery type, and a RECORD's members. */
interface BigQueryField {
   readonly type: string;
   readonly fields?: readonly { name: string; type: string }[];
}

typeTable<BigQueryField>(
   "BigQuery types as an extract stores them",
   [
      {
         title: "DATETIME",
         native: { type: "DATETIME" },
         origin: "DATETIME",
         stored: "TIMESTAMP",
      },
      {
         // A STRUCT with an unmapped member: a fix that adds the member as
         // its own column.
         title: "STRUCT<bn BIGNUMERIC, n INT64>",
         native: {
            type: "RECORD",
            fields: [
               { name: "bn", type: "BIGNUMERIC" },
               { name: "n", type: "INTEGER" },
            ],
         },
         origin: "STRUCT<bn BIGNUMERIC, n INT64>",
         refused: {
            at: "{}.bn",
            adds: "{}_bn",
            fix: ['{}.bn::"NUMERIC"'],
            confirm: true,
            note: "adds the member as its own column, {}_bn; it does not remove {}, which still refuses the extract until it is taken out of the query",
         },
      },
   ],
   (native, column) =>
      describeExtractColumns(
         standIn({
            fields: [{ name: column, mode: "NULLABLE", ...native }],
            referenced: [{ table: "t", type: "TABLE" }],
         }),
         { sql: `SELECT ${column} FROM d.t`, columns: [] },
         { target: { queryName: "q" } },
      ),
);

const PROJECTED_TABLE = (collation?: string) => ({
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

collationTable<readonly [string, StandIn, boolean?]>(
   "how a BigQuery string compares",
   [
      // An authorized view's tables are left out of the list; the result
      // schema still carries the collation (serve/collation/bigquery.ts).
      [
         [
            "the collation the result schema names, no table listed",
            { fields: [{ ...STRING, collation: "und:ci" }], referenced: [] },
         ],
         equality("compares under the collation und:ci"),
      ],
      [
         [
            "every listed table a base table holding no collation",
            { fields: [STRING], referenced: [{ table: "t", type: "TABLE" }] },
         ],
         bytewise,
      ],
      [
         [
            "a listed table holding a collation",
            {
               fields: [STRING],
               referenced: [{ table: "t", type: "TABLE", collated: true }],
            },
         ],
         unknown("a table the query reads holds a collated column"),
      ],
      [
         [
            "a listed table that is not a base table",
            {
               fields: [STRING],
               referenced: [{ table: "t", type: "EXTERNAL" }],
            },
         ],
         unknown(
            "a table the query reads is not a base table (a view, an external table)",
         ),
      ],
      [
         [
            "dry runs not proved to report collation",
            { fields: [STRING], canary: false },
         ],
         unknown(
            "this connection's dry runs are not proved to report collation",
         ),
      ],
      // A plain projection's collation, read from its own table when the
      // dry run proves nothing.
      [
         [
            "a projection of a column its table holds no collation for",
            {
               fields: [STRING],
               referenced: [{ table: "t", type: "TABLE", collated: true }],
               tables: PROJECTED_TABLE(),
            },
            true,
         ],
         bytewise,
      ],
      [
         [
            "a projection of a collated column",
            {
               fields: [STRING],
               referenced: [{ table: "t", type: "TABLE", collated: true }],
               tables: PROJECTED_TABLE("und:ci"),
            },
            true,
         ],
         equality("compares under the collation und:ci"),
      ],
   ],
   async ([, s, projection]) => {
      const { comparison } = await kindOf(s, projection);
      return comparison as never;
   },
   ([title]) => title,
);

describeSessionConformance("BigQuery", {
   driverError: {
      origin: origin({ fields: [STRING], fail: true }),
      sql: "SELECT s FROM d.t",
      message: "bq could not describe q: Access Denied: Table p:d.t",
      exact: true,
   },
   deadlines: [
      {
         title: "a dry run that never answers",
         origin: () => origin({ fields: [STRING], hang: true }),
         timeoutMs: 300,
         message: /timeout|timed out/i,
      },
      {
         title: "a tables.get that never answers",
         origin: () =>
            origin({
               fields: [STRING],
               referenced: [{ table: "t", type: "TABLE" }],
               hangTableGet: true,
            }),
         timeoutMs: 300,
         message: /timeout|timed out/i,
      },
   ],
   // The dry run reads it as anything but one SELECT.
   notOneSelect: {
      origin: (statementType) => origin({ fields: [STRING], statementType }),
      sqls: ["SCRIPT", "DELETE", "CREATE_TABLE"],
   },
});

describe("describeExtractColumns on a BigQuery stand-in", () => {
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
