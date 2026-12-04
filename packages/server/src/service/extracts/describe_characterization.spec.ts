// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The describe's whole output pinned in one golden: the judge over a column
 * of every kind, the Postgres describe over a stand-in session (the
 * statements it sends, in order, and what it reads back), the BigQuery
 * describe over a stand-in dry run, and the refusals. A change to any
 * message, fix, type or statement shows as a diff of the golden.
 *
 *    UPDATE_GOLDEN=1 bun test src/service/extracts/describe_characterization.spec.ts
 */

import type { Connection } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import recordedDryRuns from "../../test_helpers/bigquery_dry_run_fixtures.json";
import { DRY_RUN_CANARY_SQL } from "../materialization";
import { describeExtractColumns } from "./describe_extract";
import { judgeExtractColumns, type OriginColumn } from "./extract_types";

const GOLDEN_PATH = path.join(
   __dirname,
   "..",
   "..",
   "testdata",
   "extract_describe.golden.json",
);

/** A column of every kind the judge tells apart. */
const JUDGED: OriginColumn[] = [
   { name: "id", type: { kind: "scalar", origin: "int4", duckdb: "BIGINT" } },
   {
      name: "tags",
      type: {
         kind: "list",
         origin: "text[]",
         element: {
            kind: "scalar",
            origin: "text",
            duckdb: "VARCHAR",
            text: { kind: "bytewise" },
         },
      },
   },
   {
      name: "rec",
      type: {
         kind: "struct",
         origin: "STRUCT<a INT64, Label STRING>",
         fields: [
            {
               name: "a",
               type: { kind: "scalar", origin: "INT64", duckdb: "BIGINT" },
            },
            {
               name: "Label",
               type: {
                  kind: "scalar",
                  origin: "STRING",
                  duckdb: "VARCHAR",
                  text: { kind: "order", collation: "en_US" },
               },
            },
         ],
      },
   },
   {
      name: "geo",
      code: "location",
      type: {
         kind: "unmapped",
         origin: "GEOGRAPHY",
         fix: { cast: '::"STRING"', changesValues: true, note: "n" },
      },
   },
   {
      name: "blob",
      type: { kind: "unmapped", origin: "bytea" },
   },
   {
      name: "nested",
      type: {
         kind: "struct",
         origin: "STRUCT<g GEOGRAPHY>",
         fields: [
            {
               name: "g",
               type: {
                  kind: "unmapped",
                  origin: "GEOGRAPHY",
                  fix: { cast: '::"STRING"', changesValues: true },
               },
            },
         ],
      },
   },
   {
      name: "arr",
      type: {
         kind: "list",
         origin: "ARRAY<GEOGRAPHY>",
         element: {
            kind: "unmapped",
            origin: "GEOGRAPHY",
            fix: { cast: '::"STRING"', changesValues: true, note: "m" },
         },
      },
   },
   {
      name: "total",
      code: "amount.sum()",
      type: {
         kind: "unconstrained",
         origin: "numeric",
         reason: "sum() of a numeric",
      },
   },
   {
      name: "wide",
      code: "big.sum()",
      type: {
         kind: "unconstrained",
         origin: "numeric",
         reason: "wide",
         fix: { cast: '::"numeric(38,4)"', changesValues: true, note: "keeps" },
      },
   },
   {
      name: "ci",
      type: {
         kind: "scalar",
         origin: "citext",
         duckdb: "VARCHAR",
         text: { kind: "equality", reason: "is citext" },
      },
   },
   {
      name: "acked",
      type: {
         kind: "scalar",
         origin: "citext",
         duckdb: "VARCHAR",
         text: { kind: "equality", reason: "is citext" },
      },
   },
   {
      name: "computed",
      type: {
         kind: "scalar",
         origin: "text",
         duckdb: "VARCHAR",
         text: { kind: "unknown", reason: "computed" },
      },
   },
   {
      name: "padded",
      type: {
         kind: "scalar",
         origin: "character(3)",
         duckdb: "VARCHAR",
         text: { kind: "equality", reason: "ignores trailing spaces" },
         textCast: { cast: '::"text"', changesValues: true, note: "drops" },
      },
   },
   {
      name: "padded_list",
      type: {
         kind: "list",
         origin: "character(3)[]",
         element: {
            kind: "scalar",
            origin: "character(3)",
            duckdb: "VARCHAR",
            text: { kind: "equality", reason: "ignores trailing spaces" },
            textCast: { cast: '::"text"', changesValues: true },
         },
      },
   },
   {
      name: "lost",
      type: {
         kind: "scalar",
         origin: "character(3)",
         duckdb: "VARCHAR",
         text: { kind: "equality", reason: "and nondeterministic" },
         exactNote: "matches lost",
      },
   },
];

/** A `pg` client stand-in: the catalog below, every statement logged. */
function pgStandIn(failParse?: { code: string; message: string }) {
   const log: string[] = [];
   const numeric = (p: number, s: number) => (p << 16) + s + 4;
   const types: Record<number, Record<string, unknown>> = {
      23: {
         typname: "int4",
         nspname: "pg_catalog",
         typtype: "b",
         typbasetype: 0,
         typtypmod: -1,
         typelem: 0,
         typcategory: "N",
         typrelid: 0,
         typlen: 4,
         formatted: "integer",
      },
      25: {
         typname: "text",
         nspname: "pg_catalog",
         typtype: "b",
         typbasetype: 0,
         typtypmod: -1,
         typelem: 0,
         typcategory: "S",
         typrelid: 0,
         typlen: -1,
         formatted: "text",
      },
      700: {
         typname: "float4",
         nspname: "pg_catalog",
         typtype: "b",
         typbasetype: 0,
         typtypmod: -1,
         typelem: 0,
         typcategory: "N",
         typrelid: 0,
         typlen: 4,
         formatted: "real",
      },
      1042: {
         typname: "bpchar",
         nspname: "pg_catalog",
         typtype: "b",
         typbasetype: 0,
         typtypmod: -1,
         typelem: 0,
         typcategory: "S",
         typrelid: 0,
         typlen: -1,
         formatted: "character(3)",
      },
      1700: {
         typname: "numeric",
         nspname: "pg_catalog",
         typtype: "b",
         typbasetype: 0,
         typtypmod: -1,
         typelem: 0,
         typcategory: "N",
         typrelid: 0,
         typlen: -1,
         formatted: "numeric",
      },
      90001: {
         typname: "citext",
         nspname: "public",
         typtype: "b",
         typbasetype: 0,
         typtypmod: -1,
         typelem: 0,
         typcategory: "S",
         typrelid: 0,
         typlen: -1,
         formatted: "citext",
      },
   };
   const attributes: Record<number, Record<string, unknown>> = {
      1: { attname: "id", atttypid: 23, atttypmod: -1, attcollation: 0 },
      2: {
         attname: "amount",
         atttypid: 1700,
         atttypmod: numeric(12, 2),
         attcollation: 0,
      },
      3: { attname: "name", atttypid: 25, atttypmod: -1, attcollation: 100 },
      4: { attname: "code", atttypid: 1042, atttypmod: 7, attcollation: 950 },
   };
   const collations: Record<number, Record<string, unknown>> = {
      100: {
         name: "default",
         det: true,
         cc: "en_US.UTF-8",
         prov: "d",
         dbc: "en_US.UTF-8",
         dbp: "c",
      },
      950: {
         name: "C",
         det: true,
         cc: "C",
         prov: "c",
         dbc: "en_US.UTF-8",
         dbp: "c",
      },
   };
   const field = (
      name: string,
      tableID: number,
      columnID: number,
      dataTypeID: number,
      dataTypeModifier = -1,
   ) => ({ name, tableID, columnID, dataTypeID, dataTypeModifier });
   const described = [
      field("id", 5000, 1, 23),
      field("amount", 5000, 2, 1700, numeric(12, 2)),
      field("name", 5000, 3, 25),
      field("code", 5000, 4, 1042, 7),
      field("ci", 0, 0, 90001),
      field("total", 0, 0, 1700),
      field("avg_x", 0, 0, 1700),
      field("f4", 0, 0, 700),
      field("label", 0, 0, 25),
   ];
   const client = {
      async connect() {
         log.push("connect");
      },
      async end() {
         log.push("end");
      },
      query(config: unknown, values?: unknown[]) {
         const custom = config as {
            text?: string;
            submit?: (c: unknown) => void;
            handleRowDescription?: (m: unknown) => void;
            handleReadyForQuery?: () => void;
            handleError?: (e: unknown) => void;
         };
         if (typeof custom.submit === "function") {
            const sent: string[] = [];
            custom.submit({
               parse: (m: { text: string }) => sent.push(`Parse ${m.text}`),
               describe: () => sent.push("Describe"),
               sync: () => sent.push("Sync"),
            });
            log.push(sent.join(" | "));
            const text = String(custom.text);
            queueMicrotask(() => {
               if (failParse && text.includes("extract_describe")) {
                  custom.handleError?.(
                     Object.assign(new Error(failParse.message), {
                        code: failParse.code,
                     }),
                  );
                  return;
               }
               custom.handleRowDescription?.({
                  fields: text.includes("extract_describe")
                     ? described
                     : [field("amount", 5000, 2, 1700, numeric(12, 2))],
               });
               custom.handleReadyForQuery?.();
            });
            return undefined;
         }
         const text = typeof config === "string" ? config : String(custom.text);
         log.push(
            `${text.replace(/\d+$/, (n) => (/timeout/.test(text) ? "<ms>" : n))}${values ? ` ${JSON.stringify(values)}` : ""}`,
         );
         const [a, b] = values ?? [];
         let rows: unknown[] = [];
         if (text.includes("FROM pg_type"))
            rows = [types[Number(a)]].filter(Boolean);
         else if (
            text.includes("FROM pg_attribute") &&
            text.includes("attnum = ")
         )
            rows = [attributes[Number(b)]].filter(Boolean);
         else if (text.includes("FROM pg_collation"))
            rows = [collations[Number(a)]].filter(Boolean);
         return Promise.resolve({ rows, fields: [] });
      },
   };
   const connection = {
      name: "pg",
      dialectName: "postgres",
      getClient: async () => client,
   } as unknown as Connection;
   return { connection, log };
}

const PG_QUERY = {
   sql: "SELECT base.id, base.amount FROM public.t AS base",
   columns: [
      {
         name: "id",
         code: "id",
         projection: {
            kind: "table" as const,
            tablePath: "public.t",
            column: "id",
         },
      },
      {
         name: "total",
         code: "amount.sum()",
         aggregate: {
            fn: "sum",
            operand: {
               kind: "table" as const,
               tablePath: "public.t",
               column: "amount",
            },
         },
      },
      { name: "avg_x", code: "amount.avg()", aggregate: { fn: "avg" } },
      { name: "f4", code: "f4" },
   ],
};

/** A BigQuery stand-in: the canary passes, the one table it lists holds no collation. */
function bigQueryStandIn(): Connection {
   const fields = [
      { name: "n", type: "INT64", mode: "NULLABLE" },
      { name: "amount", type: "NUMERIC", precision: "10", scale: "2" },
      { name: "big", type: "BIGNUMERIC" },
      { name: "ci", type: "STRING", collation: "und:ci" },
      { name: "s", type: "STRING" },
      {
         name: "items",
         type: "RECORD",
         mode: "REPEATED",
         fields: [
            { name: "order", type: "STRING" },
            { name: "Qty", type: "INT64" },
         ],
      },
      { name: "geo", type: "GEOGRAPHY" },
   ];
   return {
      name: "bq",
      dialectName: "standardsql",
      projectId: "p",
      async dryRunSQLQuery(sql: string) {
         if (sql === DRY_RUN_CANARY_SQL) {
            return { metadata: recordedDryRuns.jobs.canary.metadata };
         }
         return {
            metadata: {
               statistics: {
                  query: {
                     statementType: "SELECT",
                     referencedTables: [
                        { projectId: "p", datasetId: "d", tableId: "t" },
                     ],
                     schema: { fields },
                  },
               },
            },
         };
      },
      bigQuery: {
         dataset: () => ({
            table: () => ({
               async getMetadata() {
                  return [
                     {
                        type: "TABLE",
                        schema: { fields: [{ name: "x", type: "STRING" }] },
                     },
                  ];
               },
            }),
         }),
      },
   } as unknown as Connection;
}

async function rendered(): Promise<string> {
   const target = { queryName: "q" };
   const judge = judgeExtractColumns(JUDGED, {
      connectionName: "origin",
      file: "m.malloy",
      target,
      exactCompare: ["acked"],
   });
   const judgeView = judgeExtractColumns(JUDGED.slice(0, 4), {
      connectionName: "origin",
      target: { sourceName: "s", viewName: "v" },
      exactCompare: [],
   });

   const pg = pgStandIn();
   const postgres = await describeExtractColumns(pg.connection, PG_QUERY, {
      target,
      exactCompare: ["name"],
   });
   const pgRefused = pgStandIn({ code: "42601", message: "syntax error" });
   const postgresNotOneSelect = await describeExtractColumns(
      pgRefused.connection,
      PG_QUERY,
      { target },
   );

   const bigquery = await describeExtractColumns(
      bigQueryStandIn(),
      { sql: "SELECT * FROM d.t", columns: [{ name: "geo", code: "geo" }] },
      { target },
   );

   const unsupported = await describeExtractColumns(
      { name: "sf", dialectName: "snowflake" } as unknown as Connection,
      { sql: "SELECT 1", columns: [] },
      { target },
   );
   const unreachable = await describeExtractColumns(
      { name: "pg2", dialectName: "postgres" } as unknown as Connection,
      { sql: "SELECT 1", columns: [] },
      {},
   );

   return `${JSON.stringify(
      {
         judge,
         judgeView,
         postgres: { described: postgres, statements: pg.log },
         postgresNotOneSelect: {
            described: postgresNotOneSelect,
            statements: pgRefused.log,
         },
         bigquery,
         unsupported,
         unreachable,
      },
      null,
      2,
   )}\n`;
}

describe("the describe's output", () => {
   it("matches the committed golden", async () => {
      const text = await rendered();
      if (process.env.UPDATE_GOLDEN === "1") {
         fs.mkdirSync(path.dirname(GOLDEN_PATH), { recursive: true });
         fs.writeFileSync(GOLDEN_PATH, text);
      }
      expect(text).toBe(fs.readFileSync(GOLDEN_PATH, "utf8"));
   });

   it("refuses a dialect named after an Object prototype member as unsupported", async () => {
      for (const dialect of ["constructor", "toString", "__proto__"]) {
         const d = await describeExtractColumns(
            { name: "x", dialectName: dialect } as unknown as Connection,
            { sql: "SELECT 1", columns: [] },
            {},
         );
         expect(
            d.findings.map((f) => f.code),
            dialect,
         ).toEqual(["extract-origin-unsupported"]);
      }
   });

   it("reads an operand only by a table path of SQL names, each quoted", async () => {
      const pg = pgStandIn();
      const d = await describeExtractColumns(
         pg.connection,
         {
            ...PG_QUERY,
            columns: PG_QUERY.columns.map((c) =>
               c.name === "total"
                  ? {
                       ...c,
                       aggregate: {
                          fn: "sum",
                          operand: {
                             kind: "table" as const,
                             tablePath: "t; DROP TABLE x",
                             column: "amount",
                          },
                       },
                    }
                  : c,
            ),
         },
         { target: { queryName: "q" } },
      );
      expect(pg.log.some((s) => s.includes("DROP"))).toBe(false);
      expect(
         d.findings.find((f) => f.location.column === "total")?.message,
      ).toContain("sum() of a column whose type could not be read");
   });
});
