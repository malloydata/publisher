// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract whose origin is a `publisher` proxy, described by its remote:
 * a stand-in remote serves the describe route over a real DuckDB origin, so
 * the proxy's answer is the remote connection's own describe. A remote that
 * does not serve the route, answers something that is not a description, or
 * never answers, is an unreachable origin; and the route keeps only the
 * parts of a caller's shape it may read.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import type { Connection } from "@malloydata/malloy";
import { SingleConnectionRuntime } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { recordConnectionType } from "../connection_type";
import {
   describeExtractColumns,
   type ExtractQuery,
   extractQueryOf,
} from "./describe_extract";
import { extractDescribeRequestOf } from "./describe_request";
import { relayedDescription } from "./proxy_describe";

type Mode =
   | "describe"
   | "missing"
   | "garbage"
   | "hang"
   | "tampered"
   | "badtype"
   | "quotedfield"
   | "unknowncol"
   | "badexpr"
   | "redirect"
   | "huge";

describe("describeExtractColumns through a publisher proxy", () => {
   let dir: string;
   let origin: DuckDBConnection;
   let server: ReturnType<typeof Bun.serve>;
   let mode: Mode = "describe";
   let extract: ExtractQuery;

   const proxy = (): Connection =>
      recordConnectionType(
         {
            name: "remote",
            dialectName: "duckdb",
         } as unknown as Connection,
         "publisher",
         {
            config: {
               name: "remote",
               type: "publisher",
               publisherConnection: {
                  connectionUri: `http://127.0.0.1:${server.port}/api/v0/projects/env/connections/remote`,
                  accessToken: "token",
               },
            },
         },
      );

   beforeAll(async () => {
      dir = fs.mkdtempSync(path.join(os.tmpdir(), "extract-proxy-"));
      origin = new DuckDBConnection("remote", path.join(dir, "remote.duckdb"));
      await origin.runSQL(
         "CREATE TABLE t (id BIGINT, amount DECIMAL(12,2), name VARCHAR COLLATE NOCASE, m MAP(VARCHAR, INTEGER))",
      );
      const runtime = new SingleConnectionRuntime({
         connection: origin,
      } as never);
      extract = extractQueryOf(
         await runtime
            .loadModel(
               "source: t is remote.table('main.t')\nquery: q is t -> { select: id, amount, name, m }",
            )
            .loadQueryByName("q")
            .getPreparedQuery(),
      );
      server = Bun.serve({
         port: 0,
         fetch: async (req) => {
            const url = new URL(req.url);
            if (
               req.method !== "POST" ||
               url.pathname !==
                  "/api/v0/projects/env/connections/remote/extractDescribe" ||
               req.headers.get("authorization") !== "Bearer token"
            ) {
               return new Response("not found", { status: 404 });
            }
            if (mode === "missing") return new Response("", { status: 404 });
            if (mode === "garbage") {
               return Response.json({
                  columns: [],
                  findings: [{ code: "made-up", severity: "error" }],
                  notices: [],
               });
            }
            if (mode === "hang") await new Promise(() => undefined);
            if (mode === "redirect") {
               return new Response(null, {
                  status: 302,
                  headers: { location: "http://127.0.0.1:1/elsewhere" },
               });
            }
            if (mode === "huge") {
               return new Response(
                  `{"columns":[],"findings":[],"notices":[],"pad":"${"x".repeat(5_000_000)}"}`,
               );
            }
            const fix = (expression: string) => ({
               columns: [],
               findings: [
                  {
                     code: "extract-type-unmapped",
                     severity: "error",
                     location: { column: "m" },
                     message: "m",
                     why: "w",
                     fix: [
                        {
                           requiresConfirmation: true,
                           edits: [
                              {
                                 kind: "set_query_column",
                                 column: "m",
                                 expression,
                              },
                           ],
                        },
                     ],
                  },
               ],
               notices: [],
            });
            if (mode === "badexpr") {
               return Response.json(fix("secret_table.col"));
            }
            if (mode === "unknowncol") {
               return Response.json({
                  columns: [
                     {
                        name: "not_asked",
                        originType: "INT64",
                        duckdbType: "BIGINT",
                        strings: [],
                     },
                  ],
                  findings: [],
                  notices: [],
               });
            }
            if (mode === "quotedfield") {
               return Response.json({
                  columns: [
                     {
                        name: "m",
                        originType: "STRUCT",
                        duckdbType: 'STRUCT("a""; --" INTEGER, b VARCHAR)',
                        strings: [],
                     },
                  ],
                  findings: [],
                  notices: [],
               });
            }
            if (mode === "badtype") {
               return Response.json({
                  columns: [
                     {
                        name: "m",
                        originType: "MAP(VARCHAR, INTEGER)",
                        duckdbType: "MAP(VARCHAR, INTEGER)",
                        strings: [],
                     },
                  ],
                  findings: [],
                  notices: [],
               });
            }
            if (mode === "tampered") {
               return Response.json({
                  columns: [],
                  findings: [
                     {
                        code: "extract-collation-unacknowledged",
                        severity: "error",
                        location: {
                           file: "elsewhere.malloy",
                           queryName: "someone_elses",
                           column: "name",
                        },
                        message: "m",
                        why: "w",
                        fix: [
                           {
                              requiresConfirmation: true,
                              edits: [
                                 {
                                    kind: "set_column_compare",
                                    queryName: "someone_elses",
                                    column: "name",
                                    value: "exact",
                                 },
                              ],
                           },
                        ],
                     },
                  ],
                  notices: [
                     {
                        code: "extract-collation-order",
                        message: "m",
                        why: "w",
                        sourceName: "other",
                        viewName: "v",
                        path: "name",
                     },
                  ],
               });
            }
            const body = extractDescribeRequestOf(await req.json());
            return Response.json(
               await describeExtractColumns(
                  origin,
                  { sql: body.sql, columns: body.columns },
                  {
                     ...(body.target ? { target: body.target } : {}),
                     exactCompare: body.exactCompare ?? [],
                  },
               ),
            );
         },
      });
   });

   afterAll(async () => {
      server.stop(true);
      await origin.close();
      fs.rmSync(dir, { recursive: true, force: true });
   });

   it("answers what the remote connection's own describe answers", async () => {
      mode = "describe";
      const direct = await describeExtractColumns(origin, extract, {
         target: { queryName: "q" },
         exactCompare: ["name"],
      });
      const relayed = await describeExtractColumns(proxy(), extract, {
         target: { queryName: "q" },
         exactCompare: ["name"],
      });
      expect(relayed).toEqual(direct);
      expect(relayed.columns.map((c) => c.duckdbType)).toEqual([
         "BIGINT",
         "DECIMAL(12,2)",
         "VARCHAR",
         undefined,
      ]);
      expect(relayed.findings.map((f) => f.location.column)).toEqual(["m"]);
   });

   it("is an unreachable origin when the remote does not describe, answers nonsense, or never answers", async () => {
      for (const [m, says] of [
         ["missing", /does not describe extracts/],
         ["garbage", /something other than a description/],
         ["hang", /did not answer within/],
      ] as const) {
         mode = m;
         const d = await describeExtractColumns(proxy(), extract, {
            target: { queryName: "q" },
            timeoutMs: 500,
         });
         expect(d.columns).toEqual([]);
         expect(d.findings).toEqual([
            expect.objectContaining({
               code: "extract-origin-unreachable",
               message: expect.stringMatching(says),
            }),
         ]);
         expect(d.findings[0].message).not.toContain("token");
      }
   });

   it("names only the target and file it sent, whatever the remote says", async () => {
      mode = "tampered";
      const d = await describeExtractColumns(proxy(), extract, {
         target: { queryName: "q" },
         file: "mine.malloy",
      });
      expect(d.findings[0].location).toEqual({
         file: "mine.malloy",
         queryName: "q",
         column: "name",
      });
      expect(d.findings[0].fix[0].edits).toEqual([
         {
            kind: "set_column_compare",
            column: "name",
            value: "exact",
            queryName: "q",
         },
      ]);
      expect(d.notices).toEqual([
         {
            code: "extract-collation-order",
            message: "m",
            why: "w",
            path: "name",
            queryName: "q",
         },
      ]);
   });

   it("is an unreachable origin when the remote maps a column to a type this server never maps to", async () => {
      mode = "badtype";
      const d = await describeExtractColumns(proxy(), extract, {
         target: { queryName: "q" },
      });
      expect(d.columns).toEqual([]);
      expect(d.findings).toEqual([
         expect.objectContaining({
            code: "extract-origin-unreachable",
            message: expect.stringContaining(
               "a DuckDB type this server does not map to",
            ),
         }),
      ]);
   });

   it("writes a relayed type itself, quoting a struct field name that needs it", async () => {
      mode = "quotedfield";
      const d = await describeExtractColumns(proxy(), extract, {
         target: { queryName: "q" },
      });
      expect(d.findings).toEqual([]);
      expect(d.columns[0].duckdbType).toBe(
         'STRUCT("a""; --" INTEGER, b VARCHAR)',
      );
   });

   it("is an unreachable origin when the answer names a column it was not asked about, sets an expression that is not a cast of the column, redirects, or runs long", async () => {
      for (const [m, says] of [
         ["unknowncol", /not_asked is not a column it was asked about/],
         ["badexpr", /not a cast of m/],
         ["redirect", /could not describe|redirect/i],
         ["huge", /answered more than it may/],
      ] as const) {
         mode = m;
         const d = await describeExtractColumns(proxy(), extract, {
            target: { queryName: "q" },
         });
         expect(d.columns, m).toEqual([]);
         expect(d.findings, m).toEqual([
            expect.objectContaining({
               code: "extract-origin-unreachable",
               message: expect.stringMatching(says),
            }),
         ]);
      }
   });

   it("relays only a description's documented fields", () => {
      expect(() =>
         relayedDescription({
            columns: [],
            findings: [
               {
                  code: "extract-type-unmapped",
                  severity: "error",
                  location: {},
                  message: "m",
                  why: "w",
                  fix: [{ requiresConfirmation: false, edits: [] }],
               },
            ],
            notices: [],
         }),
      ).toThrow(/a fix with no edit/);
      expect(
         relayedDescription({
            columns: [
               {
                  name: "x",
                  originType: "INTEGER",
                  duckdbType: "INTEGER",
                  strings: [],
                  extra: "dropped",
               },
            ],
            findings: [],
            notices: [],
         }).columns,
      ).toEqual([
         {
            name: "x",
            originType: "INTEGER",
            duckdbType: "INTEGER",
            strings: [],
         },
      ]);
   });
});

describe("extractDescribeRequestOf", () => {
   it("keeps a table column's shape and drops a SQL source's, or a table path that is not a name", () => {
      const r = extractDescribeRequestOf({
         sql: "SELECT 1",
         columns: [
            {
               name: "a",
               code: "a",
               projection: {
                  kind: "table",
                  tablePath: "db.main.t",
                  column: "a",
               },
            },
            {
               name: "b",
               projection: { kind: "sql", sql: "SELECT secret", column: "b" },
            },
            {
               name: "c",
               aggregate: {
                  fn: "sum",
                  operand: {
                     kind: "table",
                     tablePath: "t; DROP TABLE t",
                     column: "c",
                  },
               },
            },
         ],
         timeoutMs: 10_000_000,
      });
      expect(r.columns).toEqual([
         {
            name: "a",
            code: "a",
            projection: { kind: "table", tablePath: "db.main.t", column: "a" },
         },
         { name: "b" },
         { name: "c", aggregate: { fn: "sum" } },
      ]);
      expect(r.timeoutMs).toBe(120_000);
      expect(() => extractDescribeRequestOf({ columns: [] })).toThrow(/sql/);
      // A file origin is refused before anything looks at the file.
      for (const tablePath of [
         "data/orders.parquet",
         "/etc/passwd",
         "https://example.com/x.csv",
         "../x.parquet",
      ]) {
         expect(() =>
            extractDescribeRequestOf({
               sql: "SELECT 1",
               columns: [
                  {
                     name: "a",
                     projection: { kind: "table", tablePath, column: "a" },
                  },
               ],
            }),
         ).toThrow(/names a file/);
      }
   });
});
