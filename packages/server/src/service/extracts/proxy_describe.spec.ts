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
import sinon from "sinon";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { logger } from "../../logger";
import { recordConnectionType } from "../connections/connection_type";
import {
   describerRelayTable,
   describeExtractColumns,
   type ExtractQuery,
} from "./describe_extract";
import { extractQueryOf } from "../../test_helpers/extract_query";
import { extractDescribeRequestOf } from "./describe_request";
import { COMPARE_EXACT_NOTE } from "./extract_findings";
import {
   matchingRequest,
   PROXY_FAILURE,
   relayedDescription,
} from "./proxy_describe";

/** {@link matchingRequest} with the cast types this server's describers write. */
const matching = (
   d: Parameters<typeof matchingRequest>[0],
   r: Parameters<typeof matchingRequest>[1],
   table = describerRelayTable(),
) => matchingRequest(d, r, table);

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
   | "smuggle"
   | "unconfirmed"
   | "refused"
   | "probe"
   | "redirect"
   | "huge";

describe("describeExtractColumns through a publisher proxy", () => {
   let dir: string;
   let origin: DuckDBConnection;
   let server: ReturnType<typeof Bun.serve>;
   let mode: Mode = "describe";
   let probeBody: unknown;
   let extract: ExtractQuery;

   const proxy = (
      connectionUri = `http://127.0.0.1:${server.port}/api/v0/projects/env/connections/remote`,
   ): Connection =>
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
                  connectionUri,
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
            if (mode === "smuggle") {
               return Response.json(fix('m::"VARCHAR) AS c, (SELECT 42"'));
            }
            if (mode === "unconfirmed") {
               const body = fix('m::"VARCHAR"');
               body.findings[0].fix[0].requiresConfirmation = false;
               return Response.json(body);
            }
            if (mode === "probe") return Response.json(probeBody);
            if (mode === "refused") {
               return Response.json(
                  {
                     code: 400,
                     reason: "EXTRACT_DESCRIBE_ORIGIN_REFUSED",
                     message:
                        "'lake' is a DuckDB connection, which can read files",
                  },
                  { status: 400 },
               );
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
                        duckdbType: 'STRUCT("a""; --" INTEGER, "b" VARCHAR)',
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
         ["missing", /the remote does not describe extracts \(404\)/],
         ["garbage", /the remote answered something other than a description$/],
         [
            "hang",
            /^remote could not describe q: the remote did not answer within the describe's timeout$/,
         ],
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
         expect(d.findings[0].message).not.toContain("127.0.0.1");
      }
   });

   it("logs the remote it could not reach by its location without userinfo, query or fragment, and the token never", async () => {
      mode = "missing";
      const base = `http://127.0.0.1:${server.port}/api/v0/projects/env/connections/remote`;
      const warn = sinon.stub(logger, "warn");
      try {
         // A URI that carries a credential, as a pasted one can.
         await describeExtractColumns(
            proxy(`http://user:p4ssw0rd@${base.slice(7)}?sig=S3CRET#frag`),
            extract,
            { target: { queryName: "q" } },
         );
         const failure = (warn.args as unknown[][]).find(
            ([message]) =>
               message === "extract describe through a publisher proxy failed",
         );
         const { remote } = failure![1] as { remote: string };
         expect(remote).toStartWith(base);
         expect(remote).not.toMatch(/[?#@]/);
         const logged = JSON.stringify(warn.args);
         for (const secret of ["token", "p4ssw0rd", "S3CRET", "frag"]) {
            expect(logged).not.toContain(secret);
         }
      } finally {
         warn.restore();
      }
   });

   it("is an unreachable origin when the proxy names no remote connection", async () => {
      const noRemote = recordConnectionType(
         { name: "remote", dialectName: "duckdb" } as unknown as Connection,
         "publisher",
         {
            config: {
               name: "remote",
               type: "publisher",
               publisherConnection: {},
            },
         },
      );
      const d = await describeExtractColumns(noRemote, extract, {
         target: { queryName: "q" },
      });
      expect(d.findings).toEqual([
         expect.objectContaining({
            code: "extract-origin-unreachable",
            message: `remote could not describe q: ${PROXY_FAILURE.noRemote}`,
         }),
      ]);
   });

   it("is an unsupported origin, permanently, when the remote refuses a DuckDB-family connection", async () => {
      mode = "refused";
      const d = await describeExtractColumns(proxy(), extract, {
         target: { queryName: "q" },
      });
      expect(d.columns).toEqual([]);
      expect(d.findings).toEqual([
         expect.objectContaining({
            code: "extract-origin-unsupported",
            message:
               "remote is a duckdb connection, which an extract cannot read from",
            fix: [],
         }),
      ]);
      expect(d.findings[0].message).not.toContain("lake");
   });

   it("is an unreachable origin for a compare or a cast its finding's code does not offer", async () => {
      const probe = (code: string, edits: object[]) => ({
         columns: [],
         notices: [],
         findings: [
            {
               code,
               severity: "error",
               location: { column: "amount" },
               message: "m",
               why: "w",
               fix: [{ requiresConfirmation: true, note: "n", edits }],
            },
         ],
      });
      const exact = {
         kind: "set_column_compare",
         column: "amount",
         value: "exact",
      };
      const cast = {
         kind: "set_query_column",
         column: "amount",
         expression: 'amount::"numeric(38,9)"',
      };
      for (const [what, body] of [
         [
            "a numeric cast and a compare under numeric-unconstrained",
            probe("extract-numeric-unconstrained", [cast, exact]),
         ],
         [
            "a compare alone under numeric-unconstrained",
            probe("extract-numeric-unconstrained", [exact]),
         ],
         [
            "a compare alone under caller-dependent",
            probe("extract-caller-dependent", [exact]),
         ],
         [
            "a numeric cast beside a compare under collation-unacknowledged",
            probe("extract-collation-unacknowledged", [cast, exact]),
         ],
         [
            "two casts in one fix",
            probe("extract-numeric-unconstrained", [cast, cast]),
         ],
      ] as const) {
         mode = "probe";
         probeBody = body;
         const d = await describeExtractColumns(proxy(), extract, {
            target: { queryName: "q" },
         });
         expect(d.columns, what).toEqual([]);
         expect(d.findings, what).toEqual([
            expect.objectContaining({
               code: "extract-origin-unreachable",
               message: `remote could not describe q: ${PROXY_FAILURE.notDescription}`,
            }),
         ]);
      }
   });

   it("writes its own note on a compare alone, never the remote's", async () => {
      mode = "probe";
      probeBody = {
         columns: [],
         notices: [],
         findings: [
            {
               code: "extract-collation-unacknowledged",
               severity: "error",
               location: { column: "name" },
               message: "m",
               why: "w",
               fix: [
                  {
                     requiresConfirmation: true,
                     note: "trust me",
                     edits: [
                        {
                           kind: "set_column_compare",
                           column: "name",
                           value: "exact",
                        },
                     ],
                  },
               ],
            },
         ],
      };
      const d = await describeExtractColumns(proxy(), extract, {
         target: { queryName: "q" },
      });
      expect(d.findings[0].fix[0].note).toBe(COMPARE_EXACT_NOTE);
   });

   it("needs confirmation for every relayed fix, whatever the remote says", async () => {
      mode = "unconfirmed";
      const d = await describeExtractColumns(proxy(), extract, {
         target: { queryName: "q" },
      });
      expect(d.findings[0].fix[0].requiresConfirmation).toBe(true);
      expect(d.findings[0].fix[0].edits[0]).toEqual(
         expect.objectContaining({ expression: 'm::"VARCHAR"' }),
      );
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
      const warn = sinon.stub(logger, "warn");
      let d;
      try {
         d = await describeExtractColumns(proxy(), extract, {
            target: { queryName: "q" },
         });
         expect(JSON.stringify(warn.args)).toContain(
            "a DuckDB type this server does not map to (MAP(VARCHAR, INTEGER))",
         );
      } finally {
         warn.restore();
      }
      expect(d.columns).toEqual([]);
      expect(d.findings).toEqual([
         expect.objectContaining({
            code: "extract-origin-unreachable",
            message:
               "remote could not describe q: the remote answered something other than a description",
         }),
      ]);
      // A refused type is clipped in the detail.
      const long = `MAP(VARCHAR, ${"INTEGER".repeat(200)})`;
      let detail = "";
      try {
         relayedDescription({
            columns: [
               { name: "m", originType: "x", duckdbType: long, strings: [] },
            ],
            findings: [],
            notices: [],
         });
      } catch (err) {
         detail = (err as Error).message;
      }
      expect(detail).toContain("…)");
      expect(detail.length).toBeLessThan(160);
   });

   it("writes a relayed type itself, quoting a struct field name that needs it", async () => {
      mode = "quotedfield";
      const d = await describeExtractColumns(proxy(), extract, {
         target: { queryName: "q" },
      });
      expect(d.findings).toEqual([]);
      expect(d.columns[0].duckdbType).toBe(
         'STRUCT("a""; --" INTEGER, "b" VARCHAR)',
      );
   });

   it("is an unreachable origin when the answer names a column it was not asked about, sets an expression that is not this server's cast of the column, redirects, or runs long; the detail is logged, never relayed", async () => {
      const warn = sinon.stub(logger, "warn");
      try {
         for (const [m, says, detail] of [
            [
               "unknowncol",
               /something other than a description$/,
               /not_asked is not a column it was asked about/,
            ],
            [
               "badexpr",
               /something other than a description$/,
               /not this server's cast of m/,
            ],
            [
               "smuggle",
               /something other than a description$/,
               /not this server's cast of m/,
            ],
            ["redirect", /could not connect to the remote$/, /redirect/i],
            ["huge", /the remote answered more than it may$/, /^/],
         ] as const) {
            mode = m;
            warn.resetHistory();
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
            expect(d.findings[0].message, m).not.toContain("127.0.0.1");
            expect(JSON.stringify(warn.args), m).toMatch(detail);
         }
      } finally {
         warn.restore();
      }
   });

   it("admits a compare only under an unacknowledged collation, never under any other code", () => {
      const request = { sql: "SELECT 1", columns: [{ name: "a" }] };
      const under = (code: string) => ({
         columns: [],
         notices: [],
         findings: [
            {
               code: code as "extract-collation-unacknowledged",
               severity: "error" as const,
               location: { column: "a" },
               message: "m",
               why: "w",
               fix: [
                  {
                     requiresConfirmation: true,
                     edits: [
                        {
                           kind: "set_column_compare" as const,
                           column: "a",
                           value: "exact" as const,
                        },
                     ],
                  },
               ],
            },
         ],
      });
      expect(() =>
         matching(under("extract-collation-unacknowledged"), request),
      ).not.toThrow();
      for (const code of [
         "extract-watermark-unsupported",
         "extract-numeric-unconstrained",
         "extract-type-unmapped",
      ]) {
         expect(() => matching(under(code), request), code).toThrow(
            /compare="exact" is not one/,
         );
      }
   });

   it("refuses a fix that sets a query column twice", () => {
      const cast = {
         kind: "set_query_column" as const,
         column: "m",
         expression: 'm::"VARCHAR"',
      };
      expect(() =>
         matching(
            {
               columns: [],
               notices: [],
               findings: [
                  {
                     code: "extract-type-unmapped",
                     severity: "error",
                     location: { column: "m" },
                     message: "m",
                     why: "w",
                     fix: [{ requiresConfirmation: true, edits: [cast, cast] }],
                  },
               ],
            },
            { sql: "SELECT 1", columns: [{ name: "m", code: "m" }] },
         ),
      ).toThrow(/sets a query column twice/);
   });

   it("requires an edit's column to be the root of its finding's column", () => {
      const request = {
         sql: "SELECT 1",
         columns: [{ name: "a" }, { name: "b" }],
      };
      const at = (column: string | undefined, edit: string) => ({
         columns: [],
         notices: [],
         findings: [
            {
               code: "extract-collation-unacknowledged" as const,
               severity: "error" as const,
               location: column === undefined ? {} : { column },
               message: "m",
               why: "w",
               fix: [
                  {
                     requiresConfirmation: true,
                     edits: [
                        {
                           kind: "set_column_compare" as const,
                           column: edit,
                           value: "exact" as const,
                        },
                     ],
                  },
               ],
            },
         ],
      });
      expect(() => matching(at("a.x", "a"), request)).not.toThrow();
      expect(() => matching(at("a", "b"), request)).toThrow(
         /not the root of its finding's column/,
      );
      expect(() => matching(at(undefined, "a"), request)).toThrow(
         /not the root of its finding's column/,
      );
   });

   it("admits only the exact casts this server writes, on the head it writes", () => {
      const answer = (column: string, expression: string) => ({
         columns: [],
         notices: [],
         findings: [
            {
               code: "extract-type-unmapped" as const,
               severity: "error" as const,
               location: { column },
               message: "m",
               why: "w",
               fix: [
                  {
                     requiresConfirmation: true,
                     edits: [
                        {
                           kind: "set_query_column" as const,
                           column,
                           expression,
                        },
                     ],
                  },
               ],
            },
         ],
      });
      const request = {
         sql: "SELECT 1",
         columns: [
            { name: "total", code: "a + b" },
            { name: "m", code: "m" },
            { name: "f", code: "lower(x)" },
         ],
      };
      const admits = (column: string, expression: string) => {
         try {
            matching(answer(column, expression), request);
            return true;
         } catch {
            return false;
         }
      };
      // A compound head is parenthesized, exactly as castExpression writes it.
      expect(admits("total", '(a + b)::"numeric(38,9)"')).toBe(true);
      expect(admits("total", 'a + b::"numeric(38,9)"')).toBe(false);
      // Never the output name as the head, when the code differs.
      expect(admits("total", 'total::"text"')).toBe(false);
      expect(admits("f", 'lower(x)::"text"')).toBe(true);
      // The closed set of cast types, nothing smuggled into the quotes.
      // (float8 is for a real column only: see the next spec.)
      for (const t of ["text", "STRING", "NUMERIC", "VARCHAR"]) {
         expect(admits("m", `m::"${t}"`), t).toBe(true);
      }
      // MySQL's describer writes CHAR and DECIMAL(p,s); none writes DOUBLE.
      expect(admits("m", 'm::"CHAR"')).toBe(true);
      expect(admits("m", 'm::"DECIMAL(38,2)"')).toBe(true);
      expect(admits("m", 'm::"DECIMAL(39,2)"')).toBe(false);
      expect(admits("m", 'm::"DOUBLE"')).toBe(false);
      expect(admits("m", 'm::"numeric(38,2)"')).toBe(true);
      expect(admits("m", 'm::"numeric(39,2)"')).toBe(false);
      expect(admits("m", 'm::"numeric(10,11)"')).toBe(false);
      expect(admits("m", 'm::"VARCHAR) AS c, (SELECT 42"')).toBe(false);
      expect(admits("m", 'm::"VARCHAR"::"text"')).toBe(false);
      expect(admits("m", 'm::"INTEGER"')).toBe(false);
      // A path under an asked column is a location; never an edit's column.
      expect(() =>
         matching(
            {
               columns: [],
               notices: [],
               findings: [
                  {
                     ...answer("m", 'm::"text"').findings[0],
                     location: { column: "m.a" },
                  },
               ],
            },
            request,
         ),
      ).not.toThrow();
      expect(() =>
         matching(
            {
               columns: [],
               notices: [],
               findings: [
                  {
                     ...answer("m", 'm::"text"').findings[0],
                     location: { column: "mx" },
                  },
               ],
            },
            request,
         ),
      ).toThrow(/not a column it was asked about/);
      expect(admits("m.a", 'm::"text"')).toBe(false);
   });

   it("ties a relayed cast's family to its finding's code, and writes its note itself", () => {
      const finding = (
         code: string,
         expression: string,
         extra: object[] = [],
      ) => ({
         code,
         severity: "error",
         location: { column: "m" },
         message: "m",
         why: "w",
         fix: [
            {
               requiresConfirmation: true,
               note: "the remote's own words",
               edits: [
                  { kind: "set_query_column", column: "m", expression },
                  ...extra,
               ],
            },
         ],
      });
      const request = { sql: "SELECT 1", columns: [{ name: "m", code: "m" }] };
      const relay = (f: object, originType = "x") =>
         matching(
            relayedDescription({
               columns: [{ name: "m", originType, strings: [] }],
               findings: [f],
               notices: [],
            }),
            request,
         );
      const admits = (f: object, originType?: string) => {
         try {
            relay(f, originType);
            return true;
         } catch {
            return false;
         }
      };
      // An unconstrained numeric relays only a numeric cast.
      expect(
         admits(finding("extract-numeric-unconstrained", 'm::"numeric(38,9)"')),
      ).toBe(true);
      expect(
         admits(finding("extract-numeric-unconstrained", 'm::"NUMERIC"')),
      ).toBe(true);
      expect(
         admits(finding("extract-numeric-unconstrained", 'm::"text"')),
      ).toBe(false);
      expect(
         admits(finding("extract-numeric-unconstrained", 'm::"float8"')),
      ).toBe(false);
      // A collation finding relays only a text cast.
      const exact = { kind: "set_column_compare", column: "m", value: "exact" };
      expect(
         admits(
            finding("extract-collation-unacknowledged", 'm::"text"', [exact]),
         ),
      ).toBe(true);
      expect(
         admits(
            finding("extract-collation-unacknowledged", 'm::"numeric(38,2)"', [
               exact,
            ]),
         ),
      ).toBe(false);
      // An unmapped type: float8 only from a real column.
      expect(
         admits(finding("extract-type-unmapped", 'm::"float8"'), "real"),
      ).toBe(true);
      expect(
         admits(finding("extract-type-unmapped", 'm::"float8"'), "numeric"),
      ).toBe(false);
      expect(admits(finding("extract-type-unmapped", 'm::"VARCHAR"'))).toBe(
         true,
      );
      // Any other finding carries no cast.
      expect(admits(finding("extract-origin-unreachable", 'm::"text"'))).toBe(
         false,
      );
      // The note is this server's, never the remote's.
      const noted = relay(
         finding("extract-numeric-unconstrained", 'm::"numeric(38,9)"'),
      );
      expect(noted.findings[0].fix[0].note).toContain(
         "the cast's precision and scale",
      );
      const both = relay(
         finding("extract-collation-unacknowledged", 'm::"text"', [exact]),
      );
      expect(both.findings[0].fix[0].note).toContain('compare="exact"');
      expect(JSON.stringify(both)).not.toContain("the remote's own words");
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

describe("what the relay admits of a Snowflake remote's answer", () => {
   const request = {
      sql: "SELECT 1",
      columns: [
         { name: "geo", code: "geo" },
         { name: "n", code: "n" },
         { name: "pi", code: "pi" },
      ],
   };
   const finding = (code: string, column: string, expression?: string) => ({
      code,
      severity: "error",
      location: { column },
      message: "m",
      why: "w",
      fix:
         expression === undefined
            ? []
            : [
                 {
                    requiresConfirmation: true,
                    edits: [{ kind: "set_query_column", column, expression }],
                 },
              ],
   });
   const relayed = (answer: object) => {
      try {
         return matching(relayedDescription(answer), request);
      } catch (err) {
         return (err as Error).message;
      }
   };

   it("relays the -pi refusal and its comparison", () => {
      const refusal = relayed({
         columns: [],
         notices: [],
         findings: [finding("extract-collation-unsupported", "pi")],
      });
      expect(typeof refusal === "string" ? refusal : refusal.findings).toEqual([
         expect.objectContaining({
            code: "extract-collation-unsupported",
            fix: [],
         }),
      ]);
      const pi = {
         columns: [
            {
               name: "pi",
               originType: "VARCHAR",
               strings: [
                  {
                     path: "pi",
                     comparison: { kind: "unsupported", collation: "en-pi" },
                     acknowledged: false,
                  },
               ],
            },
         ],
         findings: [],
         notices: [],
      };
      const comparisonOf = (comparisons: string[]) =>
         relayedDescription(pi, comparisons).columns[0].strings[0].comparison;
      // No describer here reports it: it reads as unknown.
      expect(comparisonOf([])).toEqual({
         kind: "unknown",
         reason: "the remote reports a comparison this server does not know",
      });
      // A describer that declares it (Snowflake's) relays it as itself.
      expect(comparisonOf(["unsupported"])).toEqual({
         kind: "unsupported",
         collation: "en-pi",
      });
   });

   it("writes a column's code into a template as written, never as a replacement pattern", () => {
      const table = {
         ...describerRelayTable(),
         templates: { "st_aswkt!string({})": "text" as const },
      };
      const code = "a$&b";
      const answer = {
         columns: [{ name: "geo", originType: "GEOGRAPHY", strings: [] }],
         notices: [],
         findings: [
            finding("extract-type-unmapped", "geo", `st_aswkt!string(${code})`),
         ],
      };
      const ask = { sql: "SELECT 1", columns: [{ name: "geo", code }] };
      expect(
         matchingRequest(relayedDescription(answer), ask, table).findings[0]
            .fix[0].edits[0],
      ).toMatchObject({ expression: "st_aswkt!string(a$&b)" });
      // `$&` expanded would have read `st_aswkt!string({}b)`.
      expect(() =>
         matchingRequest(
            relayedDescription({
               ...answer,
               findings: [
                  finding(
                     "extract-type-unmapped",
                     "geo",
                     "st_aswkt!string({}b)",
                  ),
               ],
            }),
            ask,
            table,
         ),
      ).toThrow("not this server's cast of geo");
   });

   it("relays a template cast and a NUMBER cast that Snowflake's describer declares, and no other", () => {
      const template = {
         columns: [{ name: "geo", originType: "GEOGRAPHY", strings: [] }],
         notices: [],
         findings: [
            finding("extract-type-unmapped", "geo", "st_aswkt!string(geo)"),
         ],
      };
      const number = {
         columns: [{ name: "n", originType: "NUMBER", strings: [] }],
         notices: [],
         findings: [
            finding("extract-numeric-unconstrained", "n", 'n::"NUMBER(38,9)"'),
         ],
      };
      // Snowflake's registration declares both: a template and a cast type.
      const table = describerRelayTable();
      expect(table.templates["st_aswkt!string({})"]).toBe("text");
      expect(table.castTypes["NUMBER(p,s)"]).toBe("numeric");
      expect(table.comparisons).toContain("unsupported");
      expect(relayed(template)).toMatchObject({
         findings: [
            { fix: [{ edits: [{ expression: "st_aswkt!string(geo)" }] }] },
         ],
      });
      expect(relayed(number)).toMatchObject({
         findings: [
            {
               fix: [
                  {
                     requiresConfirmation: true,
                     edits: [{ expression: 'n::"NUMBER(38,9)"' }],
                  },
               ],
            },
         ],
      });
      // One no describer declares is refused.
      expect(
         relayed({
            ...template,
            findings: [
               finding("extract-type-unmapped", "geo", "st_astext!string(geo)"),
            ],
         }),
      ).toBe("an edit's expression is not this server's cast of geo");
      expect(
         relayed({
            ...number,
            findings: [
               finding(
                  "extract-numeric-unconstrained",
                  "n",
                  'n::"NUMBER(39,9)"',
               ),
            ],
         }),
      ).toBe("an edit's expression is not this server's cast of n");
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
