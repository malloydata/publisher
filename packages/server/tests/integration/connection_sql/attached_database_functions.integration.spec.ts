// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

/**
 * Raw SQL that calls an attached database's extension functions is refused
 * on every route that takes a caller's SQL or Malloy: raw SQL on an
 * environment connection and on a package's sandbox, `/compile` at each
 * scope, an ad-hoc query, and the MCP tools. The refusal is by name, before
 * the statement reaches DuckDB, so no such extension is loaded here.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   spawnServer,
   type SpawnedServer,
   writeSourcePackage,
} from "../../harness/spawn_server";

const ENV = "attached-functions-env";
const MODEL = 'source: one is duckdb.sql("SELECT 1 AS n")\n';
const CALLS: [string, string][] = [
   ["snowflake_query", "SELECT * FROM snowflake_query('SELECT 1', 's')"],
   ["bigquery_query", `SELECT * FROM "BigQuery_Query"('p', 'SELECT 1')`],
   ["bigquery_scan", "SELECT * FROM system.main.bigquery_scan('p.d.t')"],
   ["mysql_query", "SELECT (SELECT 1 FROM mysql_query('m', 'SELECT 1'))"],
   ["get_md_token", "SELECT * FROM get_md_token()"],
   ["enable_peg_parser", "SELECT * FROM enable_peg_parser()"],
];
/** `sql` as a Malloy source on the package's own DuckDB connection. */
const source = (sql: string) => `duckdb.sql("""${sql}""")`;

describe("an attached database's extension functions, on every SQL route", () => {
   let server: SpawnedServer;
   let pkg: { dir: string; cleanup: () => void };

   const post = async (url: string, body: unknown) => {
      const res = await fetch(url, {
         method: "POST",
         headers: {
            "content-type": "application/json",
            accept: "application/json, text/event-stream",
         },
         body: JSON.stringify(body),
      });
      return { status: res.status, text: await res.text() };
   };
   const api = (suffix: string, body: unknown) =>
      post(`${server.baseUrl}/api/v0/environments/${ENV}${suffix}`, body);
   const mcp = async (name: string, args: Record<string, unknown>) =>
      (
         await post(`http://127.0.0.1:${server.mcpPort}/mcp`, {
            jsonrpc: "2.0",
            id: 1,
            method: "tools/call",
            params: {
               name,
               arguments: {
                  environmentName: ENV,
                  packageName: "p",
                  modelPath: "m.malloy",
                  ...args,
               },
            },
         })
      ).text;

   beforeAll(async () => {
      pkg = writeSourcePackage("p", { "m.malloy": MODEL });
      server = await spawnServer({
         config: {
            frozenConfig: false,
            environments: [
               {
                  name: ENV,
                  packages: [{ name: "p", location: pkg.dir }],
                  connections: [
                     {
                        name: "duck",
                        type: "duckdb",
                        duckdbConnection: {
                           attachedDatabases: [
                              {
                                 name: "files",
                                 type: "s3",
                                 s3Connection: {
                                    accessKeyId: "test",
                                    secretAccessKey: "test",
                                    region: "us-east-1",
                                    endpoint: "http://127.0.0.1:9",
                                 },
                              },
                           ],
                        },
                     },
                  ],
               },
            ],
         },
      });
      await server.waitUntilServing();
   }, 180_000);

   afterAll(async () => {
      await server?.stop();
      pkg?.cleanup();
   });

   for (const connection of [
      "/connections/duck",
      "/packages/p/connections/duckdb",
   ]) {
      it(`reads raw SQL that calls none of them on ${connection}`, async () => {
         const answer = await api(`${connection}/sqlQuery`, {
            sqlStatement: "SELECT 41 + 1 AS bigquery_id",
         });
         expect(answer.status).toBe(200);
         expect(answer.text).toContain("42");
      });

      it.each(CALLS)(
         `refuses %s in raw SQL on ${connection}`,
         async (name, sqlStatement) => {
            for (const route of [
               "sqlQuery",
               "sqlSource",
               "sqlTemporaryTable",
            ]) {
               const answer = await api(`${connection}/${route}`, {
                  sqlStatement,
               });
               expect({ route, status: answer.status }).toEqual({
                  route,
                  status: 400,
               });
               expect(answer.text).toContain(`may not name '${name}'`);
            }
         },
      );
   }

   it.each(CALLS)("refuses %s in /compile at each scope", async (name, sql) => {
      for (const scope of ["file", "package"]) {
         const answer = await api("/packages/p/models/m.malloy/compile", {
            scope,
            source: `${MODEL}source: two is ${source(sql)}\n`,
         });
         expect(answer.text).toContain(`may not name '${name}'`);
      }
      // `append` takes no raw SQL at all.
      const append = await api("/packages/p/models/m.malloy/compile", {
         scope: "append",
         source: `source: two is ${source(sql)}\n`,
      });
      expect(append.status).toBe(400);
   });

   it.each(CALLS)("refuses %s in an ad-hoc query", async (_name, sql) => {
      const query = `run: ${source(sql)} -> { aggregate: c is count() }`;
      const answer = await api("/packages/p/models/m.malloy/query", { query });
      expect(answer.status).toBe(400);
      expect(await mcp("execute_query", { query })).toContain('"isError":true');
   });

   it.each(CALLS)("refuses %s in compile_model", async (name, sql) => {
      const text = await mcp("compile_model", {
         scope: "file",
         source: `${MODEL}source: two is ${source(sql)}\n`,
      });
      expect(text).toContain(`may not name '${name}'`);
   });
});
