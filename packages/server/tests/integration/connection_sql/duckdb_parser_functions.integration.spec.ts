// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

/**
 * Raw SQL that names a DuckDB parser function is refused on the routes that
 * take a caller's SQL (an environment connection's and a package's sandbox),
 * and a package with a source that names one does not load.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   spawnServer,
   type SpawnedServer,
   writeSourcePackage,
} from "../../harness/spawn_server";

const ENV = "parser-functions-env";
const CALLS: [string, string][] = [
   ["enable_peg_parser", "SELECT * FROM enable_peg_parser()"],
   ["disable_peg_parser", "SELECT * FROM disable_peg_parser()"],
];

describe("raw SQL that names a DuckDB parser function", () => {
   let server: SpawnedServer;
   const packages: { dir: string; cleanup: () => void }[] = [];

   const api = async (suffix: string, body?: unknown) => {
      const res = await fetch(
         `${server.baseUrl}/api/v0/environments/${ENV}${suffix}`,
         body === undefined
            ? undefined
            : {
                 method: "POST",
                 headers: { "content-type": "application/json" },
                 body: JSON.stringify(body),
              },
      );
      return { status: res.status, text: await res.text() };
   };

   beforeAll(async () => {
      packages.push(
         writeSourcePackage("p", {
            "m.malloy": 'source: one is duckdb.sql("SELECT 1 AS n")\n',
         }),
         writeSourcePackage("refused", {
            "m.malloy": `source: one is duckdb.sql("${CALLS[0][1]}")\n`,
         }),
      );
      server = await spawnServer({
         config: {
            frozenConfig: false,
            environments: [
               {
                  name: ENV,
                  packages: [
                     { name: "p", location: packages[0].dir },
                     { name: "refused", location: packages[1].dir },
                  ],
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
      for (const pkg of packages) pkg.cleanup();
   });

   for (const connection of [
      "/connections/duck",
      "/packages/p/connections/duckdb",
   ]) {
      it(`reads raw SQL that names neither on ${connection}`, async () => {
         const answer = await api(`${connection}/sqlQuery`, {
            sqlStatement: "SELECT 41 + 1 AS n",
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

   it("does not load a package with a source that names one", async () => {
      const status = await (
         await fetch(`${server.baseUrl}/api/v0/status`)
      ).text();
      expect(status).toContain("enable_peg_parser");
      expect((await api("/packages/refused/models/m.malloy")).status).not.toBe(
         200,
      );
      expect((await api("/packages/p/models/m.malloy")).status).toBe(200);
   });
});
